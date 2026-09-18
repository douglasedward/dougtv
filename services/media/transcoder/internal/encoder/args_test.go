package encoder_test

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/douglasedward/dougtv/services/media/transcoder/internal/encoder"
)

// argValue returns the argument following flag, which is how every
// ffmpeg option is shaped.
func argValue(t *testing.T, args []string, flag string) string {
	t.Helper()
	i := slices.Index(args, flag)
	if i < 0 || i == len(args)-1 {
		t.Fatalf("%s not present in %v", flag, args)
	}
	return args[i+1]
}

func baseOptions() encoder.Options {
	return encoder.Options{
		Ladder:          encoder.DefaultLadder(),
		SegmentDuration: 2 * time.Second,
		ListSize:        3,
		OutDir:          "/tmp/session-1",
	}
}

func TestDefaultLadderMatchesTheSpec(t *testing.T) {
	l := encoder.DefaultLadder()
	if len(l) != 3 {
		t.Fatalf("ladder has %d rungs, want 3", len(l))
	}
	want := []struct {
		name  string
		w, h  int
		vRate string
		aRate string
	}{
		{"1080p", 1920, 1080, "4500k", "128k"},
		{"720p", 1280, 720, "2500k", "128k"},
		{"480p", 854, 480, "1000k", "96k"},
	}
	for i, w := range want {
		got := l[i]
		if got.Name != w.name || got.Width != w.w || got.Height != w.h ||
			got.VideoBitrate != w.vRate || got.AudioBitrate != w.aRate {
			t.Errorf("rung %d = %+v, want %v", i, got, w)
		}
	}
}

func TestArgsReadFromStdinAsFLV(t *testing.T) {
	args := encoder.Args(baseOptions())

	if got := argValue(t, args, "-i"); got != "pipe:0" {
		t.Errorf("input = %q, want pipe:0", got)
	}
	// -f before -i is the *input* format. ingest sends FLV tags, so
	// ffmpeg must be told that rather than left to probe a stream that
	// has not arrived yet.
	if i := slices.Index(args, "-i"); i < 2 || args[i-2] != "-f" || args[i-1] != "flv" {
		t.Errorf("input format is not -f flv immediately before -i: %v", args)
	}
	if !slices.Contains(args, "-nostdin") {
		t.Error("-nostdin missing: ffmpeg would try to read the terminal and consume the media pipe's bytes as commands")
	}
}

func TestArgsDecodeOnceAndSplitPerRung(t *testing.T) {
	args := encoder.Args(baseOptions())
	filter := argValue(t, args, "-filter_complex")

	if !strings.Contains(filter, "split=3") {
		t.Errorf("filter does not split once into three: %q", filter)
	}
	for _, want := range []string{"scale=w=1920:h=1080", "scale=w=1280:h=720", "scale=w=854:h=480"} {
		if !strings.Contains(filter, want) {
			t.Errorf("filter is missing %q: %q", want, filter)
		}
	}
	if strings.Count(args[slices.Index(args, "-i")+1], "pipe") != 1 {
		t.Error("more than one input — the ladder must decode once")
	}
}

func TestArgsPinKeyframesToTheSegmentBoundary(t *testing.T) {
	args := encoder.Args(baseOptions())

	// Not -g: the publisher's framerate is not ours to assume, and a
	// GOP that does not line up with the segment makes variants
	// unswitchable without artefacts.
	if got := argValue(t, args, "-force_key_frames"); got != "expr:gte(t,n_forced*2)" {
		t.Errorf("force_key_frames = %q, want expr:gte(t,n_forced*2)", got)
	}
	if got := argValue(t, args, "-hls_time"); got != "2" {
		t.Errorf("hls_time = %q, want 2", got)
	}
}

func TestArgsProduceOneMasterAndThreeVariants(t *testing.T) {
	args := encoder.Args(baseOptions())

	if got := argValue(t, args, "-master_pl_name"); got != "master.m3u8" {
		t.Errorf("master playlist = %q, want master.m3u8", got)
	}
	if got := argValue(t, args, "-var_stream_map"); got != "v:0,a:0,name:1080p v:1,a:1,name:720p v:2,a:2,name:480p" {
		t.Errorf("var_stream_map = %q", got)
	}
	if got := argValue(t, args, "-hls_segment_filename"); got != "/tmp/session-1/%v/seg_%05d.ts" {
		t.Errorf("segment filename = %q", got)
	}
	if last := args[len(args)-1]; last != "/tmp/session-1/%v/index.m3u8" {
		t.Errorf("output = %q, want the media playlist pattern last", last)
	}
}

func TestArgsWriteSegmentsAtomically(t *testing.T) {
	flags := argValue(t, encoder.Args(baseOptions()), "-hls_flags")

	// Without temp_file the publisher cannot distinguish a finished
	// segment from one ffmpeg is still writing, and uploads a truncated
	// file that the player fails to decode.
	if !strings.Contains(flags, "temp_file") {
		t.Errorf("hls_flags = %q, missing temp_file", flags)
	}
	if !strings.Contains(flags, "program_date_time") {
		t.Errorf("hls_flags = %q, missing program_date_time — the latency series is computed from it", flags)
	}
	if !strings.Contains(flags, "omit_endlist") {
		t.Errorf("hls_flags = %q, missing omit_endlist — a live playlist must not claim to be complete", flags)
	}
}

func TestResumingAppendsAndMarksDiscontinuity(t *testing.T) {
	o := baseOptions()
	o.Resuming = true
	o.StartNumber = 42
	args := encoder.Args(o)

	flags := argValue(t, args, "-hls_flags")
	if !strings.Contains(flags, "append_list") {
		t.Errorf("hls_flags = %q, missing append_list — a restart would truncate the playlist a player is mid-way through", flags)
	}
	if !strings.Contains(flags, "discont_start") {
		t.Errorf("hls_flags = %q, missing discont_start — the timeline break must be announced or the player stalls on it", flags)
	}
	if got := argValue(t, args, "-start_number"); got != "42" {
		t.Errorf("start_number = %q, want 42 — reusing numbers overwrites segments a player may still fetch", got)
	}
}

func TestFirstRunDoesNotAppend(t *testing.T) {
	flags := argValue(t, encoder.Args(baseOptions()), "-hls_flags")
	if strings.Contains(flags, "append_list") || strings.Contains(flags, "discont_start") {
		t.Errorf("hls_flags = %q: a first run must not append to, or announce a discontinuity in, a playlist that does not exist", flags)
	}
}

func TestRenditionNames(t *testing.T) {
	got := encoder.RenditionNames(encoder.DefaultLadder())
	want := []string{"1080p", "720p", "480p"}
	if !slices.Equal(got, want) {
		t.Errorf("RenditionNames = %v, want %v", got, want)
	}
}
