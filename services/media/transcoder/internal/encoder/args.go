// Package encoder builds and supervises the ffmpeg ladder.
package encoder

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Rendition is one rung of the ladder.
type Rendition struct {
	Name         string
	Width        int
	Height       int
	VideoBitrate string
	MaxRate      string
	BufSize      string
	AudioBitrate string
}

// DefaultLadder is spec §3.1: three H.264 renditions, AAC audio.
//
// maxrate is 10% above the target and bufsize is twice it, which is the
// usual VBV shape for live: enough slack for a complex scene without
// letting a burst overrun the segment budget.
func DefaultLadder() []Rendition {
	return []Rendition{
		{Name: "1080p", Width: 1920, Height: 1080, VideoBitrate: "4500k", MaxRate: "4950k", BufSize: "9000k", AudioBitrate: "128k"},
		{Name: "720p", Width: 1280, Height: 720, VideoBitrate: "2500k", MaxRate: "2750k", BufSize: "5000k", AudioBitrate: "128k"},
		{Name: "480p", Width: 854, Height: 480, VideoBitrate: "1000k", MaxRate: "1100k", BufSize: "2000k", AudioBitrate: "96k"},
	}
}

// RenditionNames is what gets reported back to control.
func RenditionNames(l []Rendition) []string {
	names := make([]string, len(l))
	for i, r := range l {
		names[i] = r.Name
	}
	return names
}

// Options configures one ffmpeg invocation.
type Options struct {
	Ladder          []Rendition
	SegmentDuration time.Duration
	ListSize        int
	OutDir          string

	// StartNumber and Resuming are set on a restart. Continuing the
	// numbering matters: reusing numbers overwrites segments a player
	// may still be fetching.
	StartNumber int
	Resuming    bool

	// Preset trades CPU for compression. veryfast is what makes three
	// simultaneous x264 encodes viable on a laptop.
	Preset string
}

// Args returns the full ffmpeg argument list, excluding the binary.
func Args(o Options) []string {
	if o.Preset == "" {
		o.Preset = "veryfast"
	}
	seconds := strconv.FormatFloat(o.SegmentDuration.Seconds(), 'f', -1, 64)

	args := []string{
		"-hide_banner",
		"-loglevel", "warning",
		// Without this ffmpeg treats its stdin as a console and reads
		// keyboard commands out of the media pipe.
		"-nostdin",
		// Live FLV from an encoder does not always carry sane
		// timestamps on the first frames.
		"-fflags", "+genpts",
		"-f", "flv",
		"-i", "pipe:0",
		"-filter_complex", filterGraph(o.Ladder),
	}

	for i, r := range o.Ladder {
		args = append(args,
			"-map", fmt.Sprintf("[vout%d]", i),
			fmt.Sprintf("-c:v:%d", i), "libx264",
			fmt.Sprintf("-b:v:%d", i), r.VideoBitrate,
			fmt.Sprintf("-maxrate:v:%d", i), r.MaxRate,
			fmt.Sprintf("-bufsize:v:%d", i), r.BufSize,
		)
	}
	for i, r := range o.Ladder {
		args = append(args,
			"-map", "0:a?",
			fmt.Sprintf("-c:a:%d", i), "aac",
			fmt.Sprintf("-b:a:%d", i), r.AudioBitrate,
		)
	}

	args = append(args,
		"-preset", o.Preset,
		// Scene-change keyframes would land off the segment boundary
		// and defeat force_key_frames.
		"-sc_threshold", "0",
		"-force_key_frames", fmt.Sprintf("expr:gte(t,n_forced*%s)", seconds),
		"-f", "hls",
		"-hls_time", seconds,
		"-hls_list_size", strconv.Itoa(o.ListSize),
		"-hls_flags", hlsFlags(o.Resuming),
		"-hls_segment_type", "mpegts",
		"-hls_segment_filename", o.OutDir+"/%v/seg_%05d.ts",
		"-master_pl_name", "master.m3u8",
		"-var_stream_map", varStreamMap(o.Ladder),
		"-start_number", strconv.Itoa(o.StartNumber),
		o.OutDir+"/%v/index.m3u8",
	)
	return args
}

// filterGraph decodes once and splits, rather than decoding per rung.
func filterGraph(ladder []Rendition) string {
	var b strings.Builder
	fmt.Fprintf(&b, "[0:v]split=%d", len(ladder))
	for i := range ladder {
		fmt.Fprintf(&b, "[v%d]", i)
	}
	for i, r := range ladder {
		fmt.Fprintf(&b, ";[v%d]scale=w=%d:h=%d[vout%d]", i, r.Width, r.Height, i)
	}
	return b.String()
}

func varStreamMap(ladder []Rendition) string {
	parts := make([]string, len(ladder))
	for i, r := range ladder {
		parts[i] = fmt.Sprintf("v:%d,a:%d,name:%s", i, i, r.Name)
	}
	return strings.Join(parts, " ")
}

func hlsFlags(resuming bool) string {
	flags := []string{
		// The player computes latency from EXT-X-PROGRAM-DATE-TIME.
		"program_date_time",
		// A live playlist must never claim to be complete.
		"omit_endlist",
		// Write to name.tmp and rename, so the publisher never uploads
		// a segment ffmpeg is still writing.
		"temp_file",
	}
	if resuming {
		// Rewriting the playlist from scratch would strand a player
		// mid-way through it; not announcing the break makes that
		// player stall on a timeline that jumped.
		flags = append(flags, "append_list", "discont_start")
	}
	return strings.Join(flags, "+")
}
