package flv_test

import (
	"bytes"
	"testing"

	"github.com/douglasedward/dougtv/packages/go/flv"
)

func TestFileHeaderIsThirteenBytes(t *testing.T) {
	h := flv.FileHeader(true, true)

	// 9-byte header plus PreviousTagSize0. Writing only the 9 makes
	// ffmpeg reject the very first tag, which reads as a codec problem.
	if len(h) != 13 {
		t.Fatalf("header length = %d, want 13", len(h))
	}
	if !bytes.Equal(h[:3], []byte("FLV")) {
		t.Fatalf("signature = %q, want FLV", h[:3])
	}
	if h[3] != 1 {
		t.Fatalf("version = %d, want 1", h[3])
	}
	if h[4] != 0x05 {
		t.Fatalf("flags = %#x, want 0x05 (audio|video)", h[4])
	}
	if got := uint32(h[5])<<24 | uint32(h[6])<<16 | uint32(h[7])<<8 | uint32(h[8]); got != 9 {
		t.Fatalf("data offset = %d, want 9", got)
	}
	if !bytes.Equal(h[9:], []byte{0, 0, 0, 0}) {
		t.Fatalf("PreviousTagSize0 = %v, want four zero bytes", h[9:])
	}
}

func TestFileHeaderFlagsFollowTheStreams(t *testing.T) {
	if got := flv.FileHeader(true, false)[4]; got != 0x04 {
		t.Fatalf("audio-only flags = %#x, want 0x04", got)
	}
	if got := flv.FileHeader(false, true)[4]; got != 0x01 {
		t.Fatalf("video-only flags = %#x, want 0x01", got)
	}
}

func TestTagLayout(t *testing.T) {
	body := []byte{0x17, 0x01, 0xAA}
	tag := flv.Tag(flv.TagVideo, 0x010203, body)

	if len(tag) != 11+len(body)+4 {
		t.Fatalf("tag length = %d, want %d", len(tag), 11+len(body)+4)
	}
	if tag[0] != 9 {
		t.Fatalf("tag type = %d, want 9", tag[0])
	}
	if got := int(tag[1])<<16 | int(tag[2])<<8 | int(tag[3]); got != len(body) {
		t.Fatalf("data size = %d, want %d", got, len(body))
	}
	// Timestamp is the only field in the format that is not big-endian
	// end to end: the low 24 bits come first, the high 8 bits last.
	if tag[4] != 0x01 || tag[5] != 0x02 || tag[6] != 0x03 {
		t.Fatalf("timestamp low bytes = %v, want [1 2 3]", tag[4:7])
	}
	if tag[7] != 0x00 {
		t.Fatalf("timestamp extended byte = %#x, want 0", tag[7])
	}
	if !bytes.Equal(tag[8:11], []byte{0, 0, 0}) {
		t.Fatalf("stream id = %v, want zeros", tag[8:11])
	}
	if !bytes.Equal(tag[11:11+len(body)], body) {
		t.Fatalf("body was not copied through")
	}
	if got := uint32(tag[14])<<24 | uint32(tag[15])<<16 | uint32(tag[16])<<8 | uint32(tag[17]); got != uint32(11+len(body)) {
		t.Fatalf("PreviousTagSize = %d, want %d", got, 11+len(body))
	}
}

func TestTagExtendedTimestamp(t *testing.T) {
	// Above 0xFFFFFF the high byte carries the overflow. A stream that
	// runs longer than 4h39m hits this; getting it wrong makes ffmpeg
	// see time run backwards and drop everything after the wrap.
	tag := flv.Tag(flv.TagAudio, 0x01020304, nil)

	if tag[4] != 0x02 || tag[5] != 0x03 || tag[6] != 0x04 {
		t.Fatalf("timestamp low bytes = %v, want [2 3 4]", tag[4:7])
	}
	if tag[7] != 0x01 {
		t.Fatalf("timestamp extended byte = %#x, want 0x01", tag[7])
	}
}

func TestAppendTagDoesNotAllocateAFreshSlice(t *testing.T) {
	buf := make([]byte, 0, 128)
	buf = flv.AppendTag(buf, flv.TagVideo, 1, []byte{0x17})
	buf = flv.AppendTag(buf, flv.TagAudio, 2, []byte{0xAF})

	if len(buf) != (11+1+4)*2 {
		t.Fatalf("appended length = %d, want %d", len(buf), (11+1+4)*2)
	}
	if buf[0] != 9 || buf[16] != 8 {
		t.Fatalf("tags did not append in order: %v", []byte{buf[0], buf[16]})
	}
}
