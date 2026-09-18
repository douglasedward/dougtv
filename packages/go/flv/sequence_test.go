package flv_test

import (
	"testing"

	"github.com/douglasedward/dougtv/packages/go/flv"
)

func TestDetection(t *testing.T) {
	tests := []struct {
		name              string
		body              []byte
		keyframe          bool
		avcSequenceHeader bool
	}{
		// High nibble 1 is "key frame", low nibble 7 is AVC.
		{"avc keyframe nalu", []byte{0x17, 0x01, 0, 0, 0}, true, false},
		{"avc sequence header", []byte{0x17, 0x00, 0, 0, 0}, true, true},
		{"avc inter frame", []byte{0x27, 0x01, 0, 0, 0}, false, false},
		// A non-AVC codec has no sequence header, whatever byte 1 says.
		{"sorenson keyframe", []byte{0x12, 0x00}, true, false},
		{"empty", nil, false, false},
		{"one byte", []byte{0x17}, true, false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := flv.IsKeyframe(tc.body); got != tc.keyframe {
				t.Errorf("IsKeyframe = %v, want %v", got, tc.keyframe)
			}
			if got := flv.IsAVCSequenceHeader(tc.body); got != tc.avcSequenceHeader {
				t.Errorf("IsAVCSequenceHeader = %v, want %v", got, tc.avcSequenceHeader)
			}
		})
	}
}

func TestIsAACSequenceHeader(t *testing.T) {
	// High nibble 10 is AAC; byte 1 == 0 marks the config record.
	if !flv.IsAACSequenceHeader([]byte{0xAF, 0x00, 0x12, 0x10}) {
		t.Error("AAC sequence header was not recognised")
	}
	if flv.IsAACSequenceHeader([]byte{0xAF, 0x01, 0x21}) {
		t.Error("an AAC raw frame was mistaken for a sequence header")
	}
	// MP3 is soundFormat 2 and has no sequence header.
	if flv.IsAACSequenceHeader([]byte{0x2F, 0x00}) {
		t.Error("a non-AAC tag was mistaken for a sequence header")
	}
}

func TestCacheReplaysInDecoderOrder(t *testing.T) {
	var c flv.Cache

	c.Observe(flv.TagScript, 0, []byte("onMetaData"))
	c.Observe(flv.TagAudio, 5, []byte{0xAF, 0x00, 0x12, 0x10})
	c.Observe(flv.TagVideo, 4, []byte{0x17, 0x00, 0, 0, 0})
	// Media frames must not be cached — only the headers.
	c.Observe(flv.TagVideo, 40, []byte{0x27, 0x01, 0, 0, 0})

	prelude := c.Prelude()
	if len(prelude) != 3 {
		t.Fatalf("prelude has %d entries, want 3", len(prelude))
	}
	// Metadata first, then the video config, then the audio config: a
	// decoder that sees audio config before it knows the stream shape
	// is tolerated, but the reverse order is what every muxer emits.
	if prelude[0].Type != flv.TagScript || prelude[1].Type != flv.TagVideo || prelude[2].Type != flv.TagAudio {
		t.Fatalf("prelude order = %v/%v/%v", prelude[0].Type, prelude[1].Type, prelude[2].Type)
	}
	if !c.Ready() {
		t.Error("Ready() is false after a video sequence header was seen")
	}
}

func TestCacheCopiesBodies(t *testing.T) {
	var c flv.Cache

	body := []byte{0x17, 0x00, 0xAA}
	c.Observe(flv.TagVideo, 0, body)
	// The RTMP reader is free to reuse its buffer; a cache that aliased
	// it would replay whatever the next message happened to contain.
	body[2] = 0xBB

	if got := c.Prelude()[0].Body[2]; got != 0xAA {
		t.Fatalf("cached body byte = %#x, want 0xAA — the cache aliased the caller's slice", got)
	}
}

func TestCacheIsEmptyBeforeAnyHeader(t *testing.T) {
	var c flv.Cache
	if c.Ready() {
		t.Error("Ready() is true with no video sequence header")
	}
	if len(c.Prelude()) != 0 {
		t.Error("Prelude() is non-empty on a fresh cache")
	}
}
