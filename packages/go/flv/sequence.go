package flv

import "sync"

// codecAVC and formatAAC are the only codecs this project transcodes.
// Anything else is passed through untouched and left to ffmpeg.
const (
	codecAVC   = 7
	formatAAC  = 10
	frameTypeK = 1
)

// IsKeyframe reports whether a video tag body is a keyframe. The high
// nibble of the first byte is the frame type; 1 is "key frame".
func IsKeyframe(videoBody []byte) bool {
	return len(videoBody) > 0 && videoBody[0]>>4 == frameTypeK
}

// IsAVCSequenceHeader reports whether a video tag body carries the
// AVCDecoderConfigurationRecord — the SPS/PPS a decoder cannot start
// without.
func IsAVCSequenceHeader(videoBody []byte) bool {
	return len(videoBody) >= 2 && videoBody[0]&0x0F == codecAVC && videoBody[1] == 0
}

// IsAACSequenceHeader reports whether an audio tag body carries the
// AudioSpecificConfig.
func IsAACSequenceHeader(audioBody []byte) bool {
	return len(audioBody) >= 2 && audioBody[0]>>4 == formatAAC && audioBody[1] == 0
}

// Entry is one cached tag.
type Entry struct {
	Type        TagType
	TimestampMS uint32
	Body        []byte
}

// Cache remembers the three tags a decoder needs before it can decode
// anything: onMetaData, the AVC config record, and the AAC config.
//
// It exists because both restart paths in this phase produce a decoder
// that has missed the start of the stream — ffmpeg being restarted by
// its supervisor, and the media RPC being re-established after a break.
// Neither peer will ask for the headers again; the publisher sent them
// once, minutes ago.
//
// The zero value is ready to use.
type Cache struct {
	mu       sync.Mutex
	metadata *Entry
	video    *Entry
	audio    *Entry
}

// Observe records a tag if it is one of the headers, and ignores it
// otherwise. Bodies are copied: the caller's buffer may be reused.
func (c *Cache) Observe(t TagType, timestampMS uint32, body []byte) {
	var slot **Entry
	switch {
	case t == TagScript:
		slot = &c.metadata
	case t == TagVideo && IsAVCSequenceHeader(body):
		slot = &c.video
	case t == TagAudio && IsAACSequenceHeader(body):
		slot = &c.audio
	default:
		return
	}

	stored := &Entry{Type: t, TimestampMS: timestampMS, Body: append([]byte(nil), body...)}

	c.mu.Lock()
	defer c.mu.Unlock()
	*slot = stored
}

// Prelude returns the cached headers in the order a decoder expects
// them. Absent headers are simply missing from the slice.
func (c *Cache) Prelude() []Entry {
	c.mu.Lock()
	defer c.mu.Unlock()

	out := make([]Entry, 0, 3)
	for _, e := range []*Entry{c.metadata, c.video, c.audio} {
		if e != nil {
			out = append(out, *e)
		}
	}
	return out
}

// Ready reports whether the video configuration has been seen. A
// restarted decoder fed video without it produces no output and no
// error, so callers use this to decide whether a replay is worth
// anything.
func (c *Cache) Ready() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.video != nil
}
