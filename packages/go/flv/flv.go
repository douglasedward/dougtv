// Package flv encodes FLV tags and recognises the sequence headers a
// decoder cannot start without.
//
// Extracted rather than kept private to either service: transcoder
// rebuilds an FLV byte stream for ffmpeg, and ingest needs the same
// sequence-header detection to replay headers after a reconnect. Two
// consumers is the bar envcfg was extracted at.
package flv

// TagType is the FLV tag header's first byte.
type TagType uint8

// FLV tag types. Script data is 18 and carries onMetaData.
const (
	TagAudio  TagType = 8
	TagVideo  TagType = 9
	TagScript TagType = 18
)

// TagHeaderSize is the fixed part of a tag: type, size, timestamp,
// extended timestamp, stream id.
const TagHeaderSize = 11

// FileHeader returns the 9-byte FLV file header followed by
// PreviousTagSize0.
//
// The trailing four zero bytes are not optional. Every tag is followed
// by its own size, and the first tag needs a predecessor to point at;
// omitting them makes ffmpeg reject the stream in a way that reads as a
// codec error rather than a framing one.
func FileHeader(hasAudio, hasVideo bool) []byte {
	var flags byte
	if hasAudio {
		flags |= 0x04
	}
	if hasVideo {
		flags |= 0x01
	}
	return []byte{
		'F', 'L', 'V',
		1,          // version
		flags,      // stream flags
		0, 0, 0, 9, // data offset: the header is always 9 bytes
		0, 0, 0, 0, // PreviousTagSize0
	}
}

// Tag encodes one complete tag: header, body, and trailing size.
func Tag(t TagType, timestampMS uint32, body []byte) []byte {
	return AppendTag(make([]byte, 0, TagHeaderSize+len(body)+4), t, timestampMS, body)
}

// AppendTag appends one tag to dst and returns the extended slice, so a
// caller writing many tags can reuse one buffer.
func AppendTag(dst []byte, t TagType, timestampMS uint32, body []byte) []byte {
	size := len(body)
	dst = append(dst,
		byte(t),
		byte(size>>16), byte(size>>8), byte(size),
		// Timestamp is stored low-24-bits-first with the high byte
		// last. It is the one field in the format that is not
		// straightforwardly big-endian.
		byte(timestampMS>>16), byte(timestampMS>>8), byte(timestampMS), byte(timestampMS>>24),
		0, 0, 0, // stream id, always zero
	)
	dst = append(dst, body...)

	total := uint32(TagHeaderSize + size)
	return append(dst, byte(total>>24), byte(total>>16), byte(total>>8), byte(total))
}
