package rtmp

import (
	"bytes"
	"testing"
)

// chunk builds one chunk: format, chunk stream id, header bytes, payload.
func chunk(format byte, csid byte, header []byte, payload []byte) []byte {
	out := []byte{format<<6 | csid}
	out = append(out, header...)
	return append(out, payload...)
}

func fmt0Header(timestamp uint32, length uint32, typeID byte, streamID uint32) []byte {
	h := make([]byte, 11)
	h[0], h[1], h[2] = byte(timestamp>>16), byte(timestamp>>8), byte(timestamp)
	h[3], h[4], h[5] = byte(length>>16), byte(length>>8), byte(length)
	h[6] = typeID
	h[7], h[8], h[9], h[10] = byte(streamID), byte(streamID>>8), byte(streamID>>16), byte(streamID>>24)
	return h
}

func TestReadSingleChunkMessage(t *testing.T) {
	payload := []byte("hello rtmp")
	in := chunk(0, 3, fmt0Header(1000, uint32(len(payload)), MsgCommandAMF0, 0), payload)

	msg, err := NewChunkReader(bytes.NewReader(in)).ReadMessage()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if msg.Timestamp != 1000 {
		t.Errorf("Timestamp = %d, want 1000", msg.Timestamp)
	}
	if msg.TypeID != MsgCommandAMF0 {
		t.Errorf("TypeID = %d, want %d", msg.TypeID, MsgCommandAMF0)
	}
	if !bytes.Equal(msg.Payload, payload) {
		t.Errorf("Payload = %q, want %q", msg.Payload, payload)
	}
}

func TestReadMessageSplitAcrossChunks(t *testing.T) {
	// 200 bytes at the default 128-byte chunk size: one fmt-0 chunk of
	// 128 and one fmt-3 continuation of 72.
	payload := bytes.Repeat([]byte{0x5A}, 200)

	in := chunk(0, 3, fmt0Header(0, 200, MsgAudio, 1), payload[:128])
	in = append(in, chunk(3, 3, nil, payload[128:])...)

	msg, err := NewChunkReader(bytes.NewReader(in)).ReadMessage()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(msg.Payload) != 200 {
		t.Fatalf("Payload length = %d, want 200", len(msg.Payload))
	}
	if !bytes.Equal(msg.Payload, payload) {
		t.Error("reassembled payload does not match")
	}
}

func TestSetChunkSizeChangesFraming(t *testing.T) {
	payload := bytes.Repeat([]byte{0x01}, 300)
	in := chunk(0, 3, fmt0Header(0, 300, MsgVideo, 1), payload)

	r := NewChunkReader(bytes.NewReader(in))
	if err := r.SetChunkSize(4096); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// At 4096 the whole 300-byte payload arrives in one chunk. A reader
	// still assuming 128 would misparse the 129th byte as a chunk header
	// — this is what OBS triggers, since it negotiates 4096 immediately.
	msg, err := r.ReadMessage()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(msg.Payload) != 300 {
		t.Fatalf("Payload length = %d, want 300", len(msg.Payload))
	}
}

func TestFormat1ReusesLengthAndType(t *testing.T) {
	first := bytes.Repeat([]byte{0x11}, 10)
	second := bytes.Repeat([]byte{0x22}, 10)

	in := chunk(0, 4, fmt0Header(100, 10, MsgAudio, 1), first)
	// fmt 1: 3-byte delta, 3-byte length, 1-byte type
	h := []byte{0x00, 0x00, 0x40, 0x00, 0x00, 0x0A, MsgAudio}
	in = append(in, chunk(1, 4, h, second)...)

	r := NewChunkReader(bytes.NewReader(in))
	if _, err := r.ReadMessage(); err != nil {
		t.Fatalf("first message: %v", err)
	}
	msg, err := r.ReadMessage()
	if err != nil {
		t.Fatalf("second message: %v", err)
	}

	if msg.Timestamp != 164 { // 100 + 0x40
		t.Errorf("Timestamp = %d, want 164 — format 1 timestamps are deltas", msg.Timestamp)
	}
	if msg.StreamID != 1 {
		t.Errorf("StreamID = %d, want 1 — format 1 inherits it", msg.StreamID)
	}
}

func TestExtendedTimestamp(t *testing.T) {
	payload := []byte("x")
	h := fmt0Header(0xFFFFFF, 1, MsgVideo, 1)
	in := []byte{0<<6 | 3}
	in = append(in, h...)
	in = append(in, 0x01, 0x00, 0x00, 0x00) // extended timestamp 16777216
	in = append(in, payload...)

	msg, err := NewChunkReader(bytes.NewReader(in)).ReadMessage()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if msg.Timestamp != 0x01000000 {
		t.Errorf("Timestamp = %d, want %d", msg.Timestamp, 0x01000000)
	}
}

func TestExtendedChunkStreamIDs(t *testing.T) {
	payload := []byte("y")

	// csid 0 means "one more byte, plus 64".
	in := []byte{0<<6 | 0, 100}
	in = append(in, fmt0Header(0, 1, MsgAudio, 1)...)
	in = append(in, payload...)

	msg, err := NewChunkReader(bytes.NewReader(in)).ReadMessage()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !bytes.Equal(msg.Payload, payload) {
		t.Errorf("Payload = %q", msg.Payload)
	}
}

func TestRejectsAbsurdMessageLength(t *testing.T) {
	// The largest length the 24-bit field can express, with no data
	// behind it. Without a cap this allocates ~16 MB per connection on a
	// peer's say-so. (16<<20 would not work here: it truncates to zero in
	// three bytes, which is why maxMessageSize is the real bound rather
	// than the wire format.)
	in := chunk(0, 3, fmt0Header(0, 0xFFFFFF, MsgVideo, 1), nil)

	if _, err := NewChunkReader(bytes.NewReader(in)).ReadMessage(); err == nil {
		t.Fatal("expected an error for an oversized message, got nil")
	}
}

func TestBytesReadTracksEverything(t *testing.T) {
	payload := []byte("hello")
	in := chunk(0, 3, fmt0Header(0, uint32(len(payload)), MsgCommandAMF0, 0), payload)

	r := NewChunkReader(bytes.NewReader(in))
	if _, err := r.ReadMessage(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Acknowledgements are byte counts of everything received, headers
	// included. Undercount and the client's window never clears.
	if got := r.BytesRead(); got != uint32(len(in)) {
		t.Errorf("BytesRead = %d, want %d", got, len(in))
	}
}
