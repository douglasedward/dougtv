package rtmp

import (
	"bytes"
	"encoding/binary"
	"testing"
)

// wantBE32 builds an expected big-endian payload. Named to avoid
// colliding with the production be32 helper — these tests are in the
// same package.
func wantBE32(v uint32) []byte {
	b := make([]byte, 4)
	binary.BigEndian.PutUint32(b, v)
	return b
}

func TestWriteMessageRoundTrips(t *testing.T) {
	var buf bytes.Buffer

	w := NewChunkWriter(&buf)
	payload := []byte("round trip")
	if err := w.WriteMessage(3, Message{
		Timestamp: 42,
		TypeID:    MsgCommandAMF0,
		StreamID:  0,
		Payload:   payload,
	}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if err := w.Flush(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	msg, err := NewChunkReader(bytes.NewReader(buf.Bytes())).ReadMessage()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if msg.Timestamp != 42 || msg.TypeID != MsgCommandAMF0 {
		t.Errorf("header = %+v", msg)
	}
	if !bytes.Equal(msg.Payload, payload) {
		t.Errorf("Payload = %q, want %q", msg.Payload, payload)
	}
}

func TestWriteMessageSplitsAtChunkSize(t *testing.T) {
	var buf bytes.Buffer
	w := NewChunkWriter(&buf)

	payload := bytes.Repeat([]byte{0x7E}, 500) // 4 chunks at the 128 default
	if err := w.WriteMessage(4, Message{TypeID: MsgVideo, StreamID: 1, Payload: payload}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if err := w.Flush(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	msg, err := NewChunkReader(bytes.NewReader(buf.Bytes())).ReadMessage()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !bytes.Equal(msg.Payload, payload) {
		t.Fatalf("payload did not survive chunking: got %d bytes, want %d", len(msg.Payload), len(payload))
	}
}

func TestProtocolControlMessages(t *testing.T) {
	tests := []struct {
		name   string
		send   func(*ChunkWriter) error
		typeID uint8
		body   []byte
	}{
		{
			name:   "window acknowledgement size",
			send:   func(w *ChunkWriter) error { return w.SendWindowAckSize(2500000) },
			typeID: MsgWindowAckSize,
			body:   wantBE32(2500000),
		},
		{
			name:   "acknowledgement",
			send:   func(w *ChunkWriter) error { return w.SendAck(123456) },
			typeID: MsgAck,
			body:   wantBE32(123456),
		},
		{
			name:   "set chunk size",
			send:   func(w *ChunkWriter) error { return w.SendSetChunkSize(4096) },
			typeID: MsgSetChunkSize,
			body:   wantBE32(4096),
		},
		{
			name:   "set peer bandwidth",
			send:   func(w *ChunkWriter) error { return w.SendSetPeerBandwidth(2500000, 2) },
			typeID: MsgSetPeerBandwidth,
			body:   append(wantBE32(2500000), 0x02),
		},
		{
			name:   "stream begin",
			send:   func(w *ChunkWriter) error { return w.SendStreamBegin(1) },
			typeID: MsgUserControl,
			body:   append([]byte{0x00, 0x00}, wantBE32(1)...),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var buf bytes.Buffer
			w := NewChunkWriter(&buf)
			if err := tt.send(w); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if err := w.Flush(); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			msg, err := NewChunkReader(bytes.NewReader(buf.Bytes())).ReadMessage()
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if msg.TypeID != tt.typeID {
				t.Errorf("TypeID = %d, want %d", msg.TypeID, tt.typeID)
			}
			if !bytes.Equal(msg.Payload, tt.body) {
				t.Errorf("Payload = % x, want % x", msg.Payload, tt.body)
			}
		})
	}
}

func TestSetChunkSizeAppliesToSubsequentWrites(t *testing.T) {
	var buf bytes.Buffer
	w := NewChunkWriter(&buf)

	if err := w.SetChunkSize(4096); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	payload := bytes.Repeat([]byte{0x01}, 500)
	if err := w.WriteMessage(4, Message{TypeID: MsgVideo, StreamID: 1, Payload: payload}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if err := w.Flush(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	r := NewChunkReader(bytes.NewReader(buf.Bytes()))
	if err := r.SetChunkSize(4096); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	msg, err := r.ReadMessage()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(msg.Payload) != 500 {
		t.Fatalf("Payload length = %d, want 500", len(msg.Payload))
	}
}

func TestAckWindow(t *testing.T) {
	w := NewAckWindow(1000)

	if w.Due(500) {
		t.Error("Due(500) = true with a 1000-byte window, want false")
	}
	if !w.Due(1000) {
		t.Error("Due(1000) = false, want true — the window is full")
	}
	// Having acknowledged at 1000, the next is due at 2000.
	if w.Due(1500) {
		t.Error("Due(1500) = true, want false — only 500 bytes since the last ack")
	}
	if !w.Due(2000) {
		t.Error("Due(2000) = false, want true")
	}
}

func TestAckWindowSurvivesCounterWrap(t *testing.T) {
	// BytesRead is a uint32 that a long broadcast wraps. Signed
	// subtraction here would stop acknowledging for 4 GB and stall the
	// publisher; unsigned wrapping subtraction keeps counting the real
	// distance across the boundary.
	const lastAck = 4_294_967_000

	w := NewAckWindow(1000)
	if !w.Due(lastAck) {
		t.Fatal("expected an ack near the top of the range")
	}

	// 500 has wrapped past 2^32, but only 796 bytes have genuinely
	// arrived since the last ack — under the window, so nothing is due.
	if w.Due(500) {
		t.Error("Due(500) after wrap = true; only 796 bytes have arrived, window is 1000")
	}

	// 704 is exactly 1000 bytes past lastAck once the wrap is accounted
	// for. This is the assertion that fails under signed subtraction.
	if !w.Due(704) {
		t.Error("Due(704) after wrap = false; 1000 bytes have arrived and an ack is due")
	}
}
