package rtmp

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
)

// rw pairs a reader over what the client sends with a buffer capturing
// what the server writes.
type rw struct {
	in  *bytes.Reader
	out bytes.Buffer
}

func (x *rw) Read(p []byte) (int, error)  { return x.in.Read(p) }
func (x *rw) Write(p []byte) (int, error) { return x.out.Write(p) }

func clientBytes(c1 []byte) []byte {
	buf := make([]byte, 0, 1+HandshakeSize*2)
	buf = append(buf, 0x03)
	buf = append(buf, c1...)
	// C2 — clients echo S1, but the server has not sent one yet at the
	// time this fixture is built, so any 1536 bytes will do.
	buf = append(buf, bytes.Repeat([]byte{0xAA}, HandshakeSize)...)
	return buf
}

func TestHandshakeCompletes(t *testing.T) {
	c1 := bytes.Repeat([]byte{0x42}, HandshakeSize)
	conn := &rw{in: bytes.NewReader(clientBytes(c1))}

	if err := Handshake(conn); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	got := conn.out.Bytes()
	if len(got) != 1+HandshakeSize*2 {
		t.Fatalf("wrote %d bytes, want %d", len(got), 1+HandshakeSize*2)
	}
	if got[0] != 0x03 {
		t.Errorf("S0 = %d, want 3", got[0])
	}

	s2 := got[1+HandshakeSize:]
	if !bytes.Equal(s2, c1) {
		t.Error("S2 must echo C1 — clients that verify it will hang up otherwise")
	}
}

func TestHandshakeS1IsNotAllZero(t *testing.T) {
	conn := &rw{in: bytes.NewReader(clientBytes(bytes.Repeat([]byte{0x42}, HandshakeSize)))}
	if err := Handshake(conn); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// The first 8 bytes are time and version fields; the remainder is
	// random. A zero version field is what tells a digest-capable client
	// to fall back to the simple handshake.
	random := conn.out.Bytes()[1+8 : 1+HandshakeSize]
	if bytes.Equal(random, make([]byte, len(random))) {
		t.Error("S1 random payload is all zero")
	}
}

func TestHandshakeRejectsUnknownVersion(t *testing.T) {
	buf := clientBytes(bytes.Repeat([]byte{0x42}, HandshakeSize))
	buf[0] = 0x06 // RTMPE

	if err := Handshake(&rw{in: bytes.NewReader(buf)}); err == nil {
		t.Fatal("expected an error for version 6, got nil")
	}
}

func TestHandshakeRejectsTruncatedInput(t *testing.T) {
	err := Handshake(&rw{in: bytes.NewReader([]byte{0x03, 0x00, 0x01})})
	if err == nil {
		t.Fatal("expected an error, got nil")
	}
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Errorf("error = %v, want it to wrap io.ErrUnexpectedEOF", err)
	}
}

// The point of the fixtures: prove the decoder accepts what real
// encoders actually send, not what the specification says they should.
func TestHandshakeAcceptsRealClients(t *testing.T) {
	matches, err := filepath.Glob(filepath.Join("testdata", "*_c0c1.bin"))
	if err != nil {
		t.Fatal(err)
	}
	if len(matches) == 0 {
		t.Skip("no capture fixtures present")
	}

	for _, path := range matches {
		t.Run(filepath.Base(path), func(t *testing.T) {
			c0c1, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if len(c0c1) != 1+HandshakeSize {
				t.Fatalf("fixture is %d bytes, want %d", len(c0c1), 1+HandshakeSize)
			}

			input := append([]byte{}, c0c1...)
			input = append(input, bytes.Repeat([]byte{0x00}, HandshakeSize)...)

			if err := Handshake(&rw{in: bytes.NewReader(input)}); err != nil {
				t.Fatalf("real client handshake rejected: %v", err)
			}
		})
	}
}
