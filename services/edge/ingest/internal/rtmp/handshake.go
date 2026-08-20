// Package rtmp implements the publish side of RTMP: handshake, chunk
// stream framing, and the command messages an encoder sends to start and
// stop a broadcast. The playback side is deliberately absent.
package rtmp

import (
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"io"
)

const (
	// protocolVersion is the RTMP version byte. 6 is RTMPE (encrypted),
	// which this server does not implement.
	protocolVersion = 0x03

	// HandshakeSize is the fixed length of C1, C2, S1 and S2.
	HandshakeSize = 1536
)

// Handshake performs the server side of the RTMP simple handshake:
// read C0+C1, write S0+S1+S2, read C2.
//
// Only the simple variant is implemented. The digest ("complex")
// handshake exists because Flash Player required HMAC-signed handshakes;
// OBS and ffmpeg both interoperate with a plain echo. Real clients
// advertise digest capability by setting C1's version field non-zero —
// ffmpeg does — and fall back when the server answers with a zero
// version field, which is what S1 below does.
func Handshake(rw io.ReadWriter) error {
	c0c1 := make([]byte, 1+HandshakeSize)
	if _, err := io.ReadFull(rw, c0c1); err != nil {
		return fmt.Errorf("rtmp: read C0+C1: %w", err)
	}
	if c0c1[0] != protocolVersion {
		return fmt.Errorf("rtmp: unsupported protocol version %d (only %d is supported)", c0c1[0], protocolVersion)
	}
	c1 := c0c1[1:]

	s0s1s2 := make([]byte, 1+HandshakeSize*2)
	s0s1s2[0] = protocolVersion

	s1 := s0s1s2[1 : 1+HandshakeSize]
	// time and version fields stay zero; only the random payload matters.
	binary.BigEndian.PutUint32(s1[0:4], 0)
	binary.BigEndian.PutUint32(s1[4:8], 0)
	if _, err := rand.Read(s1[8:]); err != nil {
		return fmt.Errorf("rtmp: generate S1: %w", err)
	}

	// S2 echoes C1 verbatim. Clients that validate the echo hang up on a
	// mismatch, and the cost of getting it right is a copy.
	copy(s0s1s2[1+HandshakeSize:], c1)

	if _, err := rw.Write(s0s1s2); err != nil {
		return fmt.Errorf("rtmp: write S0+S1+S2: %w", err)
	}

	c2 := make([]byte, HandshakeSize)
	if _, err := io.ReadFull(rw, c2); err != nil {
		return fmt.Errorf("rtmp: read C2: %w", err)
	}

	// C2 is read but not validated. It should echo S1, and clients are
	// inconsistent about the time fields; rejecting a mismatch breaks
	// real encoders in exchange for no security property, since the
	// handshake is unauthenticated either way. Authentication is the
	// stream key's job.
	return nil
}
