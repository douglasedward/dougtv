package rtmp

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"sync"
)

// Chunk stream ids by convention: 2 carries protocol control messages,
// 3 carries commands.
const (
	csidControl uint32 = 2
	csidCommand uint32 = 3
)

// userControlStreamBegin is user control event type 0.
const userControlStreamBegin uint16 = 0

// ChunkWriter serialises messages onto a connection.
//
// Writes are mutex-guarded because the connection goroutine and the
// acknowledgement path both write, and interleaving two messages' chunks
// would corrupt the stream irrecoverably.
type ChunkWriter struct {
	mu        sync.Mutex
	w         *bufio.Writer
	chunkSize uint32
}

// NewChunkWriter wraps w, buffering writes.
func NewChunkWriter(w io.Writer) *ChunkWriter {
	return &ChunkWriter{
		w:         bufio.NewWriterSize(w, 64*1024),
		chunkSize: defaultChunkSize,
	}
}

// SetChunkSize changes the size used for subsequent writes. Send the
// peer a Set Chunk Size message first, or it will misparse everything
// after.
func (cw *ChunkWriter) SetChunkSize(size uint32) error {
	if size == 0 || size > maxChunkSize {
		return fmt.Errorf("rtmp: chunk size %d out of range (0,%d]", size, maxChunkSize)
	}
	cw.mu.Lock()
	defer cw.mu.Unlock()
	cw.chunkSize = size
	return nil
}

// Flush writes any buffered bytes to the underlying connection.
func (cw *ChunkWriter) Flush() error {
	cw.mu.Lock()
	defer cw.mu.Unlock()
	return cw.w.Flush()
}

// WriteMessage writes msg as a format-0 chunk followed by format-3
// continuations.
//
// Always format 0: the differential formats save a handful of bytes per
// message on a path that carries kilobytes, and getting their inherited
// state wrong is a decoding bug on the far end. Not worth it.
func (cw *ChunkWriter) WriteMessage(csid uint32, msg Message) error {
	cw.mu.Lock()
	defer cw.mu.Unlock()
	return cw.writeMessageLocked(csid, msg)
}

func (cw *ChunkWriter) writeMessageLocked(csid uint32, msg Message) error {
	if csid < 2 || csid > 63 {
		// Only the single-byte form is emitted; nothing here needs more.
		return fmt.Errorf("rtmp: chunk stream id %d out of the supported range [2,63]", csid)
	}

	timestamp := msg.Timestamp
	extended := timestamp >= 0xFFFFFF

	header := make([]byte, 0, 16)
	header = append(header, byte(csid)) // format 0

	if extended {
		header = append(header, 0xFF, 0xFF, 0xFF)
	} else {
		header = append(header, byte(timestamp>>16), byte(timestamp>>8), byte(timestamp))
	}

	length := uint32(len(msg.Payload))
	header = append(header, byte(length>>16), byte(length>>8), byte(length))
	header = append(header, msg.TypeID)

	var sid [4]byte
	binary.LittleEndian.PutUint32(sid[:], msg.StreamID)
	header = append(header, sid[:]...)

	if extended {
		var ext [4]byte
		binary.BigEndian.PutUint32(ext[:], timestamp)
		header = append(header, ext[:]...)
	}

	if _, err := cw.w.Write(header); err != nil {
		return err
	}

	for offset := uint32(0); offset < length; {
		n := length - offset
		if n > cw.chunkSize {
			n = cw.chunkSize
		}
		if offset > 0 {
			// Format 3 continuation.
			if err := cw.w.WriteByte(byte(3<<6 | csid)); err != nil {
				return err
			}
			if extended {
				var ext [4]byte
				binary.BigEndian.PutUint32(ext[:], timestamp)
				if _, err := cw.w.Write(ext[:]); err != nil {
					return err
				}
			}
		}
		if _, err := cw.w.Write(msg.Payload[offset : offset+n]); err != nil {
			return err
		}
		offset += n
	}

	return cw.w.Flush()
}

func (cw *ChunkWriter) sendControl(typeID uint8, payload []byte) error {
	cw.mu.Lock()
	defer cw.mu.Unlock()
	return cw.writeMessageLocked(csidControl, Message{TypeID: typeID, StreamID: 0, Payload: payload})
}

// SendWindowAckSize tells the peer how many bytes we will receive before
// acknowledging. Sent during connect; omitting it leaves the peer's
// window at its own default and makes stalls harder to reason about.
func (cw *ChunkWriter) SendWindowAckSize(size uint32) error {
	return cw.sendControl(MsgWindowAckSize, be32(size))
}

// SendSetPeerBandwidth asks the peer to cap its output. limitType 2 is
// "dynamic", which is what every server sends in practice.
func (cw *ChunkWriter) SendSetPeerBandwidth(size uint32, limitType byte) error {
	return cw.sendControl(MsgSetPeerBandwidth, append(be32(size), limitType))
}

// SendSetChunkSize announces a new chunk size and then adopts it.
func (cw *ChunkWriter) SendSetChunkSize(size uint32) error {
	if err := cw.sendControl(MsgSetChunkSize, be32(size)); err != nil {
		return err
	}
	return cw.SetChunkSize(size)
}

// SendAck reports the total number of bytes received so far.
//
// This is the message whose absence makes a hand-rolled server stall
// after about ninety seconds: the peer stops sending once its
// unacknowledged window fills, and neither side reports an error.
func (cw *ChunkWriter) SendAck(sequenceNumber uint32) error {
	return cw.sendControl(MsgAck, be32(sequenceNumber))
}

// SendStreamBegin tells the peer a stream is live. Publishers expect it
// before the onStatus that confirms their publish.
func (cw *ChunkWriter) SendStreamBegin(streamID uint32) error {
	payload := make([]byte, 6)
	binary.BigEndian.PutUint16(payload[0:2], userControlStreamBegin)
	binary.BigEndian.PutUint32(payload[2:6], streamID)
	return cw.sendControl(MsgUserControl, payload)
}

// AckWindow decides when an acknowledgement is due.
type AckWindow struct {
	size    uint32
	lastAck uint32
}

// NewAckWindow returns a window of the given size in bytes.
func NewAckWindow(size uint32) *AckWindow {
	return &AckWindow{size: size}
}

// Due reports whether an acknowledgement should be sent for the given
// running byte count, and records that it was.
//
// The subtraction is deliberately unsigned and wrapping: bytesRead is a
// uint32 that a long broadcast will overflow, and a signed comparison
// would stop acknowledging for four gigabytes after the wrap — a stall
// that would only appear on streams long enough to be painful to debug.
func (w *AckWindow) Due(bytesRead uint32) bool {
	if w.size == 0 {
		return false
	}
	if bytesRead-w.lastAck >= w.size {
		w.lastAck = bytesRead
		return true
	}
	return false
}

func be32(v uint32) []byte {
	b := make([]byte, 4)
	binary.BigEndian.PutUint32(b, v)
	return b
}
