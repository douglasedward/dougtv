package rtmp

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
)

// RTMP message type ids.
const (
	MsgSetChunkSize     uint8 = 1
	MsgAbort            uint8 = 2
	MsgAck              uint8 = 3
	MsgUserControl      uint8 = 4
	MsgWindowAckSize    uint8 = 5
	MsgSetPeerBandwidth uint8 = 6
	MsgAudio            uint8 = 8
	MsgVideo            uint8 = 9
	MsgDataAMF0         uint8 = 18
	MsgCommandAMF0      uint8 = 20
)

const (
	// defaultChunkSize is what the protocol mandates until a peer sends
	// Set Chunk Size. OBS raises it to 4096 during connect.
	defaultChunkSize uint32 = 128

	// maxChunkSize bounds what a peer may negotiate. The specification
	// permits values up to 0x7FFFFFFF; honouring that would let a peer
	// make us allocate 2 GB.
	maxChunkSize uint32 = 1 << 20

	// maxMessageSize caps one reassembled message. A keyframe at 4.5 Mbps
	// is well under a megabyte; 8 MB is generous and still bounded.
	maxMessageSize uint32 = 8 << 20

	// maxChunkStreams bounds the per-connection stream table so a peer
	// cannot exhaust memory by cycling chunk stream ids.
	maxChunkStreams = 64
)

// Message is one reassembled RTMP message.
type Message struct {
	Timestamp uint32
	TypeID    uint8
	StreamID  uint32
	Payload   []byte
}

// chunkStream is the per-csid decoding state. RTMP headers are
// differential: format 1, 2 and 3 chunks inherit fields from the previous
// chunk on the same stream, so this state is not an optimisation — it is
// required to decode at all.
type chunkStream struct {
	timestamp   uint32
	delta       uint32
	length      uint32
	typeID      uint8
	streamID    uint32
	hasExtended bool
	payload     []byte
}

// ChunkReader reassembles messages from a chunk stream. It is not safe
// for concurrent use; one connection owns one reader on one goroutine.
type ChunkReader struct {
	r         *bufio.Reader
	chunkSize uint32
	streams   map[uint32]*chunkStream
	bytesRead uint32
}

// NewChunkReader wraps r, buffering reads.
func NewChunkReader(r io.Reader) *ChunkReader {
	return &ChunkReader{
		r:         bufio.NewReaderSize(r, 64*1024),
		chunkSize: defaultChunkSize,
		streams:   make(map[uint32]*chunkStream),
	}
}

// SetChunkSize applies a peer's Set Chunk Size. Called by the connection
// loop when it decodes that message; getting this wrong makes every
// subsequent read misparse.
func (cr *ChunkReader) SetChunkSize(size uint32) error {
	if size == 0 || size > maxChunkSize {
		return fmt.Errorf("rtmp: peer requested chunk size %d, want (0,%d]", size, maxChunkSize)
	}
	cr.chunkSize = size
	return nil
}

// BytesRead is every byte consumed from the peer, headers included. The
// acknowledgement window is denominated in these.
func (cr *ChunkReader) BytesRead() uint32 { return cr.bytesRead }

// ReadMessage returns the next complete message, reading as many chunks
// as it takes.
func (cr *ChunkReader) ReadMessage() (*Message, error) {
	for {
		msg, err := cr.readChunk()
		if err != nil {
			return nil, err
		}
		if msg != nil {
			return msg, nil
		}
	}
}

func (cr *ChunkReader) readChunk() (*Message, error) {
	b0, err := cr.readByte()
	if err != nil {
		return nil, err
	}

	format := b0 >> 6
	csid := uint32(b0 & 0x3F)
	switch csid {
	case 0:
		b, err := cr.readByte()
		if err != nil {
			return nil, err
		}
		csid = uint32(b) + 64
	case 1:
		var b [2]byte
		if err := cr.readFull(b[:]); err != nil {
			return nil, err
		}
		csid = uint32(binary.LittleEndian.Uint16(b[:])) + 64
	}

	cs, ok := cr.streams[csid]
	if !ok {
		if len(cr.streams) >= maxChunkStreams {
			return nil, fmt.Errorf("rtmp: more than %d chunk streams on one connection", maxChunkStreams)
		}
		cs = &chunkStream{}
		cr.streams[csid] = cs
	}

	var ts uint32
	switch format {
	case 0:
		var h [11]byte
		if err := cr.readFull(h[:]); err != nil {
			return nil, err
		}
		ts = uint24(h[0:3])
		cs.length = uint24(h[3:6])
		cs.typeID = h[6]
		cs.streamID = binary.LittleEndian.Uint32(h[7:11])
		cs.delta = 0
	case 1:
		var h [7]byte
		if err := cr.readFull(h[:]); err != nil {
			return nil, err
		}
		ts = uint24(h[0:3])
		cs.length = uint24(h[3:6])
		cs.typeID = h[6]
	case 2:
		var h [3]byte
		if err := cr.readFull(h[:]); err != nil {
			return nil, err
		}
		ts = uint24(h[0:3])
	case 3:
		// Everything is inherited.
	}

	if format != 3 {
		cs.hasExtended = ts == 0xFFFFFF
	}
	if cs.hasExtended {
		// Continuation chunks repeat the extended timestamp. The
		// specification is ambiguous here and implementations differ;
		// OBS and ffmpeg both repeat it, and reading it when it is
		// absent would desynchronise the stream — which is why
		// hasExtended is sticky per chunk stream rather than per chunk.
		var ext [4]byte
		if err := cr.readFull(ext[:]); err != nil {
			return nil, err
		}
		ts = binary.BigEndian.Uint32(ext[:])
	}

	switch format {
	case 0:
		cs.timestamp = ts
	case 1, 2:
		cs.delta = ts
		cs.timestamp += ts
	case 3:
		// A format-3 chunk that begins a new message repeats the previous
		// delta; one that continues a message adds nothing.
		if len(cs.payload) == 0 {
			cs.timestamp += cs.delta
		}
	}

	if cs.length > maxMessageSize {
		return nil, fmt.Errorf("rtmp: message length %d exceeds the %d byte cap", cs.length, maxMessageSize)
	}

	if cs.payload == nil {
		cs.payload = make([]byte, 0, cs.length)
	}

	remaining := cs.length - uint32(len(cs.payload))
	n := remaining
	if n > cr.chunkSize {
		n = cr.chunkSize
	}

	buf := make([]byte, n)
	if err := cr.readFull(buf); err != nil {
		return nil, err
	}
	cs.payload = append(cs.payload, buf...)

	if uint32(len(cs.payload)) < cs.length {
		return nil, nil // more chunks to come
	}

	msg := &Message{
		Timestamp: cs.timestamp,
		TypeID:    cs.typeID,
		StreamID:  cs.streamID,
		Payload:   cs.payload,
	}
	cs.payload = nil
	return msg, nil
}

func (cr *ChunkReader) readByte() (byte, error) {
	b, err := cr.r.ReadByte()
	if err != nil {
		return 0, err
	}
	cr.bytesRead++
	return b, nil
}

func (cr *ChunkReader) readFull(p []byte) error {
	n, err := io.ReadFull(cr.r, p)
	cr.bytesRead += uint32(n)
	return err
}

func uint24(b []byte) uint32 {
	return uint32(b[0])<<16 | uint32(b[1])<<8 | uint32(b[2])
}
