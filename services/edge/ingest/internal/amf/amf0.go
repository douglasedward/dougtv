// Package amf implements the subset of AMF0 that RTMP command messages
// use: the scalars, objects, and ECMA arrays that OBS and ffmpeg emit.
//
// AMF3 is deliberately absent. Publishers negotiate objectEncoding 0, and
// implementing a second encoding no client asks for is unapplied work.
package amf

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
)

const (
	markerNumber     = 0x00
	markerBoolean    = 0x01
	markerString     = 0x02
	markerObject     = 0x03
	markerNull       = 0x05
	markerUndefined  = 0x06
	markerECMAArray  = 0x08
	markerObjectEnd  = 0x09
	markerStrictArr  = 0x0a
	markerDate       = 0x0b
	markerLongString = 0x0c
)

// ErrShortBuffer means the buffer ended mid-value. It is expected during
// normal operation only if a peer is malformed.
var ErrShortBuffer = errors.New("amf: buffer too short")

// Value is one decoded AMF0 value: float64, bool, string, Object,
// []Value, or nil for null and undefined.
type Value any

// Property is one key/value pair inside an Object.
type Property struct {
	Key   string
	Value Value
}

// Object preserves wire order rather than using a map.
//
// Go map iteration is randomised, so a map would make encoded output
// non-deterministic and round-trip tests flaky — and some clients care
// about property order in the connect response.
type Object []Property

// Get returns the named property and whether it was present.
func (o Object) Get(key string) (Value, bool) {
	for _, p := range o {
		if p.Key == key {
			return p.Value, true
		}
	}
	return nil, false
}

// String returns the property as a string, or "" if absent or another type.
func (o Object) String(key string) string {
	if v, ok := o.Get(key); ok {
		if s, ok := v.(string); ok {
			return s
		}
	}
	return ""
}

// Decode reads every value in b. Command messages are a flat sequence of
// values, so this is the usual entry point.
func Decode(b []byte) ([]Value, error) {
	var values []Value
	for pos := 0; pos < len(b); {
		v, n, err := DecodeValue(b[pos:])
		if err != nil {
			return nil, err
		}
		values = append(values, v)
		pos += n
	}
	return values, nil
}

// DecodeValue reads one value and reports how many bytes it consumed.
func DecodeValue(b []byte) (Value, int, error) {
	if len(b) < 1 {
		return nil, 0, ErrShortBuffer
	}

	switch b[0] {
	case markerNumber:
		if len(b) < 9 {
			return nil, 0, ErrShortBuffer
		}
		return math.Float64frombits(binary.BigEndian.Uint64(b[1:9])), 9, nil

	case markerBoolean:
		if len(b) < 2 {
			return nil, 0, ErrShortBuffer
		}
		return b[1] != 0, 2, nil

	case markerString:
		s, n, err := decodeString(b[1:])
		if err != nil {
			return nil, 0, err
		}
		return s, n + 1, nil

	case markerLongString:
		if len(b) < 5 {
			return nil, 0, ErrShortBuffer
		}
		length := int(binary.BigEndian.Uint32(b[1:5]))
		if len(b) < 5+length {
			return nil, 0, ErrShortBuffer
		}
		return string(b[5 : 5+length]), 5 + length, nil

	case markerNull, markerUndefined:
		return nil, 1, nil

	case markerObject:
		obj, n, err := decodeProperties(b[1:])
		if err != nil {
			return nil, 0, err
		}
		return obj, n + 1, nil

	case markerECMAArray:
		if len(b) < 5 {
			return nil, 0, ErrShortBuffer
		}
		// The 4-byte associative count is advisory and real encoders get
		// it wrong. The 0x00 0x00 0x09 terminator is authoritative.
		obj, n, err := decodeProperties(b[5:])
		if err != nil {
			return nil, 0, err
		}
		return obj, n + 5, nil

	case markerStrictArr:
		if len(b) < 5 {
			return nil, 0, ErrShortBuffer
		}
		count := int(binary.BigEndian.Uint32(b[1:5]))
		pos := 5
		items := make([]Value, 0, min(count, 64))
		for i := 0; i < count; i++ {
			v, n, err := DecodeValue(b[pos:])
			if err != nil {
				return nil, 0, err
			}
			items = append(items, v)
			pos += n
		}
		return items, pos, nil

	case markerDate:
		// float64 milliseconds followed by an int16 timezone that the
		// specification says to ignore.
		if len(b) < 11 {
			return nil, 0, ErrShortBuffer
		}
		return math.Float64frombits(binary.BigEndian.Uint64(b[1:9])), 11, nil

	default:
		return nil, 0, fmt.Errorf("amf: unsupported marker 0x%02x", b[0])
	}
}

func decodeString(b []byte) (string, int, error) {
	if len(b) < 2 {
		return "", 0, ErrShortBuffer
	}
	length := int(binary.BigEndian.Uint16(b[0:2]))
	if len(b) < 2+length {
		return "", 0, ErrShortBuffer
	}
	return string(b[2 : 2+length]), 2 + length, nil
}

func decodeProperties(b []byte) (Object, int, error) {
	var obj Object
	pos := 0
	for {
		if len(b[pos:]) < 3 {
			return nil, 0, ErrShortBuffer
		}
		if b[pos] == 0x00 && b[pos+1] == 0x00 && b[pos+2] == markerObjectEnd {
			return obj, pos + 3, nil
		}

		key, n, err := decodeString(b[pos:])
		if err != nil {
			return nil, 0, err
		}
		pos += n

		val, n, err := DecodeValue(b[pos:])
		if err != nil {
			return nil, 0, err
		}
		pos += n

		obj = append(obj, Property{Key: key, Value: val})
	}
}

// Encode appends the AMF0 encoding of every value to dst.
func Encode(dst []byte, values ...Value) ([]byte, error) {
	var err error
	for _, v := range values {
		dst, err = encodeValue(dst, v)
		if err != nil {
			return nil, err
		}
	}
	return dst, nil
}

func encodeValue(dst []byte, v Value) ([]byte, error) {
	switch t := v.(type) {
	case nil:
		return append(dst, markerNull), nil

	case bool:
		b := byte(0)
		if t {
			b = 1
		}
		return append(dst, markerBoolean, b), nil

	case float64:
		dst = append(dst, markerNumber)
		var buf [8]byte
		binary.BigEndian.PutUint64(buf[:], math.Float64bits(t))
		return append(dst, buf[:]...), nil

	case int:
		return encodeValue(dst, float64(t))

	case string:
		if len(t) > 0xFFFF {
			dst = append(dst, markerLongString)
			var buf [4]byte
			binary.BigEndian.PutUint32(buf[:], uint32(len(t)))
			dst = append(dst, buf[:]...)
			return append(dst, t...), nil
		}
		dst = append(dst, markerString)
		return appendShortString(dst, t), nil

	case Object:
		dst = append(dst, markerObject)
		var err error
		for _, p := range t {
			// Property keys carry no type marker.
			dst = appendShortString(dst, p.Key)
			dst, err = encodeValue(dst, p.Value)
			if err != nil {
				return nil, err
			}
		}
		return append(dst, 0x00, 0x00, markerObjectEnd), nil

	default:
		return nil, fmt.Errorf("amf: cannot encode %T", v)
	}
}

func appendShortString(dst []byte, s string) []byte {
	var buf [2]byte
	binary.BigEndian.PutUint16(buf[:], uint16(len(s)))
	dst = append(dst, buf[:]...)
	return append(dst, s...)
}
