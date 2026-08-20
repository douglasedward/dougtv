package amf

import (
	"bytes"
	"testing"
)

func TestDecodeScalars(t *testing.T) {
	tests := []struct {
		name string
		in   []byte
		want Value
		n    int
	}{
		{"number", []byte{0x00, 0x40, 0x59, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00}, float64(100), 9},
		{"true", []byte{0x01, 0x01}, true, 2},
		{"false", []byte{0x01, 0x00}, false, 2},
		{"string", append([]byte{0x02, 0x00, 0x04}, []byte("live")...), "live", 7},
		{"null", []byte{0x05}, nil, 1},
		{"undefined", []byte{0x06}, nil, 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, n, err := DecodeValue(tt.in)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tt.want {
				t.Errorf("value = %#v, want %#v", got, tt.want)
			}
			if n != tt.n {
				t.Errorf("consumed %d bytes, want %d", n, tt.n)
			}
		})
	}
}

func TestDecodeObject(t *testing.T) {
	// { app: "live", objectEncoding: 0 }
	in := []byte{0x03}
	in = append(in, 0x00, 0x03)
	in = append(in, []byte("app")...)
	in = append(in, 0x02, 0x00, 0x04)
	in = append(in, []byte("live")...)
	in = append(in, 0x00, 0x0e)
	in = append(in, []byte("objectEncoding")...)
	in = append(in, 0x00, 0, 0, 0, 0, 0, 0, 0, 0)
	in = append(in, 0x00, 0x00, 0x09)

	got, n, err := DecodeValue(in)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if n != len(in) {
		t.Errorf("consumed %d bytes, want %d", n, len(in))
	}

	obj, ok := got.(Object)
	if !ok {
		t.Fatalf("got %T, want amf.Object", got)
	}
	if obj.String("app") != "live" {
		t.Errorf("app = %q, want %q", obj.String("app"), "live")
	}
	// Order is preserved, which is what makes encoding round-trippable.
	if obj[0].Key != "app" || obj[1].Key != "objectEncoding" {
		t.Errorf("key order = %q, %q; want app, objectEncoding", obj[0].Key, obj[1].Key)
	}
}

func TestDecodeECMAArrayUsesTerminatorNotCount(t *testing.T) {
	// An ECMA array whose declared count (99) lies. Real encoders do this;
	// the 0x00 0x00 0x09 terminator is authoritative.
	in := []byte{0x08, 0x00, 0x00, 0x00, 0x63}
	in = append(in, 0x00, 0x08)
	in = append(in, []byte("duration")...)
	in = append(in, 0x00, 0, 0, 0, 0, 0, 0, 0, 0)
	in = append(in, 0x00, 0x00, 0x09)

	got, n, err := DecodeValue(in)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if n != len(in) {
		t.Errorf("consumed %d, want %d", n, len(in))
	}
	if _, ok := got.(Object).Get("duration"); !ok {
		t.Error("duration missing")
	}
}

func TestDecodeCommand(t *testing.T) {
	// The shape every command message has: name, transaction id, then
	// zero or more arguments.
	in := []byte{0x02, 0x00, 0x07}
	in = append(in, []byte("connect")...)
	in = append(in, 0x00, 0x3f, 0xf0, 0, 0, 0, 0, 0, 0)
	in = append(in, 0x05)

	values, err := Decode(in)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(values) != 3 {
		t.Fatalf("got %d values, want 3", len(values))
	}
	if values[0] != "connect" {
		t.Errorf("command = %#v, want connect", values[0])
	}
	if values[1] != float64(1) {
		t.Errorf("transaction id = %#v, want 1", values[1])
	}
}

func TestDecodeShortBuffer(t *testing.T) {
	for _, in := range [][]byte{
		{},
		{0x00, 0x01},
		{0x02, 0x00, 0x10, 'a'},
		{0x03, 0x00, 0x03, 'a', 'p'},
	} {
		if _, _, err := DecodeValue(in); err == nil {
			t.Errorf("DecodeValue(%v) = nil error, want an error", in)
		}
	}
}

func TestDecodeUnsupportedMarker(t *testing.T) {
	if _, _, err := DecodeValue([]byte{0x11, 0x00}); err == nil {
		t.Fatal("expected an error for the AMF3 switch marker, got nil")
	}
}

func TestEncodeRoundTrip(t *testing.T) {
	original := []Value{
		"_result",
		float64(1),
		Object{
			{Key: "fmsVer", Value: "FMS/3,5,7,7009"},
			{Key: "capabilities", Value: float64(31)},
		},
		Object{
			{Key: "level", Value: "status"},
			{Key: "code", Value: "NetConnection.Connect.Success"},
			{Key: "objectEncoding", Value: float64(0)},
		},
	}

	encoded, err := Encode(nil, original...)
	if err != nil {
		t.Fatalf("unexpected encode error: %v", err)
	}

	decoded, err := Decode(encoded)
	if err != nil {
		t.Fatalf("unexpected decode error: %v", err)
	}
	if len(decoded) != len(original) {
		t.Fatalf("got %d values, want %d", len(decoded), len(original))
	}
	if decoded[0] != "_result" {
		t.Errorf("name = %#v", decoded[0])
	}
	info, ok := decoded[3].(Object)
	if !ok {
		t.Fatalf("info is %T, want amf.Object", decoded[3])
	}
	if info.String("code") != "NetConnection.Connect.Success" {
		t.Errorf("code = %q", info.String("code"))
	}
}

func TestEncodeStringLength(t *testing.T) {
	encoded, err := Encode(nil, "ab")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := []byte{0x02, 0x00, 0x02, 'a', 'b'}
	if !bytes.Equal(encoded, want) {
		t.Fatalf("got % x, want % x", encoded, want)
	}
}
