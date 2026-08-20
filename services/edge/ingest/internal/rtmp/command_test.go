package rtmp

import (
	"bytes"
	"testing"

	"github.com/douglasedward/dougtv/services/edge/ingest/internal/amf"
)

func encodeCommand(t *testing.T, values ...amf.Value) []byte {
	t.Helper()
	b, err := amf.Encode(nil, values...)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	return b
}

func TestDecodeConnect(t *testing.T) {
	payload := encodeCommand(t,
		"connect",
		float64(1),
		amf.Object{
			{Key: "app", Value: "live"},
			{Key: "tcUrl", Value: "rtmp://localhost:1935/live"},
			{Key: "objectEncoding", Value: float64(0)},
		},
	)

	cmd, err := DecodeCommand(payload)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cmd.Name != "connect" {
		t.Errorf("Name = %q, want connect", cmd.Name)
	}
	if cmd.TransactionID != 1 {
		t.Errorf("TransactionID = %v, want 1", cmd.TransactionID)
	}
	if len(cmd.Args) != 1 {
		t.Fatalf("got %d args, want 1", len(cmd.Args))
	}
	obj, ok := cmd.Args[0].(amf.Object)
	if !ok {
		t.Fatalf("arg is %T, want amf.Object", cmd.Args[0])
	}
	if obj.String("app") != "live" {
		t.Errorf("app = %q", obj.String("app"))
	}
}

func TestDecodeCommandRejectsGarbage(t *testing.T) {
	for _, tt := range []struct {
		name    string
		payload []byte
	}{
		{"empty", nil},
		{"no transaction id", encodeCommand(t, "connect")},
		{"name is not a string", encodeCommand(t, float64(3), float64(1))},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := DecodeCommand(tt.payload); err == nil {
				t.Fatal("expected an error, got nil")
			}
		})
	}
}

func TestStreamKeyFromPublish(t *testing.T) {
	tests := []struct {
		name string
		args []amf.Value
		want string
	}{
		{
			name: "plain key",
			args: []amf.Value{nil, "dtv_abc123", "live"},
			want: "dtv_abc123",
		},
		{
			// OBS appends query parameters when the URL has them, and
			// ffmpeg passes through whatever the user typed.
			name: "key with query parameters",
			args: []amf.Value{nil, "dtv_abc123?token=x&y=2", "live"},
			want: "dtv_abc123",
		},
		{
			name: "no publish type argument",
			args: []amf.Value{nil, "dtv_abc123"},
			want: "dtv_abc123",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := StreamKeyFromPublish(tt.args)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tt.want {
				t.Errorf("got %q, want %q", got, tt.want)
			}
		})
	}
}

func TestStreamKeyFromPublishRejectsBadArgs(t *testing.T) {
	for _, tt := range []struct {
		name string
		args []amf.Value
	}{
		{"no arguments", nil},
		{"command object only", []amf.Value{nil}},
		{"empty name", []amf.Value{nil, ""}},
		{"only query parameters", []amf.Value{nil, "?token=x"}},
		{"name is not a string", []amf.Value{nil, float64(7)}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := StreamKeyFromPublish(tt.args); err == nil {
				t.Fatal("expected an error, got nil")
			}
		})
	}
}

func TestSendConnectSuccess(t *testing.T) {
	var buf bytes.Buffer
	w := NewChunkWriter(&buf)

	if err := w.SendConnectSuccess(1); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if err := w.Flush(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	msg, err := NewChunkReader(bytes.NewReader(buf.Bytes())).ReadMessage()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if msg.TypeID != MsgCommandAMF0 {
		t.Fatalf("TypeID = %d, want %d", msg.TypeID, MsgCommandAMF0)
	}

	values, err := amf.Decode(msg.Payload)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if values[0] != "_result" {
		t.Errorf("name = %#v, want _result", values[0])
	}
	if values[1] != float64(1) {
		t.Errorf("transaction id = %#v, want 1", values[1])
	}

	info, ok := values[3].(amf.Object)
	if !ok {
		t.Fatalf("info is %T, want amf.Object", values[3])
	}
	if info.String("code") != "NetConnection.Connect.Success" {
		t.Errorf("code = %q", info.String("code"))
	}
	// Publishers check this before deciding which AMF version to speak.
	if v, _ := info.Get("objectEncoding"); v != float64(0) {
		t.Errorf("objectEncoding = %#v, want 0", v)
	}
}

func TestSendOnStatusPublishStart(t *testing.T) {
	var buf bytes.Buffer
	w := NewChunkWriter(&buf)

	if err := w.SendOnStatus(1, "status", "NetStream.Publish.Start", "publishing"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if err := w.Flush(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	msg, err := NewChunkReader(bytes.NewReader(buf.Bytes())).ReadMessage()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if msg.StreamID != 1 {
		t.Errorf("StreamID = %d, want 1 — onStatus rides the stream it describes", msg.StreamID)
	}

	values, err := amf.Decode(msg.Payload)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if values[0] != "onStatus" {
		t.Errorf("name = %#v", values[0])
	}
	info, ok := values[3].(amf.Object)
	if !ok {
		t.Fatalf("info is %T, want amf.Object", values[3])
	}
	if info.String("code") != "NetStream.Publish.Start" {
		t.Errorf("code = %q", info.String("code"))
	}
}

func TestSendCommandError(t *testing.T) {
	var buf bytes.Buffer
	w := NewChunkWriter(&buf)

	if err := w.SendCommandError(3, "NetStream.Publish.BadName", "stream key rejected"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if err := w.Flush(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	msg, err := NewChunkReader(bytes.NewReader(buf.Bytes())).ReadMessage()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	values, err := amf.Decode(msg.Payload)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if values[0] != "_error" {
		t.Errorf("name = %#v, want _error", values[0])
	}
	info, ok := values[3].(amf.Object)
	if !ok {
		t.Fatalf("info is %T, want amf.Object", values[3])
	}
	if info.String("level") != "error" {
		t.Errorf("level = %q, want error", info.String("level"))
	}
}
