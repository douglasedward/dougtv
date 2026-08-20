package rtmp

import (
	"fmt"
	"strings"

	"github.com/douglasedward/dougtv/services/edge/ingest/internal/amf"
)

// Command is a decoded AMF0 command message. Every command has a name
// and a transaction id; everything after that is command-specific.
type Command struct {
	Name          string
	TransactionID float64
	Args          []amf.Value
}

// DecodeCommand parses a command message payload.
func DecodeCommand(payload []byte) (Command, error) {
	values, err := amf.Decode(payload)
	if err != nil {
		return Command{}, fmt.Errorf("rtmp: decode command: %w", err)
	}
	if len(values) < 2 {
		return Command{}, fmt.Errorf("rtmp: command has %d values, want at least 2", len(values))
	}

	name, ok := values[0].(string)
	if !ok {
		return Command{}, fmt.Errorf("rtmp: command name is %T, want string", values[0])
	}
	txID, ok := values[1].(float64)
	if !ok {
		return Command{}, fmt.Errorf("rtmp: transaction id is %T, want number", values[1])
	}

	return Command{Name: name, TransactionID: txID, Args: values[2:]}, nil
}

// StreamKeyFromPublish extracts the stream key from a publish command.
//
// The publish command's arguments are (commandObject, publishingName,
// publishingType). The publishing name is what the broadcaster typed
// into the "Stream Key" field, and clients append query parameters to it
// when the ingest URL had any — so everything from the first '?' is
// stripped.
func StreamKeyFromPublish(args []amf.Value) (string, error) {
	if len(args) < 2 {
		return "", fmt.Errorf("rtmp: publish has %d arguments, want at least 2", len(args))
	}

	name, ok := args[1].(string)
	if !ok {
		return "", fmt.Errorf("rtmp: publishing name is %T, want string", args[1])
	}

	if i := strings.IndexByte(name, '?'); i >= 0 {
		name = name[:i]
	}
	if name == "" {
		return "", fmt.Errorf("rtmp: publishing name is empty")
	}
	return name, nil
}

// SendConnectSuccess answers a connect command.
//
// The fmsVer and capabilities values are what every server reports;
// some clients parse them and a few older ones refuse an unfamiliar
// shape. objectEncoding 0 tells the client to keep speaking AMF0, which
// is the only encoding this server decodes.
func (cw *ChunkWriter) SendConnectSuccess(txID float64) error {
	payload, err := amf.Encode(nil,
		"_result",
		txID,
		amf.Object{
			{Key: "fmsVer", Value: "FMS/3,5,7,7009"},
			{Key: "capabilities", Value: float64(31)},
			{Key: "mode", Value: float64(1)},
		},
		amf.Object{
			{Key: "level", Value: "status"},
			{Key: "code", Value: "NetConnection.Connect.Success"},
			{Key: "description", Value: "Connection succeeded."},
			{Key: "objectEncoding", Value: float64(0)},
		},
	)
	if err != nil {
		return err
	}
	return cw.WriteMessage(csidCommand, Message{TypeID: MsgCommandAMF0, StreamID: 0, Payload: payload})
}

// SendCreateStreamSuccess answers createStream with the id the client
// should use for subsequent stream messages.
func (cw *ChunkWriter) SendCreateStreamSuccess(txID float64, streamID uint32) error {
	payload, err := amf.Encode(nil, "_result", txID, nil, float64(streamID))
	if err != nil {
		return err
	}
	return cw.WriteMessage(csidCommand, Message{TypeID: MsgCommandAMF0, StreamID: 0, Payload: payload})
}

// SendOnStatus reports a stream status change. Publishers wait for
// NetStream.Publish.Start before sending media.
func (cw *ChunkWriter) SendOnStatus(streamID uint32, level, code, description string) error {
	payload, err := amf.Encode(nil,
		"onStatus",
		float64(0), // status messages carry no transaction
		nil,
		amf.Object{
			{Key: "level", Value: level},
			{Key: "code", Value: code},
			{Key: "description", Value: description},
		},
	)
	if err != nil {
		return err
	}
	return cw.WriteMessage(csidCommand, Message{TypeID: MsgCommandAMF0, StreamID: streamID, Payload: payload})
}

// SendCommandError rejects a command. Sent before hanging up on a
// publisher whose key did not validate, so the encoder shows a reason
// rather than a bare disconnect.
func (cw *ChunkWriter) SendCommandError(txID float64, code, description string) error {
	payload, err := amf.Encode(nil,
		"_error",
		txID,
		nil,
		amf.Object{
			{Key: "level", Value: "error"},
			{Key: "code", Value: code},
			{Key: "description", Value: description},
		},
	)
	if err != nil {
		return err
	}
	return cw.WriteMessage(csidCommand, Message{TypeID: MsgCommandAMF0, StreamID: 0, Payload: payload})
}
