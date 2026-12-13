// Package metrics owns transcoder's OpenTelemetry instruments.
//
// Instrument names carry no _total suffix: the Prometheus exporter in
// the collector appends it to counters.
package metrics

import (
	"context"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

var (
	// SessionsActive is the number of streams being transcoded.
	SessionsActive metric.Int64UpDownCounter

	// FramesReceived counts frames arriving over the media RPC.
	FramesReceived metric.Int64Counter

	// EncoderRestarts counts supervisor restarts, by cause. Non-zero
	// means some viewer saw an EXT-X-DISCONTINUITY.
	EncoderRestarts metric.Int64Counter

	// SegmentUploadDuration measures the S3 PUT. If this dominates
	// the latency breakdown, an origin service becomes justifiable —
	// with a measurement behind it, which is the point.
	SegmentUploadDuration metric.Float64Histogram

	// SegmentUploadFailures counts PUTs that did not land.
	SegmentUploadFailures metric.Int64Counter
)

// Restart causes. Kept as constants so the label set stays bounded.
const (
	CauseStalled = "stalled"
	CauseExited  = "exited"
)

// Init creates every instrument. Call once, after telemetry.Init.
func Init() error {
	meter := otel.Meter("transcoder")

	var err error
	if SessionsActive, err = meter.Int64UpDownCounter(
		"transcoder_sessions_active",
		metric.WithDescription("Streams currently being transcoded"),
	); err != nil {
		return err
	}
	if FramesReceived, err = meter.Int64Counter(
		"transcoder_frames_received",
		metric.WithDescription("Frames received over the media RPC"),
	); err != nil {
		return err
	}
	if EncoderRestarts, err = meter.Int64Counter(
		"encoder_restarts",
		metric.WithDescription("ffmpeg restarts, by cause"),
	); err != nil {
		return err
	}
	if SegmentUploadDuration, err = meter.Float64Histogram(
		"segment_upload_duration_seconds",
		metric.WithDescription("Duration of a segment or playlist PUT to the S3 origin"),
		metric.WithUnit("s"),
	); err != nil {
		return err
	}
	if SegmentUploadFailures, err = meter.Int64Counter(
		"segment_upload_failures",
		metric.WithDescription("Uploads that did not land"),
	); err != nil {
		return err
	}
	return nil
}

// RecordRestart is a convenience wrapper so callers do not each build
// the attribute set. Safe before Init, which tests rely on.
func RecordRestart(ctx context.Context, cause string) {
	if EncoderRestarts == nil {
		return
	}
	EncoderRestarts.Add(ctx, 1, metric.WithAttributes(attribute.String("cause", cause)))
}
