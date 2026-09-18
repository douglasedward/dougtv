// Package metrics owns ingest's OpenTelemetry instruments.
//
// Instrument names carry no _total suffix: the Prometheus exporter in
// the collector appends it to counters. Naming the instrument
// ingest_publish_rejected_total would surface as
// ingest_publish_rejected_total_total in Grafana.
package metrics

import (
	"context"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

var (
	// SessionsActive is the number of publishers currently connected.
	SessionsActive metric.Int64UpDownCounter

	// PublishRejected counts refused publish attempts, by reason.
	PublishRejected metric.Int64Counter

	// FramesDropped counts frames the bounded pipeline discarded.
	FramesDropped metric.Int64Counter

	// ControlCallDuration measures the ingest -> control hop, by method
	// and outcome, so the 200ms budget can be checked against reality
	// rather than assumed.
	ControlCallDuration metric.Float64Histogram

	// DownstreamReconnects counts media streams re-established after a
	// break. Non-zero means some viewer saw a discontinuity.
	DownstreamReconnects metric.Int64Counter

	// DownstreamFailures counts sessions ended because the transcoder
	// could not be reached even after the retry.
	DownstreamFailures metric.Int64Counter
)

// Rejection reasons. Kept as constants so the label set stays bounded —
// a free-form reason string would blow up cardinality.
const (
	ReasonInvalidKey         = "invalid_key"
	ReasonControlUnavailable = "control_unavailable"
	ReasonBreakerOpen        = "breaker_open"
	ReasonBadPublishCommand  = "bad_publish_command"
	ReasonDraining           = "draining"
)

// Init creates every instrument. Call once, after telemetry.Init.
func Init() error {
	meter := otel.Meter("ingest")

	var err error
	if SessionsActive, err = meter.Int64UpDownCounter(
		"rtmp_sessions_active",
		metric.WithDescription("RTMP publishers currently connected"),
	); err != nil {
		return err
	}
	if PublishRejected, err = meter.Int64Counter(
		"ingest_publish_rejected",
		metric.WithDescription("Publish attempts refused, by reason"),
	); err != nil {
		return err
	}
	if FramesDropped, err = meter.Int64Counter(
		"ingest_frames_dropped",
		metric.WithDescription("Frames discarded because the pipeline buffer was full"),
	); err != nil {
		return err
	}
	if ControlCallDuration, err = meter.Float64Histogram(
		"ingest_control_call_duration_seconds",
		metric.WithDescription("Duration of synchronous calls to control"),
		metric.WithUnit("s"),
	); err != nil {
		return err
	}
	if DownstreamReconnects, err = meter.Int64Counter(
		"ingest_downstream_reconnects",
		metric.WithDescription("Media streams re-established after a break"),
	); err != nil {
		return err
	}
	if DownstreamFailures, err = meter.Int64Counter(
		"ingest_downstream_failures",
		metric.WithDescription("Sessions ended because the transcoder was unreachable"),
	); err != nil {
		return err
	}
	return nil
}

// RecordRejection is a convenience wrapper so callers do not each
// construct the attribute set. Safe before Init, which tests rely on.
func RecordRejection(ctx context.Context, reason string) {
	if PublishRejected == nil {
		return
	}
	PublishRejected.Add(ctx, 1, metric.WithAttributes(attribute.String("reason", reason)))
}
