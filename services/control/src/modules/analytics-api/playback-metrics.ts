import { metrics } from '@opentelemetry/api';

/**
 * Nothing physical is slower than this. The endpoint is
 * unauthenticated, so a single hostile report would otherwise move
 * every percentile in the series this phase publishes.
 */
export const MAX_LATENCY_SECONDS = 600;

/** Matches the ladder in the transcoder. Anything else is 'unknown'. */
const KNOWN_RENDITIONS = new Set(['1080p', '720p', '480p']);

const SLUG = /^[a-z0-9][a-z0-9-]{0,63}$/;

export interface PlaybackMetric {
  channelSlug: string;
  latencySeconds: number;
  bufferSeconds: number | undefined;
  rendition: string;
}

/**
 * Parses one browser report, or returns null.
 *
 * Every field here becomes either a metric value or a metric label, and
 * all of it comes from an unauthenticated public endpoint — so the
 * shape is checked, the value is clamped to something physical, and the
 * label set is closed.
 */
export function parsePlaybackMetric(body: unknown): PlaybackMetric | null {
  if (typeof body !== 'object' || body === null) return null;
  const raw = body as Record<string, unknown>;

  const channelSlug = raw.channelSlug;
  if (typeof channelSlug !== 'string' || !SLUG.test(channelSlug)) return null;

  const latencySeconds = raw.latencySeconds;
  if (typeof latencySeconds !== 'number' || !Number.isFinite(latencySeconds)) return null;
  if (latencySeconds < 0 || latencySeconds > MAX_LATENCY_SECONDS) return null;

  const rawBuffer = raw.bufferSeconds;
  const bufferSeconds =
    typeof rawBuffer === 'number' && Number.isFinite(rawBuffer) && rawBuffer >= 0
      ? rawBuffer
      : undefined;

  const rawRendition = raw.rendition;
  const rendition =
    typeof rawRendition === 'string' && KNOWN_RENDITIONS.has(rawRendition)
      ? rawRendition
      : 'unknown';

  return { channelSlug, latencySeconds, bufferSeconds, rendition };
}

const meter = metrics.getMeter('control');

/**
 * The published number. Spec §6: a live series with p50 and p99 that
 * can be watched degrading under load, rather than one figure measured
 * once by hand.
 */
const latency = meter.createHistogram('playback_latency_seconds', {
  description: 'Glass-to-glass latency as computed by the player from EXT-X-PROGRAM-DATE-TIME',
  unit: 's',
});

const buffer = meter.createHistogram('playback_buffer_seconds', {
  description: 'How much media the player has ahead of its playhead',
  unit: 's',
});

export function recordPlaybackMetric(m: PlaybackMetric): void {
  const attributes = { channel: m.channelSlug, rendition: m.rendition };
  latency.record(m.latencySeconds, attributes);
  if (m.bufferSeconds !== undefined) {
    buffer.record(m.bufferSeconds, attributes);
  }
}
