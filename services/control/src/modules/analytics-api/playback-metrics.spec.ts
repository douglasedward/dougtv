import { parsePlaybackMetric, MAX_LATENCY_SECONDS } from './playback-metrics';

describe('parsePlaybackMetric', () => {
  it('accepts a well-formed report', () => {
    expect(
      parsePlaybackMetric({
        channelSlug: 'demo',
        latencySeconds: 7.4,
        bufferSeconds: 5.1,
        rendition: '720p',
      }),
    ).toEqual({ channelSlug: 'demo', latencySeconds: 7.4, bufferSeconds: 5.1, rendition: '720p' });
  });

  it('rejects a missing or non-numeric latency', () => {
    expect(parsePlaybackMetric({ channelSlug: 'demo' })).toBeNull();
    expect(parsePlaybackMetric({ channelSlug: 'demo', latencySeconds: 'soon' })).toBeNull();
    expect(parsePlaybackMetric({ channelSlug: 'demo', latencySeconds: Number.NaN })).toBeNull();
  });

  it('rejects a latency outside anything physical', () => {
    // The endpoint is unauthenticated. One hostile report of 1e9
    // seconds would move every percentile in the series this phase
    // publishes.
    expect(parsePlaybackMetric({ channelSlug: 'demo', latencySeconds: -1 })).toBeNull();
    expect(
      parsePlaybackMetric({ channelSlug: 'demo', latencySeconds: MAX_LATENCY_SECONDS + 1 }),
    ).toBeNull();
  });

  it('rejects a slug that is not a slug', () => {
    // channelSlug becomes a metric label. Free-form text here is a
    // cardinality bomb with a public endpoint in front of it.
    expect(parsePlaybackMetric({ channelSlug: 'a'.repeat(200), latencySeconds: 1 })).toBeNull();
    expect(parsePlaybackMetric({ channelSlug: 'not a slug!', latencySeconds: 1 })).toBeNull();
    expect(parsePlaybackMetric({ latencySeconds: 1 })).toBeNull();
  });

  it('drops a rendition outside the known ladder', () => {
    const parsed = parsePlaybackMetric({
      channelSlug: 'demo',
      latencySeconds: 1,
      rendition: 'ultra-4k-please',
    });
    expect(parsed?.rendition).toBe('unknown');
  });

  it('tolerates a missing buffer reading', () => {
    expect(parsePlaybackMetric({ channelSlug: 'demo', latencySeconds: 2 })).toEqual({
      channelSlug: 'demo',
      latencySeconds: 2,
      bufferSeconds: undefined,
      rendition: 'unknown',
    });
  });

  it('rejects anything that is not an object', () => {
    expect(parsePlaybackMetric(null)).toBeNull();
    expect(parsePlaybackMetric('{}')).toBeNull();
  });
});
