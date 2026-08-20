import { normaliseOtlpEndpoint } from './telemetry';

describe('normaliseOtlpEndpoint', () => {
  /**
   * The Go telemetry package takes a bare host:port (otlptracegrpc's
   * WithEndpoint), and every existing manifest is written that way. The
   * Node OTLP gRPC exporter wants a URL. Left alone, the same env var
   * that works for ws-gateway silently sends control's spans nowhere.
   */
  it('adds a scheme to a bare host:port', () => {
    expect(normaliseOtlpEndpoint('collector.observability.svc.cluster.local:4317')).toBe(
      'http://collector.observability.svc.cluster.local:4317',
    );
  });

  it('leaves an explicit scheme alone', () => {
    expect(normaliseOtlpEndpoint('https://collector:4317')).toBe('https://collector:4317');
    expect(normaliseOtlpEndpoint('http://collector:4317')).toBe('http://collector:4317');
  });

  it('treats empty as "no exporter", matching the Go package', () => {
    expect(normaliseOtlpEndpoint('')).toBeUndefined();
    expect(normaliseOtlpEndpoint('   ')).toBeUndefined();
  });
});
