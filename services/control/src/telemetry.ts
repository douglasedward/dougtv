import { NodeSDK } from '@opentelemetry/sdk-node';
import { getNodeAutoInstrumentations } from '@opentelemetry/auto-instrumentations-node';
import { OTLPTraceExporter } from '@opentelemetry/exporter-trace-otlp-grpc';
import { OTLPMetricExporter } from '@opentelemetry/exporter-metrics-otlp-grpc';
import { PeriodicExportingMetricReader } from '@opentelemetry/sdk-metrics';
import { resourceFromAttributes } from '@opentelemetry/resources';
import { ATTR_SERVICE_NAME, ATTR_SERVICE_VERSION } from '@opentelemetry/semantic-conventions';

const SERVICE_NAME = 'control';

/**
 * The Go telemetry package accepts a bare `host:port`; the Node OTLP gRPC
 * exporter requires a URL. Manifests are written for the Go form, so
 * normalise rather than maintaining two conventions.
 *
 * Empty means "no exporter" — providers still run and context still
 * propagates, output is discarded. Same contract as packages/go/telemetry,
 * which is what keeps tests and bare local runs working.
 */
export function normaliseOtlpEndpoint(raw: string): string | undefined {
  const trimmed = raw.trim();
  if (trimmed === '') return undefined;
  if (/^https?:\/\//.test(trimmed)) return trimmed;
  return `http://${trimmed}`;
}

let sdk: NodeSDK | undefined;

export function startTelemetry(): void {
  if (sdk !== undefined) return;

  const endpoint = normaliseOtlpEndpoint(process.env.OTEL_EXPORTER_OTLP_ENDPOINT ?? '');

  sdk = new NodeSDK({
    resource: resourceFromAttributes({
      [ATTR_SERVICE_NAME]: SERVICE_NAME,
      [ATTR_SERVICE_VERSION]: process.env.SERVICE_VERSION ?? 'dev',
      'deployment.environment.name': process.env.ENVIRONMENT ?? 'local',
    }),
    traceExporter: endpoint ? new OTLPTraceExporter({ url: endpoint }) : undefined,
    metricReader: endpoint
      ? new PeriodicExportingMetricReader({ exporter: new OTLPMetricExporter({ url: endpoint }) })
      : undefined,
    instrumentations: [
      getNodeAutoInstrumentations({
        // Probe traffic would dominate trace volume and tell us nothing.
        '@opentelemetry/instrumentation-http': {
          ignoreIncomingRequestHook: (req) => req.url === '/healthz' || req.url === '/readyz',
        },
        // Noisy and useless here.
        '@opentelemetry/instrumentation-fs': { enabled: false },
      }),
    ],
  });

  sdk.start();
}

export async function shutdownTelemetry(): Promise<void> {
  if (sdk === undefined) return;
  await sdk.shutdown();
  sdk = undefined;
}

// Start on import. Auto-instrumentation patches modules as they are
// required, so this file must be imported before anything it should
// instrument — see the first line of main.ts.
startTelemetry();
