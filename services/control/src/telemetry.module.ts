import { Module, type OnApplicationShutdown } from '@nestjs/common';
import { shutdownTelemetry } from './telemetry';

/**
 * Telemetry is flushed last and its failure is swallowed, mirroring the
 * Go services' AddNonCritical: a process that shut down cleanly must not
 * report failure because its spans had nowhere to go.
 */
@Module({})
export class TelemetryModule implements OnApplicationShutdown {
  async onApplicationShutdown(): Promise<void> {
    try {
      await shutdownTelemetry();
    } catch (err) {
      console.warn('telemetry shutdown failed', err);
    }
  }
}
