import { Module } from '@nestjs/common';
import { HealthController } from './shared/health.controller';
import { DatabaseModule } from './shared/database.module';
import { TelemetryModule } from './telemetry.module';
import { IdentityModule } from './modules/identity';
import { ChannelModule } from './modules/channel';
import { CatalogModule } from './modules/catalog';
import { StreamSessionModule } from './modules/stream-session';
import { RecordingModule } from './modules/recording';
import { BillingModule } from './modules/billing';
import { NotificationsModule } from './modules/notifications';
import { WebhooksModule } from './modules/webhooks';
import { JobsModule } from './modules/jobs';
import { AnalyticsApiModule } from './modules/analytics-api';

@Module({
  imports: [
    DatabaseModule,
    IdentityModule,
    ChannelModule,
    CatalogModule,
    StreamSessionModule,
    RecordingModule,
    BillingModule,
    NotificationsModule,
    WebhooksModule,
    JobsModule,
    AnalyticsApiModule,
    TelemetryModule,
  ],
  controllers: [HealthController],
})
export class AppModule {}
