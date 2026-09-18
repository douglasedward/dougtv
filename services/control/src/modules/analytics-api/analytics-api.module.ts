import { Module } from '@nestjs/common';
import { PlaybackMetricsController } from './playback-metrics.controller';

@Module({
  controllers: [PlaybackMetricsController],
})
export class AnalyticsApiModule {}
