import { BadRequestException, Body, Controller, HttpCode, Post } from '@nestjs/common';
import { parsePlaybackMetric, recordPlaybackMetric } from './playback-metrics';

@Controller('api/v1')
export class PlaybackMetricsController {
  /**
   * The player posts here every few seconds. 204 rather than a body:
   * there is nothing useful to say back, and a response the player
   * ignores is bytes on every viewer's connection.
   */
  @Post('playback-metrics')
  @HttpCode(204)
  record(@Body() body: unknown): void {
    const metric = parsePlaybackMetric(body);
    if (metric === null) {
      throw new BadRequestException('malformed playback metric');
    }
    recordPlaybackMetric(metric);
  }
}
