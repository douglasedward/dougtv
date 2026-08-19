import { Controller, Get } from '@nestjs/common';

@Controller()
export class HealthController {
  @Get('healthz')
  liveness(): { status: string } {
    return { status: 'ok' };
  }

  @Get('readyz')
  readiness(): { status: string; checks: Record<string, string> } {
    return { status: 'ok', checks: {} };
  }
}
