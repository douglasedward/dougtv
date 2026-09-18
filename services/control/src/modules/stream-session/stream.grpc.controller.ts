import { Controller } from '@nestjs/common';
import { GrpcMethod } from '@nestjs/microservices';
// Crossing a module boundary through the public index.ts, which is what
// eslint-plugin-boundaries permits. A deep import here would fail lint.
import { ChannelService } from '../channel';
import { StreamSessionService } from './stream-session.service';
import type { EndReason } from './schema';

const SERVICE_NAME = 'StreamService';

/**
 * proto-loader delivers enum values as their symbolic names. This map is
 * the single place dougtv.stream.v1.EndReason meets the database's
 * string union; an unrecognised value degrades rather than throws,
 * because refusing to close a session over an unknown reason code would
 * leave a row live forever.
 */
const END_REASONS: Record<string, EndReason> = {
  END_REASON_PUBLISHER_DISCONNECTED: 'publisher_disconnected',
  END_REASON_IDLE_TIMEOUT: 'idle_timeout',
  END_REASON_READ_TIMEOUT: 'read_timeout',
  END_REASON_DOWNSTREAM_FAILURE: 'downstream_failure',
  END_REASON_SERVER_SHUTDOWN: 'server_shutdown',
};

interface ValidateStreamKeyRequest {
  streamKey: string;
}
interface StartSessionRequest {
  channelId: string;
  ingestNode: string;
}
interface EndSessionRequest {
  sessionId: string;
  reason?: string;
  renditions?: string[];
}

@Controller()
export class StreamGrpcController {
  constructor(
    private readonly channels: ChannelService,
    private readonly sessions: StreamSessionService,
  ) {}

  @GrpcMethod(SERVICE_NAME, 'ValidateStreamKey')
  async validateStreamKey(
    request: ValidateStreamKeyRequest,
  ): Promise<{ valid: boolean; channelId: string; channelSlug: string }> {
    const resolved = await this.channels.validateStreamKey(request.streamKey ?? '');
    if (!resolved) {
      // Deliberately no detail about why. A publisher learning whether a
      // key exists but is wrong, versus does not exist, is an oracle.
      return { valid: false, channelId: '', channelSlug: '' };
    }
    return { valid: true, channelId: resolved.channelId, channelSlug: resolved.slug };
  }

  @GrpcMethod(SERVICE_NAME, 'StartSession')
  async startSession(request: StartSessionRequest): Promise<{ sessionId: string }> {
    const sessionId = await this.sessions.start(request.channelId, request.ingestNode);
    return { sessionId };
  }

  @GrpcMethod(SERVICE_NAME, 'EndSession')
  async endSession(request: EndSessionRequest): Promise<Record<string, never>> {
    const reason = END_REASONS[request.reason ?? ''] ?? 'publisher_disconnected';
    // proto3 repeated fields arrive as [] when unset, but a hand-built
    // client can still omit them.
    await this.sessions.end(request.sessionId, reason, request.renditions ?? []);
    return {};
  }
}
