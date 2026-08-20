import { Module } from '@nestjs/common';
import { ChannelModule } from '../channel';
import { StreamSessionService } from './stream-session.service';
import { StreamGrpcController } from './stream.grpc.controller';

@Module({
  imports: [ChannelModule],
  controllers: [StreamGrpcController],
  providers: [StreamSessionService],
  exports: [StreamSessionService],
})
export class StreamSessionModule {}
