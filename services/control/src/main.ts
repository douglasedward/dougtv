// Must be first: auto-instrumentation patches modules at require time.
import './telemetry';
import { dirname, join } from 'node:path';
import { NestFactory } from '@nestjs/core';
import { Transport, type MicroserviceOptions } from '@nestjs/microservices';
import { AppModule } from './app.module';

// Resolve the proto through the package rather than a relative path, so
// it works both from src/ in development and from the flattened tree
// that `pnpm deploy` produces in the image.
const protoRoot = dirname(require.resolve('@dougtv/proto/package.json'));

async function bootstrap(): Promise<void> {
  const app = await NestFactory.create(AppModule);

  // The player runs on a different origin (the Next dev server, or the
  // web pod) and posts latency reports here. Without this every report
  // fails preflight and the series is silently empty.
  app.enableCors({
    origin: process.env.CORS_ORIGIN ?? '*',
    methods: ['GET', 'POST'],
  });

  app.enableShutdownHooks();

  app.connectMicroservice<MicroserviceOptions>(
    {
      transport: Transport.GRPC,
      options: {
        package: 'dougtv.stream.v1',
        protoPath: join(protoRoot, 'dougtv/stream/v1/stream.proto'),
        loader: { includeDirs: [protoRoot] },
        url: `0.0.0.0:${Number(process.env.GRPC_PORT ?? 50051)}`,
      },
    },
    { inheritAppConfig: true },
  );

  await app.startAllMicroservices();

  const port = Number(process.env.PORT ?? 3000);
  await app.listen(port, '0.0.0.0');
}

void bootstrap();
