import { NestFactory } from '@nestjs/core';
import { AppModule } from './app.module';
import { loadChaosFromEnv } from '../../../shared/src/chaos-engine';

async function bootstrap() {
  loadChaosFromEnv();
  const app = await NestFactory.create(AppModule);
  const port = process.env.PORT || 3003;
  await app.listen(port);
  console.log(
    `Notification service [${process.env.INSTANCE_ID || 'default'}] on http://localhost:${port}`,
  );
}

bootstrap();
