import { ValidationPipe } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { AppModule } from './app.module';
import { loadChaosFromEnv } from '../../../shared/src/chaos-engine';

async function bootstrap() {
  loadChaosFromEnv();
  const app = await NestFactory.create(AppModule);
  app.useGlobalPipes(
    new ValidationPipe({
      whitelist: true,
      transform: true,
      transformOptions: { enableImplicitConversion: true },
    }),
  );
  const port = process.env.PORT || 3001;
  await app.listen(port);
  console.log(
    `Order service [${process.env.INSTANCE_ID || 'default'}] on http://localhost:${port}`,
  );
}

bootstrap();
