import 'reflect-metadata';
import { Module } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { config } from '../shared/config';
import { providers } from '../shared/providers';
import { OrdersController } from './orders.controller';
import { OrdersService } from './orders.service';
import { OutboxRelay } from './outbox.relay';
import { UpdatesService } from './updates.service';

@Module({
  controllers: [OrdersController],
  providers: [...providers, OrdersService, OutboxRelay, UpdatesService],
})
class ApiModule {}

async function bootstrap() {
  const app = await NestFactory.create(ApiModule);
  app.enableShutdownHooks();
  await app.listen(config.port);
}
bootstrap();
