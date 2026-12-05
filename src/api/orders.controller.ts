import {
  BadRequestException, Body, ConflictException, Controller, Get, Headers, Inject,
  NotFoundException, Param, Post, Query, Res, Sse, UnprocessableEntityException,
} from '@nestjs/common';
import type { Response } from 'express';
import Redis from 'ioredis';
import { REDIS } from '../shared/providers';
import { withIdempotency } from './idempotency';
import { CreateOrder, OrdersService } from './orders.service';
import { UpdatesService } from './updates.service';

const UUID = /^[0-9a-f-]{36}$/i;

function validate(body: any): CreateOrder {
  const { customerId, amountCents } = body ?? {};
  if (typeof customerId !== 'string' || customerId.length === 0 || customerId.length > 64) {
    throw new BadRequestException('customerId must be a 1-64 char string');
  }
  if (!Number.isInteger(amountCents) || amountCents <= 0) {
    throw new BadRequestException('amountCents must be a positive integer');
  }
  return { customerId, amountCents };
}

@Controller('orders')
export class OrdersController {
  constructor(
    private readonly orders: OrdersService,
    private readonly updates: UpdatesService,
    @Inject(REDIS) private readonly redis: Redis,
  ) {}

  // Declared before GET :id so "/orders/stream" is not read as an id.
  @Sse('stream')
  stream(@Query('orderId') orderId?: string) {
    return this.updates.stream(orderId);
  }

  @Post()
  async create(
    @Headers('idempotency-key') key: string | undefined,
    @Body() body: unknown,
    @Res({ passthrough: true }) res: Response,
  ) {
    if (!key || key.length > 128) throw new BadRequestException('Idempotency-Key header (max 128 chars) is required');
    const dto = validate(body);
    const out = await withIdempotency(this.redis, key, dto, 24 * 3600, async () => ({
      status: 201,
      body: await this.orders.create(dto, key),
    }));
    if (out.kind === 'in_flight') throw new ConflictException('A request with this Idempotency-Key is in progress');
    if (out.kind === 'mismatch') throw new UnprocessableEntityException('Idempotency-Key reused with a different body');
    res.status(out.status);
    if (out.kind === 'replay') res.setHeader('Idempotent-Replayed', 'true');
    return out.body;
  }

  @Get(':id')
  async get(@Param('id') id: string) {
    const order = UUID.test(id) ? await this.orders.get(id) : undefined;
    if (!order) throw new NotFoundException();
    return order;
  }
}
