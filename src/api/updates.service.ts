import { Inject, Injectable, MessageEvent, OnModuleDestroy, OnModuleInit } from '@nestjs/common';
import Redis from 'ioredis';
import { filter, map, Observable, Subject } from 'rxjs';
import { UPDATES_CHANNEL } from '../shared/config';
import { REDIS } from '../shared/providers';

/** Fans Redis pub/sub order updates out to SSE clients connected to this replica. */
@Injectable()
export class UpdatesService implements OnModuleInit, OnModuleDestroy {
  private readonly updates = new Subject<{ orderId: string; status: string }>();
  private sub!: Redis;

  constructor(@Inject(REDIS) private readonly redis: Redis) {}

  async onModuleInit() {
    this.sub = this.redis.duplicate(); // a subscribed connection can't run other commands
    await this.sub.subscribe(UPDATES_CHANNEL);
    this.sub.on('message', (_channel, msg) => this.updates.next(JSON.parse(msg)));
  }

  onModuleDestroy() {
    this.sub.disconnect();
  }

  stream(orderId?: string): Observable<MessageEvent> {
    return this.updates.pipe(
      filter((u) => !orderId || u.orderId === orderId),
      map((u) => ({ data: u })),
    );
  }
}
