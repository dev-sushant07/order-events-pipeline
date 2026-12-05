import { Provider } from '@nestjs/common';
import Redis from 'ioredis';
import { Pool } from 'pg';
import { config } from './config';

export const PG = Symbol('PG');
export const REDIS = Symbol('REDIS');

export const providers: Provider[] = [
  { provide: PG, useFactory: () => new Pool({ connectionString: config.databaseUrl, max: 20 }) },
  { provide: REDIS, useFactory: () => new Redis(config.redisUrl) },
];
