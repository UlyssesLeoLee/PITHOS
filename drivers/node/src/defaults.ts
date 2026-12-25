/**
 * Default configuration values
 */

import { ClientConfig } from './client';

export const defaults: ClientConfig = {
  host: 'localhost',
  port: 5432,
  database: 'postgres',
  user: 'postgres',
  password: '',
  connectionTimeoutMillis: 30000,
  idleTimeoutMillis: 30000,
  max: 20,
  min: 0,
  allowExitOnIdle: false,
  ssl: false,
  keepAlive: true,
  keepAliveInitialDelayMillis: 10000,
  copyApiEnabled: true,
  extensionsEnabled: true,
  protocolVersion: 3,
};

export const defaultPoolConfig = {
  ...defaults,
  max: 20,
  min: 0,
  idleTimeoutMillis: 30000,
  connectionTimeoutMillis: 30000,
  allowExitOnIdle: false,
};