/**
 * PolyDB Connection Pool
 * Compatible with node-postgres (pg) Pool API
 */

import { EventEmitter } from 'events';
import { Client, ClientConfig, ClientBase, QueryConfig, QueryResult, QueryResultRow, defaults } from './client';
import { ConnectionError, PoolError } from './errors';

// ============================================================================
// Pool Configuration
// ============================================================================

export interface PoolConfig extends ClientConfig {
  /** Maximum number of clients in the pool */
  max?: number;
  /** Minimum number of clients to keep idle */
  min?: number;
  /** Idle timeout in milliseconds */
  idleTimeoutMillis?: number;
  /** Connection timeout in milliseconds */
  connectionTimeoutMillis?: number;
  /** Allow the pool to exit when idle */
  allowExitOnIdle?: boolean;
  /** Callback when a new client is created */
  onCreateClient?: (client: Client) => void;
  /** Callback when a client is acquired */
  onAcquire?: (client: Client) => void;
  /** Callback when a client is released */
  onRelease?: (client: Client) => void;
  /** Callback when a client is removed */
  onRemove?: (client: Client) => void;
}

// ============================================================================
// Pool Class
// ============================================================================

export class Pool extends EventEmitter {
  public readonly config: PoolConfig;
  public readonly options: PoolConfig;
  
  private clients: Client[] = [];
  private idleClients: Client[] = [];
  private waitingClients: Array<{ resolve: (client: Client) => void; reject: (err: Error) => void; timeout: NodeJS.Timeout }> = [];
  private ended = false;
  private draining = false;
  private createClientPromise: Promise<Client> | null = null;
  private readonly createClientLock = Promise.resolve();
  
  constructor(config: PoolConfig = {}) {
    super();
    this.config = {
      ...defaults,
      ...config,
      max: config.max ?? 20,
      min: config.min ?? 0,
      idleTimeoutMillis: config.idleTimeoutMillis ?? 30000,
      connectionTimeoutMillis: config.connectionTimeoutMillis ?? 30000,
      allowExitOnIdle: config.allowExitOnIdle ?? false,
    };
    this.options = { ...this.config };
    
    // Pre-create minimum clients
    this.initialize();
  }
  
  private async initialize(): Promise<void> {
    for (let i = 0; i < this.config.min!; i++) {
      try {
        await this.createClient();
      } catch (err) {
        this.emit('error', err);
      }
    }
  }
  
  private async createClient(): Promise<Client> {
    if (this.createClientPromise) {
      return this.createClientPromise;
    }
    
    this.createClientPromise = (async () => {
      const client = new Client(this.config);
      
      client.on('error', (err) => {
        this.emit('error', err);
      });
      
      client.on('end', () => {
        this.removeClient(client);
      });
      
      await client.connect();
      
      this.clients.push(client);
      this.idleClients.push(client);
      
      if (this.config.onCreateClient) {
        this.config.onCreateClient(client);
      }
      
      this.emit('acquire', client);
      
      return client;
    })();
    
    try {
      return await this.createClientPromise;
    } finally {
      this.createClientPromise = null;
    }
  }
  
  private removeClient(client: Client): void {
    const idx = this.clients.indexOf(client);
    if (idx !== -1) {
      this.clients.splice(idx, 1);
    }
    
    const idleIdx = this.idleClients.indexOf(client);
    if (idleIdx !== -1) {
      this.idleClients.splice(idleIdx, 1);
    }
    
    if (this.config.onRemove) {
      this.config.onRemove(client);
    }
    
    this.emit('remove', client);
    
    // Try to maintain minimum
    if (!this.ended && !this.draining && this.clients.length < this.config.min!) {
      this.createClient().catch(err => this.emit('error', err));
    }
  }
  
  async connect(): Promise<Client> {
    if (this.ended) {
      throw new PoolError('Pool has been ended');
    }
    
    // Try to get an idle client
    while (this.idleClients.length > 0) {
      const client = this.idleClients.pop()!;
      
      // Check if client is still connected
      if (client.active) {
        if (this.config.onAcquire) {
          this.config.onAcquire(client);
        }
        this.emit('acquire', client);
        return client;
      } else {
        // Client is dead, remove it
        this.removeClient(client);
      }
    }
    
    // Create new client if under max
    if (this.clients.length < this.config.max!) {
      const client = await this.createClient();
      if (this.config.onAcquire) {
        this.config.onAcquire(client);
      }
      return client;
    }
    
    // Wait for a client to be released
    return new Promise((resolve, reject) => {
      const timeout = setTimeout(() => {
        const idx = this.waitingClients.findIndex(w => w.resolve === resolve);
        if (idx !== -1) {
          this.waitingClients.splice(idx, 1);
        }
        reject(new PoolError(
          'Timeout waiting for client',
          this.clients.length,
          this.idleClients.length,
          this.waitingClients.length
        ));
      }, this.config.connectionTimeoutMillis);
      
      this.waitingClients.push({ resolve, reject, timeout });
    });
  }
  
  release(client: Client): void {
    if (this.ended || this.draining) {
      client.end().catch(() => {});
      return;
    }
    
    // Check if client belongs to this pool
    if (!this.clients.includes(client)) {
      client.end().catch(() => {});
      return;
    }
    
    // Check if client is still healthy
    if (!client.active) {
      this.removeClient(client);
      this.allocateWaitingClient();
      return;
    }
    
    this.idleClients.push(client);
    
    if (this.config.onRelease) {
      this.config.onRelease(client);
    }
    
    this.emit('release', client);
    this.allocateWaitingClient();
  }
  
  private allocateWaitingClient(): void {
    while (this.waitingClients.length > 0 && this.idleClients.length > 0) {
      const waiter = this.waitingClients.shift()!;
      clearTimeout(waiter.timeout);
      const client = this.idleClients.pop()!;
      
      if (client.active) {
        if (this.config.onAcquire) {
          this.config.onAcquire(client);
        }
        this.emit('acquire', client);
        waiter.resolve(client);
      } else {
        this.removeClient(client);
      }
    }
  }
  
  async query<R extends QueryResultRow = QueryResultRow>(config: QueryConfig | string, values?: any[]): Promise<QueryResult<R>> {
    const client = await this.connect();
    try {
      return await client.query<R>(config, values);
    } finally {
      this.release(client);
    }
  }
  
  async end(): Promise<void> {
    if (this.ended) return;
    this.ended = true;
    this.draining = true;
    
    // Wait for all clients to be released
    while (this.clients.length > this.idleClients.length) {
      await new Promise(resolve => setTimeout(resolve, 10));
    }
    
    // End all clients
    await Promise.all(this.clients.map(client => client.end().catch(() => {})));
    
    this.clients = [];
    this.idleClients = [];
    
    this.emit('end');
  }
  
  // Pool status getters
  get totalCount(): number {
    return this.clients.length;
  }
  
  get idleCount(): number {
    return this.idleClients.length;
  }
  
  get waitingCount(): number {
    return this.waitingClients.length;
  }
  
  // Event emitters
  on(event: 'error', listener: (err: Error) => void): this {
    return super.on(event, listener);
  }
  
  on(event: 'acquire', listener: (client: Client) => void): this {
    return super.on(event, listener);
  }
  
  on(event: 'release', listener: (client: Client) => void): this {
    return super.on(event, listener);
  }
  
  on(event: 'remove', listener: (client: Client) => void): this {
    return super.on(event, listener);
  }
  
  on(event: 'end', listener: () => void): this {
    return super.on(event, listener);
  }
}

// ============================================================================
// Exports
// ============================================================================

export { PoolConfig };