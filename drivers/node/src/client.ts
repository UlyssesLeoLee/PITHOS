/**
 * PolyDB Client - Main client implementation
 * Compatible with node-postgres (pg) Client API
 */

import { EventEmitter } from 'events';
import { TLSSocket, createSecureContext } from 'tls';
import { Socket, ConnectOpts } from 'net';
import { parseConnectionString } from './utils/parseConnectionString';
import {
  ClientConfig,
  QueryConfig,
  QueryResult,
  QueryResultRow,
  Connection,
  ConnectionParameters,
  NoticeMessage,
  Notification,
  Submittable,
  CopyInOptions,
  CopyOutOptions,
  ReadyForQueryMessage,
  CommandCompleteMessage,
  RowDescriptionMessage,
  DataRowMessage,
  ErrorMessage,
  ParameterStatusMessage,
  BackendKeyDataMessage,
  AuthenticationMessage,
  BindCompleteMessage,
  ParseCompleteMessage,
  CloseCompleteMessage,
  NoDataMessage,
  PortalSuspendedMessage,
  CopyInResponseMessage,
  CopyOutResponseMessage,
  CopyDataMessage,
  CopyDoneMessage,
  CopyFailMessage,
  SSLRequestMessage,
  StartupMessage,
  PasswordMessage,
  TerminateMessage,
  SyncMessage,
  FlushMessage,
  DescribeMessage,
  ExecuteMessage,
  ParameterDescriptionMessage,
  TypeParser,
  TypeOverrides,
  types,
} from './types';
import {
  DatabaseError,
  ConnectionError,
  QueryError,
  TransactionError,
  CopyError,
  ErrorCodes,
} from './errors';

// ============================================================================
// Message Codes
// ============================================================================

const MESSAGE_CODES = {
  // Frontend (Client -> Server)
  STARTUP: 0x00, // No code, special
  QUERY: 'Q'.charCodeAt(0),
  PARSE: 'P'.charCodeAt(0),
  BIND: 'B'.charCodeAt(0),
  EXECUTE: 'E'.charCodeAt(0),
  SYNC: 'S'.charCodeAt(0),
  FLUSH: 'H'.charCodeAt(0),
  TERMINATE: 'X'.charCodeAt(0),
  CLOSE: 'C'.charCodeAt(0),
  DESCRIBE: 'D'.charCodeAt(0),
  COPY_DATA: 'd'.charCodeAt(0),
  COPY_DONE: 'c'.charCodeAt(0),
  COPY_FAIL: 'f'.charCodeAt(0),
  PASSWORD: 'p'.charCodeAt(0),
  SSL_REQUEST: 0x00, // Special: 8, 4, 16, 2
  GSSENC_REQUEST: 0x00, // Special
  SASL_INITIAL: 'p'.charCodeAt(0), // Same as password
  SASL_RESPONSE: 'p'.charCodeAt(0),
  FUNCTION_CALL: 'F'.charCodeAt(0),
  
  // Backend (Server -> Client)
  AUTHENTICATION: 'R'.charCodeAt(0),
  BACKEND_KEY_DATA: 'K'.charCodeAt(0),
  PARAMETER_STATUS: 'S'.charCodeAt(0),
  READY_FOR_QUERY: 'Z'.charCodeAt(0),
  ERROR_RESPONSE: 'E'.charCodeAt(0),
  NOTICE_RESPONSE: 'N'.charCodeAt(0),
  COMMAND_COMPLETE: 'C'.charCodeAt(0),
  ROW_DESCRIPTION: 'T'.charCodeAt(0),
  DATA_ROW: 'D'.charCodeAt(0),
  COPY_IN_RESPONSE: 'G'.charCodeAt(0),
  COPY_OUT_RESPONSE: 'H'.charCodeAt(0),
  COPY_BOTH_RESPONSE: 'W'.charCodeAt(0),
  COPY_DATA: 'd'.charCodeAt(0),
  COPY_DONE: 'c'.charCodeAt(0),
  COPY_FAIL: 'f'.charCodeAt(0),
  NO_DATA: 'n'.charCodeAt(0),
  PARAMETER_DESCRIPTION: 't'.charCodeAt(0),
  PARSE_COMPLETE: '1'.charCodeAt(0),
  BIND_COMPLETE: '2'.charCodeAt(0),
  PORTAL_SUSPENDED: 's'.charCodeAt(0),
  CLOSE_COMPLETE: '3'.charCodeAt(0),
  NOTIFICATION: 'A'.charCodeAt(0),
  FUNCTION_CALL_RESPONSE: 'V'.charCodeAt(0),
} as const;

// Authentication types
const AUTH_TYPES = {
  OK: 0,
  KERBEROS_V5: 2,
  CLEARTEXT_PASSWORD: 3,
  MD5_PASSWORD: 5,
  SCM_CREDENTIAL: 6,
  GSS: 7,
  GSS_CONTINUE: 8,
  SSPI: 9,
  SASL: 10,
  SASL_CONTINUE: 11,
  SASL_FINAL: 12,
} as const;

// ReadyForQuery transaction status
const TRANSACTION_STATUS = {
  IDLE: 'I'.charCodeAt(0),
  IN_TRANSACTION: 'T'.charCodeAt(0),
  FAILED: 'E'.charCodeAt(0),
} as const;

// ============================================================================
// Buffer Helpers
// ============================================================================

class BufferWriter {
  private buffers: Buffer[] = [];
  private offset = 0;
  
  writeInt8(value: number): this {
    const buf = Buffer.alloc(1);
    buf.writeInt8(value, 0);
    this.buffers.push(buf);
    return this;
  }
  
  writeInt16(value: number): this {
    const buf = Buffer.alloc(2);
    buf.writeInt16BE(value, 0);
    this.buffers.push(buf);
    return this;
  }
  
  writeInt32(value: number): this {
    const buf = Buffer.alloc(4);
    buf.writeInt32BE(value, 0);
    this.buffers.push(buf);
    return this;
  }
  
  writeCString(value: string): this {
    const buf = Buffer.from(value + '\0', 'utf8');
    this.buffers.push(buf);
    return this;
  }
  
  writeString(value: string): this {
    const buf = Buffer.from(value, 'utf8');
    this.buffers.push(buf);
    return this;
  }
  
  writeBytes(value: Buffer): this {
    this.buffers.push(value);
    return this;
  }
  
  writeLengthPrefixedString(value: string): this {
    const strBuf = Buffer.from(value, 'utf8');
    this.writeInt32(strBuf.length + 4);
    this.buffers.push(strBuf);
    return this;
  }
  
  toBuffer(): Buffer {
    return Buffer.concat(this.buffers);
  }
}

class BufferReader {
  constructor(private buffer: Buffer, private offset = 0) {}
  
  readInt8(): number {
    const value = this.buffer.readInt8(this.offset);
    this.offset += 1;
    return value;
  }
  
  readInt16(): number {
    const value = this.buffer.readInt16BE(this.offset);
    this.offset += 2;
    return value;
  }
  
  readInt32(): number {
    const value = this.buffer.readInt32BE(this.offset);
    this.offset += 4;
    return value;
  }
  
  readCString(): string {
    const start = this.offset;
    while (this.offset < this.buffer.length && this.buffer[this.offset] !== 0) {
      this.offset++;
    }
    const value = this.buffer.slice(start, this.offset).toString('utf8');
    this.offset++; // Skip null terminator
    return value;
  }
  
  readString(length: number): string {
    const value = this.buffer.slice(this.offset, this.offset + length).toString('utf8');
    this.offset += length;
    return value;
  }
  
  readBytes(length: number): Buffer {
    const value = this.buffer.slice(this.offset, this.offset + length);
    this.offset += length;
    return value;
  }
  
  readLengthPrefixedString(): string {
    const length = this.readInt32();
    if (length < 4) return '';
    return this.readString(length - 4);
  }
  
  remaining(): number {
    return this.buffer.length - this.offset;
  }
  
  peekInt8(): number {
    return this.buffer[this.offset];
  }
}

// ============================================================================
// Query Class
// ============================================================================

export class Query extends EventEmitter implements Submittable {
  public readonly text: string;
  public readonly values: any[];
  public readonly name?: string;
  public readonly portal?: string;
  public readonly rowMode?: 'array' | 'object';
  public readonly binary?: boolean;
  
  private submitted = false;
  private cancelled = false;
  
  constructor(config: QueryConfig | string, values?: any[]) {
    super();
    if (typeof config === 'string') {
      this.text = config;
      this.values = values || [];
    } else {
      this.text = config.text;
      this.values = config.values || [];
      this.name = config.name;
      this.portal = config.portal;
      this.rowMode = config.rowMode;
      this.binary = config.binary;
    }
  }
  
  async submit(connection: Connection): Promise<void> {
    if (this.submitted) {
      throw new Error('Query already submitted');
    }
    this.submitted = true;
    
    try {
      const result = await connection.query(this.text, this.values);
      this.emit('row', result.rows);
      this.emit('end', result);
    } catch (err) {
      this.emit('error', err);
      throw err;
    }
  }
  
  async cancel(): Promise<void> {
    this.cancelled = true;
    // Would send cancel request to server
  }
  
  on(event: 'error', listener: (err: Error) => void): this {
    return super.on(event, listener);
  }
  
  on(event: 'row', listener: (row: any, result: any) => void): this {
    return super.on(event, listener);
  }
  
  on(event: 'end', listener: (result: any) => void): this {
    return super.on(event, listener);
  }
}

// ============================================================================
// PreparedStatement Class
// ============================================================================

export class PreparedStatement {
  public readonly name: string;
  public readonly text: string;
  public readonly paramTypes: number[];
  
  constructor(name: string, text: string, paramTypes: number[] = []) {
    this.name = name;
    this.text = text;
    this.paramTypes = paramTypes;
  }
}

// ============================================================================
// Type Overrides
// ============================================================================

export class TypeOverridesImpl implements TypeOverrides {
  private parsers: Map<number, Map<'text' | 'binary', TypeParser>> = new Map();
  
  getTypeParser(oid: number, format: 'text' | 'binary'): TypeParser | undefined {
    const formatMap = this.parsers.get(oid);
    return formatMap?.get(format);
  }
  
  setTypeParser(oid: number, format: 'text' | 'binary', parser: TypeParser): void {
    let formatMap = this.parsers.get(oid);
    if (!formatMap) {
      formatMap = new Map();
      this.parsers.set(oid, formatMap);
    }
    formatMap.set(format, parser);
  }
  
  getTypes(): Map<number, Map<'text' | 'binary', TypeParser>> {
    return this.parsers;
  }
}

// Default type overrides
export const typeOverrides = new TypeOverridesImpl();

// Register default parsers
typeOverrides.setTypeParser(types.INT2, 'text', (v) => parseInt(v, 10));
typeOverrides.setTypeParser(types.INT4, 'text', (v) => parseInt(v, 10));
typeOverrides.setTypeParser(types.INT8, 'text', (v) => parseInt(v, 10));
typeOverrides.setTypeParser(types.FLOAT4, 'text', (v) => parseFloat(v));
typeOverrides.setTypeParser(types.FLOAT8, 'text', (v) => parseFloat(v));
typeOverrides.setTypeParser(types.NUMERIC, 'text', (v) => parseFloat(v));
typeOverrides.setTypeParser(types.BOOL, 'text', (v) => v === 't');
typeOverrides.setTypeParser(types.JSON, 'text', (v) => JSON.parse(v));
typeOverrides.setTypeParser(types.JSONB, 'text', (v) => JSON.parse(v));

// ============================================================================
// Connection Class
// ============================================================================

interface ParsedMessage {
  type: string;
  data: any;
}

export class ClientBase extends EventEmitter implements Connection {
  public readonly config: ClientConfig;
  public socket: Socket | TLSSocket | null = null;
  public readonly connectionParameters: ConnectionParameters = {
    user: '',
    database: '',
    host: '',
    port: 5432,
  };
  public active = false;
  public readonly typeOverrides: TypeOverrides = typeOverrides;
  
  private buffer = Buffer.alloc(0);
  private readonly messageBuffer: ParsedMessage[] = [];
  private transactionStatus: 'idle' | 'transaction' | 'failed' = 'idle';
  private processId = 0;
  private secretKey = 0;
  private authenticated = false;
  private sslRequested = false;
  private startupMessageSent = false;
  private readonly queryQueue: Array<{ query: Query; resolve: Function; reject: Function }> = [];
  private currentQuery: Query | null = null;
  private preparedStatements: Map<string, PreparedStatement> = new Map();
  private readonly copyMode = false;
  
  constructor(config: ClientConfig = {}) {
    super();
    this.config = {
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
      copyApiEnabled: true,
      extensionsEnabled: true,
      protocolVersion: 3,
      ...config,
    };
  }
  
  get host(): string { return this.config.host || 'localhost'; }
  get port(): number { return this.config.port || 5432; }
  get database(): string { return this.config.database || 'postgres'; }
  get user(): string { return this.config.user || 'postgres'; }
  get password(): string { return this.config.password || ''; }
  
  async connect(): Promise<void> {
    if (this.active) {
      throw new Error('Client already connected');
    }
    
    return new Promise((resolve, reject) => {
      const connectOpts: ConnectOpts = {
        host: this.host,
        port: this.port,
      };
      
      // Create socket
      const socket = this.config.ssl ? new TLSSocket() : new Socket();
      this.socket = socket;
      
      // Configure keep-alive
      if (this.config.keepAlive) {
        socket.setKeepAlive(true, this.config.keepAliveInitialDelayMillis || 10000);
      }
      
      // Handle connection
      socket.once('connect', () => {
        this.handleConnect().then(resolve).catch(reject);
      });
      
      socket.once('error', (err) => {
        this.active = false;
        const connErr = new ConnectionError(
          `Failed to connect to ${this.host}:${this.port}: ${err.message}`,
          err.code
        );
        this.emit('error', connErr);
        reject(connErr);
      });
      
      socket.on('close', (hadError) => {
        this.active = false;
        this.emit('end');
        if (hadError) {
          this.emit('error', new ConnectionError('Connection closed unexpectedly'));
        }
      });
      
      socket.on('data', (data) => this.handleData(data));
      
      socket.on('drain', () => this.emit('drain'));
      
      // Connect
      socket.connect(connectOpts);
      
      // Timeout
      if (this.config.connectionTimeoutMillis) {
        socket.setTimeout(this.config.connectionTimeoutMillis, () => {
          socket.destroy();
          reject(new ConnectionError('Connection timeout', 'ETIMEDOUT'));
        });
      }
    });
  }
  
  private async handleConnect(): Promise<void> {
    if (this.config.ssl) {
      await this.requestSSL();
    }
    
    await this.sendStartupMessage();
    this.startupMessageSent = true;
  }
  
  private async requestSSL(): Promise<void> {
    const sslRequest = Buffer.from([0, 0, 0, 8, 4, 16, 2, 0]); // SSL request code
    this.socket!.write(sslRequest);
    
    return new Promise((resolve, reject) => {
      const onData = (data: Buffer) => {
        this.socket!.off('data', onData);
        if (data[0] === 'S'.charCodeAt(0)) {
          // SSL supported, upgrade socket
          this.sslRequested = true;
          resolve();
        } else if (data[0] === 'N'.charCodeAt(0)) {
          // SSL not supported
          reject(new ConnectionError('SSL not supported by server'));
        } else {
          reject(new ConnectionError('Unexpected response to SSL request'));
        }
      };
      this.socket!.once('data', onData);
    });
  }
  
  private async sendStartupMessage(): Promise<void> {
    const writer = new BufferWriter();
    
    // Protocol version (3.0)
    writer.writeInt32(196608); // 3.0 in high bits
    
    // Parameters
    writer.writeCString('user');
    writer.writeCString(this.user);
    writer.writeCString('database');
    writer.writeCString(this.database);
    writer.writeCString('application_name');
    writer.writeCString(this.config.application_name || `polydb-node/${require('../package.json').version}`);
    
    if (this.config.search_path) {
      writer.writeCString('search_path');
      writer.writeCString(this.config.search_path);
    }
    
    if (this.config.statement_timeout) {
      writer.writeCString('statement_timeout');
      writer.writeCString(String(this.config.statement_timeout));
    }
    
    // Terminator
    writer.writeCString('');
    
    const message = writer.toBuffer();
    const length = Buffer.alloc(4);
    length.writeInt32BE(message.length + 4, 0);
    
    this.socket!.write(Buffer.concat([length, message]));
  }
  
  private handleData(data: Buffer): void {
    this.buffer = Buffer.concat([this.buffer, data]);
    this.parseMessages();
  }
  
  private parseMessages(): void {
    while (this.buffer.length >= 5) {
      const code = this.buffer[0];
      const length = this.buffer.readInt32BE(1);
      
      if (this.buffer.length < 1 + length) {
        break; // Wait for more data
      }
      
      const messageBuffer = this.buffer.slice(5, 5 + length - 4);
      this.buffer = this.buffer.slice(5 + length - 4);
      
      const message = this.parseMessage(code, messageBuffer);
      if (message) {
        this.messageBuffer.push(message);
        this.processMessage(message);
      }
    }
  }
  
  private parseMessage(code: number, buffer: Buffer): ParsedMessage | null {
    const reader = new BufferReader(buffer);
    
    switch (code) {
      case MESSAGE_CODES.AUTHENTICATION: {
        const type = reader.readInt32();
        const data = reader.remaining() > 0 ? reader.readBytes(reader.remaining()) : undefined;
        return { type: 'authentication', data: { type, data } as AuthenticationMessage };
      }
      
      case MESSAGE_CODES.BACKEND_KEY_DATA: {
        const processId = reader.readInt32();
        const secretKey = reader.readInt32();
        return { type: 'backendKeyData', data: { processId, secretKey } as BackendKeyDataMessage };
      }
      
      case MESSAGE_CODES.PARAMETER_STATUS: {
        const parameterName = reader.readCString();
        const parameterValue = reader.readCString();
        return { type: 'parameterStatus', data: { parameterName, parameterValue } as ParameterStatusMessage };
      }
      
      case MESSAGE_CODES.READY_FOR_QUERY: {
        const status = reader.readInt8();
        const transactionStatus = 
          status === TRANSACTION_STATUS.IDLE ? 'idle' :
          status === TRANSACTION_STATUS.IN_TRANSACTION ? 'transaction' : 'failed';
        this.transactionStatus = transactionStatus;
        return { type: 'readyForQuery', data: { transactionStatus } as ReadyForQueryMessage };
      }
      
      case MESSAGE_CODES.ERROR_RESPONSE: {
        const fields: Record<string, string> = {};
        while (reader.remaining() > 0) {
          const fieldType = reader.readInt8();
          if (fieldType === 0) break;
          const value = reader.readCString();
          fields[String.fromCharCode(fieldType)] = value;
        }
        return { 
          type: 'error', 
          data: {
            severity: fields.S || 'ERROR',
            code: fields.C || 'XX000',
            message: fields.M || 'Unknown error',
            detail: fields.D,
            hint: fields.H,
            position: fields.P,
            internalPosition: fields.p,
            internalQuery: fields.q,
            where: fields.W,
            schema: fields.s,
            table: fields.t,
            column: fields.c,
            dataType: fields.d,
            constraint: fields.n,
            file: fields.F,
            line: fields.L ? parseInt(fields.L, 10) : undefined,
            routine: fields.R,
          } as ErrorMessage 
        };
      }
      
      case MESSAGE_CODES.NOTICE_RESPONSE: {
        const fields: Record<string, string> = {};
        while (reader.remaining() > 0) {
          const fieldType = reader.readInt8();
          if (fieldType === 0) break;
          const value = reader.readCString();
          fields[String.fromCharCode(fieldType)] = value;
        }
        return { 
          type: 'notice', 
          data: {
            severity: fields.S || 'NOTICE',
            code: fields.C || '00000',
            message: fields.M || '',
            detail: fields.D,
            hint: fields.H,
            position: fields.P,
            internalPosition: fields.p,
            internalQuery: fields.q,
            where: fields.W,
            schema: fields.s,
            table: fields.t,
            column: fields.c,
            dataType: fields.d,
            constraint: fields.n,
            file: fields.F,
            line: fields.L ? parseInt(fields.L, 10) : undefined,
            routine: fields.R,
          } as NoticeMessage 
        };
      }
      
      case MESSAGE_CODES.COMMAND_COMPLETE: {
        const command = reader.readCString();
        const match = command.match(/(\w+)\s+(\d+)(?:\s+(\d+))?/);
        const rowCount = match ? parseInt(match[2], 10) : 0;
        const oid = match && match[3] ? parseInt(match[3], 10) : 0;
        return { 
          type: 'commandComplete', 
          data: { command, rowCount, oid } as CommandCompleteMessage 
        };
      }
      
      case MESSAGE_CODES.ROW_DESCRIPTION: {
        const fieldCount = reader.readInt16();
        const fields = [];
        for (let i = 0; i < fieldCount; i++) {
          const name = reader.readCString();
          const tableID = reader.readInt32();
          const columnID = reader.readInt16();
          const dataTypeID = reader.readInt32();
          const dataTypeSize = reader.readInt16();
          const dataTypeModifier = reader.readInt32();
          const format = reader.readInt16();
          fields.push({
            name,
            tableID,
            columnID,
            dataTypeID,
            dataTypeSize,
            dataTypeModifier,
            format: format === 0 ? 'text' : 'binary',
          });
        }
        return { type: 'rowDescription', data: { fields } as RowDescriptionMessage };
      }
      
      case MESSAGE_CODES.DATA_ROW: {
        const fieldCount = reader.readInt16();
        const fields = [];
        for (let i = 0; i < fieldCount; i++) {
          const length = reader.readInt32();
          if (length === -1) {
            fields.push(null);
          } else {
            fields.push(reader.readBytes(length));
          }
        }
        return { type: 'dataRow', data: { fields } as DataRowMessage };
      }
      
      case MESSAGE_CODES.NOTIFICATION: {
        const processId = reader.readInt32();
        const channel = reader.readCString();
        const payload = reader.readCString();
        return { 
          type: 'notification', 
          data: { processId, channel, payload } as Notification 
        };
      }
      
      case MESSAGE_CODES.PARSE_COMPLETE:
        return { type: 'parseComplete', data: {} as ParseCompleteMessage };
      
      case MESSAGE_CODES.BIND_COMPLETE:
        return { type: 'bindComplete', data: {} as BindCompleteMessage };
      
      case MESSAGE_CODES.CLOSE_COMPLETE:
        return { type: 'closeComplete', data: {} as CloseCompleteMessage };
      
      case MESSAGE_CODES.PORTAL_SUSPENDED:
        return { type: 'portalSuspended', data: {} as PortalSuspendedMessage };
      
      case MESSAGE_CODES.NO_DATA:
        return { type: 'noData', data: {} as NoDataMessage };
      
      case MESSAGE_CODES.PARAMETER_DESCRIPTION: {
        const paramCount = reader.readInt16();
        const parameterTypes = [];
        for (let i = 0; i < paramCount; i++) {
          parameterTypes.push(reader.readInt32());
        }
        return { type: 'parameterDescription', data: { parameterTypes } as ParameterDescriptionMessage };
      }
      
      case MESSAGE_CODES.COPY_IN_RESPONSE: {
        const format = reader.readInt8();
        const columnCount = reader.readInt16();
        const columnFormats = [];
        for (let i = 0; i < columnCount; i++) {
          columnFormats.push(reader.readInt16());
        }
        return { 
          type: 'copyInResponse', 
          data: { format, columnFormats } as CopyInResponseMessage 
        };
      }
      
      case MESSAGE_CODES.COPY_OUT_RESPONSE: {
        const format = reader.readInt8();
        const columnCount = reader.readInt16();
        const columnFormats = [];
        for (let i = 0; i < columnCount; i++) {
          columnFormats.push(reader.readInt16());
        }
        return { 
          type: 'copyOutResponse', 
          data: { format, columnFormats } as CopyOutResponseMessage 
        };
      }
      
      case MESSAGE_CODES.COPY_DATA: {
        const data = reader.readBytes(reader.remaining());
        return { type: 'copyData', data: { data } as CopyDataMessage };
      }
      
      case MESSAGE_CODES.COPY_DONE:
        return { type: 'copyDone', data: {} as CopyDoneMessage };
      
      case MESSAGE_CODES.COPY_FAIL: {
        const message = reader.readCString();
        return { type: 'copyFail', data: { message } as CopyFailMessage };
      }
      
      default:
        // Unknown message type, skip
        return null;
    }
  }
  
  private processMessage(message: ParsedMessage): void {
    switch (message.type) {
      case 'authentication':
        this.handleAuthentication(message.data);
        break;
      case 'backendKeyData':
        this.processId = message.data.processId;
        this.secretKey = message.data.secretKey;
        break;
      case 'parameterStatus':
        this.handleParameterStatus(message.data);
        break;
      case 'readyForQuery':
        this.handleReadyForQuery();
        break;
      case 'error':
        this.handleError(message.data);
        break;
      case 'notice':
        this.emit('notice', message.data);
        break;
      case 'commandComplete':
        this.handleCommandComplete(message.data);
        break;
      case 'rowDescription':
        this.handleRowDescription(message.data);
        break;
      case 'dataRow':
        this.handleDataRow(message.data);
        break;
      case 'notification':
        this.emit('notification', message.data);
        break;
      case 'copyInResponse':
      case 'copyOutResponse':
      case 'copyData':
      case 'copyDone':
      case 'copyFail':
        this.handleCopyMessage(message);
        break;
      case 'parseComplete':
      case 'bindComplete':
      case 'closeComplete':
      case 'portalSuspended':
      case 'noData':
      case 'parameterDescription':
        // Handle extended query protocol messages
        this.handleExtendedQueryMessage(message);
        break;
    }
  }
  
  private handleAuthentication(auth: AuthenticationMessage): void {
    switch (auth.type) {
      case AUTH_TYPES.OK:
        this.authenticated = true;
        break;
      case AUTH_TYPES.CLEARTEXT_PASSWORD:
        this.sendPassword();
        break;
      case AUTH_TYPES.MD5_PASSWORD:
        // Would implement MD5 auth
        this.sendPassword();
        break;
      case AUTH_TYPES.SASL:
      case AUTH_TYPES.SASL_CONTINUE:
      case AUTH_TYPES.SASL_FINAL:
        // Would implement SASL auth
        break;
      default:
        this.emit('error', new ConnectionError(`Unsupported authentication type: ${auth.type}`));
    }
  }
  
  private sendPassword(): void {
    const writer = new BufferWriter();
    writer.writeInt8(MESSAGE_CODES.PASSWORD);
    writer.writeCString(this.password);
    const message = writer.toBuffer();
    const length = Buffer.alloc(4);
    length.writeInt32BE(message.length + 4, 0);
    this.socket!.write(Buffer.concat([length, message]));
  }
  
  private handleParameterStatus(param: ParameterStatusMessage): void {
    if (param.parameterName === 'server_version') {
      // Could parse version
    }
  }
  
  private handleReadyForQuery(): void {
    this.active = true;
    this.processQueryQueue();
  }
  
  private handleError(error: ErrorMessage): void {
    const dbError = new DatabaseError(
      error.message,
      error.code,
      error.severity,
      error.detail
    );
    Object.assign(dbError, error);
    
    if (this.currentQuery) {
      this.currentQuery.emit('error', dbError);
      this.currentQuery = null;
    }
    
    this.emit('error', dbError);
  }
  
  private handleCommandComplete(cmd: CommandCompleteMessage): void {
    // Handle command completion
  }
  
  private handleRowDescription(desc: RowDescriptionMessage): void {
    // Handle row description
  }
  
  private handleDataRow(row: DataRowMessage): void {
    // Handle data row
  }
  
  private handleCopyMessage(message: ParsedMessage): void {
    // Handle COPY protocol messages
  }
  
  private handleExtendedQueryMessage(message: ParsedMessage): void {
    // Handle extended query protocol messages
  }
  
  private processQueryQueue(): void {
    while (this.queryQueue.length > 0 && this.active) {
      const { query, resolve, reject } = this.queryQueue.shift()!;
      this.currentQuery = query;
      this.executeQuery(query).then(resolve).catch(reject);
    }
  }
  
  private async executeQuery(query: Query): Promise<QueryResult> {
    // Simple query protocol
    const writer = new BufferWriter();
    writer.writeInt8(MESSAGE_CODES.QUERY);
    writer.writeCString(query.text);
    const message = writer.toBuffer();
    const length = Buffer.alloc(4);
    length.writeInt32BE(message.length + 4, 0);
    
    this.socket!.write(Buffer.concat([length, message]));
    
    // Wait for readyForQuery
    return new Promise((resolve, reject) => {
      const onReady = () => {
        this.off('readyForQuery', onReady);
        // Would collect rows and return result
        resolve({
          command: 'SELECT',
          rowCount: 0,
          oid: 0,
          rows: [],
          fields: [],
          _parsers: [],
          parseRow: (row: any[]) => row as any,
          getField: () => undefined,
        });
      };
      this.once('readyForQuery', onReady);
    });
  }
  
  async query<R extends QueryResultRow = QueryResultRow>(config: QueryConfig | string, values?: any[]): Promise<QueryResult<R>> {
    const query = typeof config === 'string' ? new Query(config, values) : new Query(config);
    
    return new Promise((resolve, reject) => {
      this.queryQueue.push({ query, resolve, reject });
      if (this.active) {
        this.processQueryQueue();
      }
    });
  }
  
  async end(): Promise<void> {
    if (!this.active) return;
    
    // Send terminate message
    const writer = new BufferWriter();
    writer.writeInt8(MESSAGE_CODES.TERMINATE);
    const message = writer.toBuffer();
    const length = Buffer.alloc(4);
    length.writeInt32BE(message.length + 4, 0);
    this.socket!.write(Buffer.concat([length, message]));
    
    this.socket!.end();
    this.active = false;
  }
  
  release(): void {
    this.end();
  }
  
  on(event: 'error', listener: (err: Error) => void): this {
    return super.on(event, listener);
  }
  
  on(event: 'end', listener: () => void): this {
    return super.on(event, listener);
  }
  
  on(event: 'notice', listener: (msg: NoticeMessage) => void): this {
    return super.on(event, listener);
  }
  
  on(event: 'notification', listener: (msg: Notification) => void): this {
    return super.on(event, listener);
  }
  
  on(event: 'drain', listener: () => void): this {
    return super.on(event, listener);
  }
  
  on(event: 'readyForQuery', listener: () => void): this {
    return super.on(event, listener);
  }
}

// ============================================================================
// Client Class
// ============================================================================

export class Client extends ClientBase {
  async connect(): Promise<void> {
    await super.connect();
  }
  
  async query<R extends QueryResultRow = QueryResultRow>(config: QueryConfig | string, values?: any[]): Promise<QueryResult<R>> {
    return super.query(config, values);
  }
  
  // COPY FROM support
  async copyFrom(options: CopyInOptions): Promise<number> {
    if (!this.config.copyApiEnabled) {
      throw new Error('COPY API is disabled');
    }
    
    // Implementation would use COPY protocol
    // For now, throw not implemented
    throw new Error('COPY FROM not yet implemented');
  }
  
  // COPY TO support
  async copyTo(options: CopyOutOptions): Promise<number> {
    if (!this.config.copyApiEnabled) {
      throw new Error('COPY API is disabled');
    }
    
    // Implementation would use COPY protocol
    // For now, throw not implemented
    throw new Error('COPY TO not yet implemented');
  }
}

// ============================================================================
// Defaults
// ============================================================================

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
  copyApiEnabled: true,
  extensionsEnabled: true,
  protocolVersion: 3,
};

// ============================================================================
// Exports
// ============================================================================

export { typeOverrides };
export { types };
export { DatabaseError, ConnectionError, QueryError, TransactionError, CopyError, ErrorCodes } from './errors';
export { parseConnectionString } from './utils/parseConnectionString';