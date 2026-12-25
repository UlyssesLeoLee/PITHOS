/**
 * Type definitions for PolyDB Node.js driver
 * Compatible with @types/pg
 */

import { EventEmitter } from 'events';
import { TLSSocket } from 'tls';
import { Socket } from 'net';

// ============================================================================
// Configuration Types
// ============================================================================

export interface ClientConfig {
  /** Database host */
  host?: string;
  /** Database port */
  port?: number;
  /** Database name */
  database?: string;
  /** Database user */
  user?: string;
  /** Database password */
  password?: string;
  /** Connection timeout in milliseconds */
  connectionTimeoutMillis?: number;
  /** Idle timeout in milliseconds */
  idleTimeoutMillis?: number;
  /** Maximum number of clients in pool */
  max?: number;
  /** Minimum number of clients in pool */
  min?: number;
  /** Allow exit when idle */
  allowExitOnIdle?: boolean;
  /** SSL/TLS configuration */
  ssl?: boolean | TLSSocketOptions;
  /** Application name */
  application_name?: string;
  /** Schema search path */
  search_path?: string;
  /** Statement timeout in milliseconds */
  statement_timeout?: number;
  /** Query timeout in milliseconds */
  query_timeout?: number;
  /** Keep alive */
  keepAlive?: boolean;
  /** Keep alive initial delay */
  keepAliveInitialDelayMillis?: number;
  /** PolyDB-specific: enable COPY API */
  copyApiEnabled?: boolean;
  /** PolyDB-specific: enable extensions */
  extensionsEnabled?: boolean;
  /** PolyDB-specific: protocol version */
  protocolVersion?: number;
}

export interface TLSSocketOptions {
  /** Reject unauthorized certificates */
  rejectUnauthorized?: boolean;
  /** CA certificate(s) */
  ca?: string | string[] | Buffer | Buffer[];
  /** Client certificate */
  cert?: string | Buffer;
  /** Client key */
  key?: string | Buffer;
  /** Passphrase for key */
  passphrase?: string;
  /** Server name for SNI */
  servername?: string;
  /** Check server identity */
  checkServerIdentity?: (host: string, cert: PeerCertificate) => Error | undefined;
}

export interface PeerCertificate {
  subject: CertificateSubject;
  issuer: CertificateSubject;
  valid_from: string;
  valid_to: string;
  fingerprint: string;
  fingerprint256: string;
  serialNumber: string;
  raw: Buffer;
}

export interface CertificateSubject {
  C?: string;
  ST?: string;
  L?: string;
  O?: string;
  OU?: string;
  CN?: string;
}

export interface PoolConfig extends ClientConfig {
  /** Maximum number of clients */
  max?: number;
  /** Minimum number of clients */
  min?: number;
  /** Idle timeout */
  idleTimeoutMillis?: number;
  /** Connection timeout */
  connectionTimeoutMillis?: number;
  /** Allow exit on idle */
  allowExitOnIdle?: boolean;
}

// ============================================================================
// Query Types
// ============================================================================

export interface QueryConfig {
  /** Query text */
  text: string;
  /** Query parameters */
  values?: any[];
  /** Query name (for prepared statements) */
  name?: string;
  /** Portal name */
  portal?: string;
  /** Row mode: 'array' | 'object' */
  rowMode?: 'array' | 'object';
  /** Binary results */
  binary?: boolean;
}

export interface QueryResult<R extends QueryResultRow = QueryResultRow> {
  /** Command tag (e.g., 'INSERT 0 1') */
  command: string;
  /** Number of rows affected */
  rowCount: number;
  /** OID of inserted row (if applicable) */
  oid: number;
  /** Rows returned */
  rows: R[];
  /** Field descriptions */
  fields: FieldDef[];
  /** Parsed row type */
  _parsers: TypeParser[];
  /** Parse row by index */
  parseRow: (row: any[]) => R;
  /** Get field by name */
  getField: (name: string) => FieldDef | undefined;
}

export interface QueryResultRow {
  [column: string]: any;
}

export interface FieldDef {
  /** Column name */
  name: string;
  /** Table OID */
  tableID: number;
  /** Column number */
  columnID: number;
  /** Data type OID */
  dataTypeID: number;
  /** Data type size */
  dataTypeSize: number;
  /** Type modifier */
  dataTypeModifier: number;
  /** Format code */
  format: 'text' | 'binary';
}

// ============================================================================
// Connection Types
// ============================================================================

export interface ConnectionConfig extends ClientConfig {
  /** Stream to use for connection */
  stream?: NodeJS.ReadWriteStream;
  /** Whether to emit 'drain' events */
  emitDrainEvents?: boolean;
}

export interface Connection extends EventEmitter {
  /** Connection parameters */
  parameters: ConnectionParameters;
  /** Whether connection is active */
  active: boolean;
  /** Connect to database */
  connect(): Promise<void>;
  /** Execute a query */
  query<R extends QueryResultRow = QueryResultRow>(config: QueryConfig | string, values?: any[]): Promise<QueryResult<R>>;
  /** Execute a query with callback */
  query<R extends QueryResultRow = QueryResultRow>(config: QueryConfig | string, values: any[], callback: (err: Error | null, result: QueryResult<R>) => void): void;
  /** End connection */
  end(): Promise<void>;
  /** Release connection */
  release(): void;
  /** Event: error */
  on(event: 'error', listener: (err: Error) => void): this;
  /** Event: end */
  on(event: 'end', listener: () => void): this;
  /** Event: notice */
  on(event: 'notice', listener: (msg: NoticeMessage) => void): this;
  /** Event: notification */
  on(event: 'notification', listener: (msg: Notification) => void): this;
  /** Event: drain */
  on(event: 'drain', listener: () => void): this;
}

export interface ConnectionParameters {
  user: string;
  database: string;
  host: string;
  port: number;
  application_name?: string;
  replication?: string;
}

// ============================================================================
// Message Types
// ============================================================================

export interface NoticeMessage {
  severity: string;
  code: string;
  message: string;
  detail?: string;
  hint?: string;
  position?: string;
  internalPosition?: string;
  internalQuery?: string;
  where?: string;
  schema?: string;
  table?: string;
  column?: string;
  dataType?: string;
  constraint?: string;
  file?: string;
  line?: string;
  routine?: string;
}

export interface Notification {
  processId: number;
  channel: string;
  payload: string;
}

export interface ParameterStatusMessage {
  parameterName: string;
  parameterValue: string;
}

export interface ReadyForQueryMessage {
  transactionStatus: 'idle' | 'transaction' | 'failed';
}

export interface CommandCompleteMessage {
  command: string;
  rowCount: number;
  oid: number;
}

export interface RowDescriptionMessage {
  fields: FieldDef[];
}

export interface DataRowMessage {
  fields: any[];
}

export interface ErrorMessage {
  severity: string;
  code: string;
  message: string;
  detail?: string;
  hint?: string;
  position?: string;
  internalPosition?: string;
  internalQuery?: string;
  where?: string;
  schema?: string;
  table?: string;
  column?: string;
  dataType?: string;
  constraint?: string;
  file?: string;
  line?: string;
  routine?: string;
}

export interface ParameterDescriptionMessage {
  parameterTypes: number[];
}

export interface PortalSuspendedMessage {}

export interface BackendKeyDataMessage {
  processId: number;
  secretKey: number;
}

export interface AuthenticationMessage {
  type: number;
  data?: Buffer;
}

export interface BindCompleteMessage {}

export interface ParseCompleteMessage {}

export interface CloseCompleteMessage {}

export interface NoDataMessage {}

export interface FlushMessage {}

export interface SyncMessage {}

export interface DescribeMessage {
  type: 'S' | 'P'; // Statement or Portal
  name: string;
}

export interface ExecuteMessage {
  portal: string;
  maxRows: number;
}

export interface TerminateMessage {}

export interface CopyDataMessage {
  data: Buffer;
}

export interface CopyDoneMessage {}

export interface CopyFailMessage {
  message: string;
}

export interface CopyInResponseMessage {
  format: number;
  columnFormats: number[];
}

export interface CopyOutResponseMessage {
  format: number;
  columnFormats: number[];
}

export interface CopyBothResponseMessage {
  format: number;
  columnFormats: number[];
}

export interface GSSResponseMessage {
  data: Buffer;
}

export interface SSLRequestMessage {}

export interface StartupMessage {
  protocolVersion: number;
  parameters: Record<string, string>;
}

export interface PasswordMessage {
  password: string;
}

export interface CancelRequestMessage {
  processId: number;
  secretKey: number;
}

export interface FunctionCallMessage {
  functionOid: number;
  argumentFormats: number[];
  arguments: Buffer[];
  resultFormat: number;
}

export interface FunctionCallResponseMessage {
  result: Buffer;
}

// ============================================================================
// Submittable (Query/PreparedStatement)
// ============================================================================

export interface Submittable {
  /** Submit the query */
  submit(connection: Connection): Promise<void>;
  /** Cancel the query */
  cancel(): Promise<void>;
  /** Event: error */
  on(event: 'error', listener: (err: Error) => void): this;
  /** Event: row */
  on(event: 'row', listener: (row: any, result: any) => void): this;
  /** Event: end */
  on(event: 'end', listener: (result: any) => void): this;
}

// ============================================================================
// Copy Types
// ============================================================================

export interface CopyStreamOptions {
  /** Column names */
  columns?: string[];
  /** Format: 'text' | 'csv' | 'binary' */
  format?: 'text' | 'csv' | 'binary';
  /** Delimiter for CSV */
  delimiter?: string;
  /** Null string */
  null?: string;
  /** Header line for CSV */
  header?: boolean;
  /** Quote character */
  quote?: string;
  /** Escape character */
  escape?: string;
  /** Force quote */
  forceQuote?: boolean | string[];
  /** Force not null */
  forceNotNull?: string[];
  /** Encoding */
  encoding?: string;
}

export interface CopyInOptions extends CopyStreamOptions {
  /** Table name */
  table: string;
}

export interface CopyOutOptions extends CopyStreamOptions {
  /** Table name or query */
  table?: string;
  query?: string;
}

// ============================================================================
// Type Parsers
// ============================================================================

export interface TypeParser {
  (value: string): any;
}

export interface TypeOverrides {
  /** Get parser for type OID */
  getTypeParser(oid: number, format: 'text' | 'binary'): TypeParser | undefined;
  /** Set parser for type OID */
  setTypeParser(oid: number, format: 'text' | 'binary', parser: TypeParser): void;
  /** Get all parsers */
  getTypes(): Map<number, Map<'text' | 'binary', TypeParser>>;
}

// ============================================================================
// Default Types (OIDs)
// ============================================================================

export const types = {
  // Numeric
  INT2: 21,
  INT4: 23,
  INT8: 20,
  FLOAT4: 700,
  FLOAT8: 701,
  NUMERIC: 1700,
  
  // Character
  CHAR: 18,
  VARCHAR: 1043,
  TEXT: 25,
  NAME: 19,
  BPCHAR: 1042,
  
  // Binary
  BYTEA: 17,
  
  // Date/Time
  DATE: 1082,
  TIME: 1083,
  TIMETZ: 1266,
  TIMESTAMP: 1114,
  TIMESTAMPTZ: 1184,
  INTERVAL: 1186,
  
  // Boolean
  BOOL: 16,
  
  // Geometric
  POINT: 600,
  LINE: 628,
  LSEG: 601,
  BOX: 603,
  PATH: 602,
  POLYGON: 604,
  CIRCLE: 718,
  
  // Network
  CIDR: 650,
  INET: 869,
  MACADDR: 829,
  MACADDR8: 774,
  
  // Text Search
  TSVECTOR: 3614,
  TSQUERY: 3615,
  
  // UUID
  UUID: 2950,
  
  // XML/JSON
  XML: 142,
  JSON: 114,
  JSONB: 3802,
  
  // Arrays
  INT2_ARRAY: 1005,
  INT4_ARRAY: 1007,
  INT8_ARRAY: 1016,
  FLOAT4_ARRAY: 1021,
  FLOAT8_ARRAY: 1022,
  TEXT_ARRAY: 1009,
  VARCHAR_ARRAY: 1015,
  BOOL_ARRAY: 1000,
  DATE_ARRAY: 1182,
  TIMESTAMP_ARRAY: 1115,
  TIMESTAMPTZ_ARRAY: 1185,
  
  // PolyDB-specific (custom OIDs - will be assigned by server)
  VECTOR: 4000,
  GRAPH_NODE: 4001,
  GRAPH_EDGE: 4002,
};

// ============================================================================
// Utility Types
// ============================================================================

export type QueryCallback<R extends QueryResultRow = QueryResultRow> = 
  (err: Error | null, result: QueryResult<R>) => void;

export type ConnectionCallback = (err: Error | null, client: Connection) => void;

export type EndCallback = (err: Error | null) => void;