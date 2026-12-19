/**
 * PolyDB Node.js Driver
 * 
 * A node-postgres (pg) compatible driver for PolyDB.
 * Provides the same API as 'pg' but with PolyDB-specific extensions.
 * 
 * @packageDocumentation
 */

// Main exports
export { Client, ClientBase } from './client';
export { Pool, PoolConfig } from './pool';
export { Query, QueryResult, QueryResultRow } from './query';
export { Connection, ConnectionConfig } from './connection';
export { defaults } from './defaults';

// Types
export type {
  ClientConfig,
  PoolConfig as PoolConfigType,
  QueryConfig,
  QueryResult,
  QueryResultRow,
  ConnectionConfig,
  Submittable,
  CopyStreamOptions,
  CopyInOptions,
  CopyOutOptions,
  Notification,
  NoticeMessage,
  ParameterStatusMessage,
  ReadyForQueryMessage,
  CommandCompleteMessage,
  RowDescriptionMessage,
  DataRowMessage,
  ErrorMessage,
  ParameterDescriptionMessage,
  PortalSuspendedMessage,
  BackendKeyDataMessage,
  AuthenticationMessage,
  ParameterStatusMessage as ParameterStatus,
  BindCompleteMessage,
  ParseCompleteMessage,
  CloseCompleteMessage,
  NoDataMessage,
  FlushMessage,
  SyncMessage,
  DescribeMessage,
  ExecuteMessage,
  TerminateMessage,
  CopyDataMessage,
  CopyDoneMessage,
  CopyFailMessage,
  CopyInResponseMessage,
  CopyOutResponseMessage,
  CopyBothResponseMessage,
  GSSResponseMessage,
  SSLRequestMessage,
  StartupMessage,
  PasswordMessage,
  CancelRequestMessage,
  FunctionCallMessage,
  FunctionCallResponseMessage,
} from './types';

// Errors
export {
  DatabaseError,
  ConnectionError,
  QueryError,
  TransactionError,
  CopyError,
  PoolError,
} from './errors';

// Utilities
export { parseConnectionString } from './utils/parseConnectionString';
export { escapeIdentifier, escapeLiteral } from './utils/escape';
export { types, TypeOverrides } from './types/typeOverrides';

// Events
export { EventEmitter } from 'events';

// Re-export pg types for compatibility
export * from 'pg';