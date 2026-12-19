/**
 * Error classes for PolyDB Node.js driver
 */

export class DatabaseError extends Error {
  public readonly code: string;
  public readonly severity: string;
  public readonly detail?: string;
  public readonly hint?: string;
  public readonly position?: string;
  public readonly internalPosition?: string;
  public readonly internalQuery?: string;
  public readonly where?: string;
  public readonly schema?: string;
  public readonly table?: string;
  public readonly column?: string;
  public readonly dataType?: string;
  public readonly constraint?: string;
  public readonly file?: string;
  public readonly line?: string;
  public readonly routine?: string;

  constructor(message: string, code: string, severity: string, detail?: string) {
    super(message);
    this.name = 'DatabaseError';
    this.code = code;
    this.severity = severity;
    this.detail = detail;
    
    // Maintains proper stack trace in V8 environments
    if (Error.captureStackTrace) {
      Error.captureStackTrace(this, DatabaseError);
    }
  }

  toString(): string {
    return `${this.name} [${this.code}]: ${this.message}`;
  }
}

export class ConnectionError extends Error {
  public readonly code?: string;
  public readonly errno?: string;
  public readonly syscall?: string;
  public readonly address?: string;
  public readonly port?: number;

  constructor(message: string, code?: string) {
    super(message);
    this.name = 'ConnectionError';
    this.code = code;
    
    if (Error.captureStackTrace) {
      Error.captureStackTrace(this, ConnectionError);
    }
  }

  toString(): string {
    return `${this.name}${this.code ? ` [${this.code}]` : ''}: ${this.message}`;
  }
}

export class QueryError extends DatabaseError {
  public readonly query: string;
  public readonly parameters: any[];

  constructor(message: string, code: string, query: string, parameters: any[] = []) {
    super(message, code, 'ERROR');
    this.name = 'QueryError';
    this.query = query;
    this.parameters = parameters;
    
    if (Error.captureStackTrace) {
      Error.captureStackTrace(this, QueryError);
    }
  }
}

export class TransactionError extends DatabaseError {
  public readonly transactionDepth: number;

  constructor(message: string, code: string, transactionDepth: number = 0) {
    super(message, code, 'ERROR');
    this.name = 'TransactionError';
    this.transactionDepth = transactionDepth;
    
    if (Error.captureStackTrace) {
      Error.captureStackTrace(this, TransactionError);
    }
  }
}

export class CopyError extends DatabaseError {
  public readonly copyCommand: string;

  constructor(message: string, code: string, copyCommand: string) {
    super(message, code, 'ERROR');
    this.name = 'CopyError';
    this.copyCommand = copyCommand;
    
    if (Error.captureStackTrace) {
      Error.captureStackTrace(this, CopyError);
    }
  }
}

export class PoolError extends Error {
  public readonly poolSize: number;
  public readonly idleCount: number;
  public readonly waitingCount: number;

  constructor(message: string, poolSize: number = 0, idleCount: number = 0, waitingCount: number = 0) {
    super(message);
    this.name = 'PoolError';
    this.poolSize = poolSize;
    this.idleCount = idleCount;
    this.waitingCount = waitingCount;
    
    if (Error.captureStackTrace) {
      Error.captureStackTrace(this, PoolError);
    }
  }

  toString(): string {
    return `${this.name}: ${this.message} (pool: ${this.poolSize}, idle: ${this.idleCount}, waiting: ${this.waitingCount})`;
  }
}

/**
 * Error codes from PostgreSQL
 * https://www.postgresql.org/docs/current/errcodes-appendix.html
 */
export const ErrorCodes = {
  // Class 00 — Successful Completion
  SUCCESSFUL_COMPLETION: '00000',
  
  // Class 01 — Warning
  WARNING: '01000',
  DYNAMIC_RESULT_SETS_RETURNED: '0100C',
  IMPLICIT_ZERO_BIT_PADDING: '01008',
  NULL_VALUE_ELIMINATED_IN_SET_FUNCTION: '01003',
  PRIVILEGE_NOT_GRANTED: '01007',
  PRIVILEGE_NOT_REVOKED: '01006',
  STRING_DATA_RIGHT_TRUNCATION: '01004',
  DEPRECATED_FEATURE: '01P01',
  
  // Class 02 — No Data
  NO_DATA: '02000',
  NO_ADDITIONAL_DYNAMIC_RESULT_SETS_RETURNED: '02001',
  
  // Class 03 — SQL Statement Not Yet Complete
  SQL_STATEMENT_NOT_YET_COMPLETE: '03000',
  
  // Class 08 — Connection Exception
  CONNECTION_EXCEPTION: '08000',
  CONNECTION_DOES_NOT_EXIST: '08003',
  CONNECTION_FAILURE: '08006',
  SQLCLIENT_UNABLE_TO_ESTABLISH_SQLCONNECTION: '08001',
  SQLSERVER_REJECTED_ESTABLISHMENT_OF_SQLCONNECTION: '08004',
  TRANSACTION_RESOLUTION_UNKNOWN: '08007',
  PROTOCOL_VIOLATION: '08P01',
  
  // Class 09 — Triggered Action Exception
  TRIGGERED_ACTION_EXCEPTION: '09000',
  
  // Class 0A — Feature Not Supported
  FEATURE_NOT_SUPPORTED: '0A000',
  
  // Class 0B — Invalid Transaction Initiation
  INVALID_TRANSACTION_INITIATION: '0B000',
  
  // Class 0F — Locator Exception
  LOCATOR_EXCEPTION: '0F000',
  INVALID_LOCATOR_SPECIFICATION: '0F001',
  
  // Class 0L — Invalid Grantor
  INVALID_GRANTOR: '0L000',
  INVALID_GRANT_OPERATION: '0LP01',
  
  // Class 0P — Invalid Role Specification
  INVALID_ROLE_SPECIFICATION: '0P000',
  
  // Class 0Z — Diagnostics Exception
  DIAGNOSTICS_EXCEPTION: '0Z000',
  STACKED_DIAGNOSTICS_ACCESSED_WITHOUT_ACTIVE_HANDLER: '0Z002',
  
  // Class 20 — Case Not Found
  CASE_NOT_FOUND: '20000',
  
  // Class 21 — Cardinality Violation
  CARDINALITY_VIOLATION: '21000',
  
  // Class 22 — Data Exception
  DATA_EXCEPTION: '22000',
  ARRAY_SUBSCRIPT_ERROR: '2202E',
  CHARACTER_NOT_IN_REPERTOIRE: '22021',
  CARDINALITY_MISMATCH: '2202G',
  DATETIME_FIELD_OVERFLOW: '22008',
  DIVISION_BY_ZERO: '22012',
  ERROR_IN_ASSIGNMENT: '22005',
  ESCAPE_CHARACTER_CONFLICT: '2200B',
  INDICATOR_OVERFLOW: '22022',
  INTERVAL_FIELD_OVERFLOW: '22015',
  INVALID_ARGUMENT_FOR_LOGARITHM: '2201E',
  INVALID_ARGUMENT_FOR_NTILE_FUNCTION: '22014',
  INVALID_ARGUMENT_FOR_POWER_FUNCTION: '2201F',
  INVALID_ARGUMENT_FOR_WIDTH_BUCKET_FUNCTION: '2201G',
  INVALID_CHARACTER_VALUE_FOR_CAST: '22018',
  INVALID_DATETIME_FORMAT: '22007',
  INVALID_ESCAPE_CHARACTER: '22019',
  INVALID_ESCAPE_OCTET: '2200D',
  INVALID_ESCAPE_SEQUENCE: '22025',
  INVALID_INDICATOR_PARAMETER_VALUE: '22010',
  INVALID_LIMIT_VALUE: '2201A',
  INVALID_PARAMETER_VALUE: '22023',
  INVALID_PRECEDING_OR_FOLLOWING_SIZE: '2201B',
  INVALID_REGULAR_EXPRESSION: '2201V',
  INVALID_ROW_COUNT_IN_LIMIT_CLAUSE: '2201W',
  INVALID_ROW_COUNT_IN_RESULT_OFFSET_CLAUSE: '2201X',
  INVALID_TIME_ZONE_DISPLACEMENT_VALUE: '22009',
  INVALID_USE_OF_ESCAPE_CHARACTER: '2200C',
  MOST_SPECIFIC_TYPE_MISMATCH: '2200G',
  NULL_VALUE_NOT_ALLOWED: '22004',
  NULL_VALUE_NO_INDICATOR_PARAMETER: '22002',
  NUMERIC_VALUE_OUT_OF_RANGE: '22003',
  STRING_DATA_LENGTH_MISMATCH: '22026',
  STRING_DATA_RIGHT_TRUNCATION: '22001',
  SUBSTRING_ERROR: '22011',
  TRIM_ERROR: '22027',
  UNTERMINATED_C_STRING: '22024',
  ZERO_LENGTH_CHARACTER_STRING: '2202F',
  
  // Class 23 — Integrity Constraint Violation
  INTEGRITY_CONSTRAINT_VIOLATION: '23000',
  RESTRICT_VIOLATION: '23001',
  NOT_NULL_VIOLATION: '23502',
  FOREIGN_KEY_VIOLATION: '23503',
  UNIQUE_VIOLATION: '23505',
  CHECK_VIOLATION: '23514',
  EXCLUSION_VIOLATION: '23P01',
  
  // Class 24 — Invalid Cursor State
  INVALID_CURSOR_STATE: '24000',
  
  // Class 25 — Invalid Transaction State
  INVALID_TRANSACTION_STATE: '25000',
  ACTIVE_SQL_TRANSACTION: '25001',
  BRANCH_TRANSACTION_ALREADY_ACTIVE: '25002',
  HELD_CURSOR_REQUIRES_SAME_ISOLATION_LEVEL: '25008',
  INAPPROPRIATE_ACCESS_MODE_FOR_BRANCH_TRANSACTION: '25003',
  INAPPROPRIATE_ISOLATION_LEVEL_FOR_BRANCH_TRANSACTION: '25004',
  NO_ACTIVE_SQL_TRANSACTION_FOR_BRANCH_TRANSACTION: '25005',
  READ_ONLY_SQL_TRANSACTION: '25006',
  SCHEMA_AND_DATA_STATEMENT_MIXING_NOT_SUPPORTED: '25007',
  SNAPSHOT_TOO_OLD: '25P01',
  NO_ACTIVE_SQL_TRANSACTION: '25P02',
  IN_FAILED_SQL_TRANSACTION: '25P03',
  
  // Class 26 — Invalid SQL Statement Name
  INVALID_SQL_STATEMENT_NAME: '26000',
  
  // Class 27 — Triggered Data Change Violation
  TRIGGERED_DATA_CHANGE_VIOLATION: '27000',
  
  // Class 28 — Invalid Authorization Specification
  INVALID_AUTHORIZATION_SPECIFICATION: '28000',
  INVALID_PASSWORD: '28P01',
  
  // Class 2B — Dependent Privilege Descriptors Still Exist
  DEPENDENT_PRIVILEGE_DESCRIPTORS_STILL_EXIST: '2B000',
  DEPENDENT_OBJECTS_STILL_EXIST: '2BP01',
  
  // Class 2D — Invalid Transaction Termination
  INVALID_TRANSACTION_TERMINATION: '2D000',
  
  // Class 2F — SQL Routine Exception
  SQL_ROUTINE_EXCEPTION: '2F000',
  FUNCTION_EXECUTED_NO_RETURN_STATEMENT: '2F005',
  MODIFYING_SQL_DATA_NOT_PERMITTED: '2F002',
  PROHIBITED_SQL_STATEMENT_ATTEMPTED: '2F003',
  READING_SQL_DATA_NOT_PERMITTED: '2F004',
  
  // Class 34 — Invalid Cursor Name
  INVALID_CURSOR_NAME: '34000',
  
  // Class 38 — External Routine Exception
  EXTERNAL_ROUTINE_EXCEPTION: '38000',
  EXTERNAL_ROUTINE_INVOCATION_EXCEPTION: '38001',
  EXTERNAL_ROUTINE_MISSING: '38002',
  EXTERNAL_ROUTINE_NOT_ALLOWED: '38003',
  EXTERNAL_ROUTINE_SQL_STATEMENT_EXCEPTION: '38004',
  EXTERNAL_ROUTINE_STACK_OVERFLOW: '38005',
  
  // Class 39 — External Routine Invocation Exception
  EXTERNAL_ROUTINE_INVOCATION_EXCEPTION: '39000',
  INVALID_SQLSTATE_RETURNED: '39001',
  NULL_VALUE_NOT_ALLOWED: '39004',
  TRIGGER_PROTOCOL_VIOLATED: '39P01',
  SRF_PROTOCOL_VIOLATED: '39P02',
  EVENT_TRIGGER_PROTOCOL_VIOLATED: '39P03',
  
  // Class 3B — Savepoint Exception
  SAVEPOINT_EXCEPTION: '3B000',
  INVALID_SAVEPOINT_SPECIFICATION: '3B001',
  
  // Class 3D — Invalid Catalog Name
  INVALID_CATALOG_NAME: '3D000',
  
  // Class 3F — Invalid Schema Name
  INVALID_SCHEMA_NAME: '3F000',
  
  // Class 40 — Transaction Rollback
  TRANSACTION_ROLLBACK: '40000',
  TRANSACTION_INTEGRITY_CONSTRAINT_VIOLATION: '40002',
  SERIALIZATION_FAILURE: '40001',
  STATEMENT_COMPLETION_UNKNOWN: '40003',
  DEADLOCK_DETECTED: '40P01',
  
  // Class 42 — Syntax Error or Access Rule Violation
  SYNTAX_ERROR_OR_ACCESS_RULE_VIOLATION: '42000',
  SYNTAX_ERROR: '42601',
  INSUFFICIENT_PRIVILEGE: '42501',
  CANNOT_COERCE: '42846',
  GROUPING_ERROR: '42803',
  INVALID_FOREIGN_KEY: '42830',
  INVALID_NAME: '42602',
  NAME_TOO_LONG: '42622',
  RESERVED_NAME: '42939',
  DATATYPE_MISMATCH: '42804',
  INDETERMINATE_DATATYPE: '42P18',
  WRONG_OBJECT_TYPE: '42809',
  UNDEFINED_COLUMN: '42703',
  UNDEFINED_FUNCTION: '42883',
  UNDEFINED_TABLE: '42P01',
  UNDEFINED_PARAMETER: '42P02',
  UNDEFINED_OBJECT: '42704',
  DUPLICATE_COLUMN: '42701',
  DUPLICATE_CURSOR: '42P03',
  DUPLICATE_DATABASE: '42P04',
  DUPLICATE_FUNCTION: '42723',
  DUPLICATE_PREPARED_STATEMENT: '42P05',
  DUPLICATE_SCHEMA: '42P06',
  DUPLICATE_TABLE: '42P07',
  DUPLICATE_ALIAS: '42712',
  DUPLICATE_OBJECT: '42710',
  AMBIGUOUS_COLUMN: '42702',
  AMBIGUOUS_FUNCTION: '42725',
  AMBIGUOUS_PARAMETER: '42P08',
  AMBIGUOUS_ALIAS: '42P09',
  INVALID_COLUMN_REFERENCE: '42P10',
  INVALID_COLUMN_DEFINITION: '42611',
  INVALID_CURSOR_DEFINITION: '42612',
  INVALID_DATABASE_DEFINITION: '42613',
  INVALID_FUNCTION_DEFINITION: '42614',
  INVALID_PREPARED_STATEMENT_DEFINITION: '42615',
  INVALID_SCHEMA_DEFINITION: '42616',
  INVALID_TABLE_DEFINITION: '42617',
  INVALID_OBJECT_DEFINITION: '42618',
  
  // Class 44 — WITH CHECK OPTION Violation
  WITH_CHECK_OPTION_VIOLATION: '44000',
  
  // Class 53 — Insufficient Resources
  INSUFFICIENT_RESOURCES: '53000',
  DISK_FULL: '53100',
  OUT_OF_MEMORY: '53200',
  TOO_MANY_CONNECTIONS: '53300',
  CONFIGURATION_LIMIT_EXCEEDED: '53400',
  
  // Class 54 — Program Limit Exceeded
  PROGRAM_LIMIT_EXCEEDED: '54000',
  STATEMENT_TOO_COMPLEX: '54001',
  TOO_MANY_COLUMNS: '54011',
  TOO_MANY_ARGUMENTS: '54023',
  
  // Class 55 — Object Not In Prerequisite State
  OBJECT_NOT_IN_PREREQUISITE_STATE: '55000',
  OBJECT_IN_USE: '55006',
  CANT_CHANGE_RUNTIME_PARAM: '55P02',
  LOCK_NOT_AVAILABLE: '55P03',
  UNSAFE_NEW_ENUM_VALUE_USAGE: '55P04',
  
  // Class 57 — Operator Intervention
  OPERATOR_INTERVENTION: '57000',
  QUERY_CANCELED: '57014',
  ADMIN_SHUTDOWN: '57P01',
  CRASH_SHUTDOWN: '57P02',
  CANNOT_CONNECT_NOW: '57P03',
  DATABASE_DROPPED: '57P04',
  
  // Class 58 — System Error
  SYSTEM_ERROR: '58000',
  IO_ERROR: '58030',
  UNDEFINED_FILE: '58P01',
  DUPLICATE_FILE: '58P02',
  
  // Class 72 — Snapshot Isolation Failure
  SNAPSHOT_ISOLATION_FAILURE: '72000',
  
  // Class F0 — Configuration File Error
  CONFIG_FILE_ERROR: 'F0000',
  LOCK_FILE_EXISTS: 'F0001',
  
  // Class HV — Foreign Data Wrapper Error
  FDW_ERROR: 'HV000',
  FDW_COLUMN_NAME_NOT_FOUND: 'HV005',
  FDW_DYNAMIC_PARAMETER_VALUE_NEEDED: 'HV002',
  FDW_FUNCTION_SEQUENCE_ERROR: 'HV010',
  FDW_INCONSISTENT_DESCRIPTOR_INFORMATION: 'HV021',
  FDW_INVALID_ATTRIBUTE_VALUE: 'HV024',
  FDW_INVALID_COLUMN_NAME: 'HV007',
  FDW_INVALID_COLUMN_NUMBER: 'HV006',
  FDW_INVALID_DATA_TYPE: 'HV022',
  FDW_INVALID_DATA_TYPE_DESCRIPTORS: 'HV023',
  FDW_INVALID_DESCRIPTOR_FIELD_IDENTIFIER: 'HV003',
  FDW_INVALID_HANDLE: 'HV004',
  FDW_INVALID_OPTION_INDEX: 'HV013',
  FDW_INVALID_OPTION_NAME: 'HV012',
  FDW_INVALID_STRING_LENGTH: 'HV011',
  FDW_INVALID_STRING_FORMAT: 'HV009',
  FDW_INVALID_USE_OF_NULL_POINTER: 'HV014',
  FDW_TOO_MANY_HANDLES: 'HV015',
  FDW_OUT_OF_MEMORY: 'HV016',
  FDW_NO_SCHEMAS: 'HV017',
  FDW_OPTION_NAME_NOT_FOUND: 'HV018',
  FDW_REPLY_HANDLE: 'HV019',
  FDW_SCHEMA_NOT_FOUND: 'HV020',
  FDW_TABLE_NOT_FOUND: 'HV008',
  FDW_UNABLE_TO_CREATE_EXECUTION: 'HV001',
  FDW_UNABLE_TO_CREATE_REPLY: 'HV025',
  FDW_UNABLE_TO_ESTABLISH_CONNECTION: 'HV026',
  
  // Class P0 — PL/pgSQL Error
  PLPGSQL_ERROR: 'P0000',
  RAISE_EXCEPTION: 'P0001',
  NO_DATA_FOUND: 'P0002',
  TOO_MANY_ROWS: 'P0003',
  ASSERT_FAILURE: 'P0004',
  
  // Class XX — Internal Error
  INTERNAL_ERROR: 'XX000',
  DATA_CORRUPTED: 'XX001',
  INDEX_CORRUPTED: 'XX002',
  
  // PolyDB-specific error codes (custom range)
  POLYDB_EXTENSION_ERROR: 'P5000',
  POLYDB_VECTOR_DIMENSION_MISMATCH: 'P5001',
  POLYDB_GRAPH_TRAVERSAL_ERROR: 'P5002',
  POLYDB_SCHEMA_VALIDATION_ERROR: 'P5003',
} as const;