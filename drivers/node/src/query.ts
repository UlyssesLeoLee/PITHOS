/**
 * Query and QueryResult classes
 */

import { QueryConfig, QueryResult, QueryResultRow, FieldDef, TypeParser } from './types';
import { typeOverrides, types } from './client';

// ============================================================================
// Query Class (re-export from client)
// ============================================================================

// The Query class is defined in client.ts and re-exported here

// ============================================================================
// QueryResult Implementation
// ============================================================================

export function createQueryResult<R extends QueryResultRow = QueryResultRow>(
  command: string,
  rowCount: number,
  oid: number,
  rows: R[],
  fields: FieldDef[]
): QueryResult<R> {
  const parsers: TypeParser[] = fields.map(field => {
    return typeOverrides.getTypeParser(field.dataTypeID, field.format) || ((v: string) => v);
  });
  
  const parseRow = (row: any[]): R => {
    const result: any = {};
    fields.forEach((field, i) => {
      const parser = parsers[i];
      const value = row[i];
      result[field.name] = value === null ? null : parser(value.toString());
    });
    return result as R;
  };
  
  const getField = (name: string): FieldDef | undefined => {
    return fields.find(f => f.name === name);
  };
  
  return {
    command,
    rowCount,
    oid,
    rows,
    fields,
    _parsers: parsers,
    parseRow,
    getField,
  };
}

// ============================================================================
// PreparedStatement
// ============================================================================

export interface PreparedStatement {
  name: string;
  text: string;
  paramTypes: number[];
}

export function createPreparedStatement(name: string, text: string, paramTypes: number[] = []): PreparedStatement {
  return { name, text, paramTypes };
}

// ============================================================================
// Query Execution Helpers
// ============================================================================

export interface QueryExecutor {
  query<R extends QueryResultRow = QueryResultRow>(config: QueryConfig | string, values?: any[]): Promise<QueryResult<R>>;
}

export async function executeQuery<R extends QueryResultRow = QueryResultRow>(
  executor: QueryExecutor,
  config: QueryConfig | string,
  values?: any[]
): Promise<QueryResult<R>> {
  return executor.query(config, values);
}

// ============================================================================
// Parameter Interpolation (for debugging/logging)
// ============================================================================

export function interpolateParams(query: string, params: any[]): string {
  let result = query;
  let paramIndex = 1;
  
  // Replace $1, $2, etc. with actual values
  for (const param of params) {
    const placeholder = `$${paramIndex}`;
    let replacement: string;
    
    if (param === null || param === undefined) {
      replacement = 'NULL';
    } else if (typeof param === 'string') {
      replacement = `'${param.replace(/'/g, "''")}'`;
    } else if (typeof param === 'number' || typeof param === 'boolean') {
      replacement = String(param);
    } else if (param instanceof Date) {
      replacement = `'${param.toISOString()}'`;
    } else if (Array.isArray(param)) {
      replacement = `ARRAY[${param.map(p => interpolateParams('', [p])).join(', ')}]`;
    } else if (typeof param === 'object') {
      replacement = `'${JSON.stringify(param).replace(/'/g, "''")}'`;
    } else {
      replacement = String(param);
    }
    
    result = result.replace(new RegExp(`\\$${paramIndex}\\b`), replacement);
    paramIndex++;
  }
  
  return result;
}