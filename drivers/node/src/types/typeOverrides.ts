/**
 * Type override system for custom type parsing
 */

import { TypeParser, TypeOverrides, types } from '../types';

// Re-export
export { TypeOverrides, types };

// Default implementation
export class DefaultTypeOverrides implements TypeOverrides {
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
  
  // Remove a parser
  removeTypeParser(oid: number, format: 'text' | 'binary'): void {
    const formatMap = this.parsers.get(oid);
    if (formatMap) {
      formatMap.delete(format);
      if (formatMap.size === 0) {
        this.parsers.delete(oid);
      }
    }
  }
  
  // Clear all parsers
  clear(): void {
    this.parsers.clear();
  }
}

// Global instance
export const typeOverrides = new DefaultTypeOverrides();

// Register default parsers
function registerDefaults(): void {
  // Integer types
  const parseInt = (v: string) => v === null ? null : parseInt(v, 10);
  typeOverrides.setTypeParser(types.INT2, 'text', parseInt);
  typeOverrides.setTypeParser(types.INT4, 'text', parseInt);
  typeOverrides.setTypeParser(types.INT8, 'text', parseInt);
  
  // Float types
  const parseFloat = (v: string) => v === null ? null : parseFloat(v);
  typeOverrides.setTypeParser(types.FLOAT4, 'text', parseFloat);
  typeOverrides.setTypeParser(types.FLOAT8, 'text', parseFloat);
  typeOverrides.setTypeParser(types.NUMERIC, 'text', parseFloat);
  
  // Boolean
  typeOverrides.setTypeParser(types.BOOL, 'text', (v) => v === 't');
  
  // JSON
  typeOverrides.setTypeParser(types.JSON, 'text', (v) => v === null ? null : JSON.parse(v));
  typeOverrides.setTypeParser(types.JSONB, 'text', (v) => v === null ? null : JSON.parse(v));
  
  // Date/Time - return as string for now (can be parsed by user)
  const passThrough = (v: string) => v;
  typeOverrides.setTypeParser(types.DATE, 'text', passThrough);
  typeOverrides.setTypeParser(types.TIME, 'text', passThrough);
  typeOverrides.setTypeParser(types.TIMETZ, 'text', passThrough);
  typeOverrides.setTypeParser(types.TIMESTAMP, 'text', passThrough);
  typeOverrides.setTypeParser(types.TIMESTAMPTZ, 'text', passThrough);
  typeOverrides.setTypeParser(types.INTERVAL, 'text', passThrough);
  
  // UUID
  typeOverrides.setTypeParser(types.UUID, 'text', passThrough);
  
  // Text types
  typeOverrides.setTypeParser(types.TEXT, 'text', passThrough);
  typeOverrides.setTypeParser(types.VARCHAR, 'text', passThrough);
  typeOverrides.setTypeParser(types.CHAR, 'text', passThrough);
  typeOverrides.setTypeParser(types.NAME, 'text', passThrough);
  typeOverrides.setTypeParser(types.BPCHAR, 'text', passThrough);
  
  // Binary
  typeOverrides.setTypeParser(types.BYTEA, 'text', (v) => {
    if (v === null) return null;
    // Handle hex format \x...
    if (v.startsWith('\\x')) {
      return Buffer.from(v.slice(2), 'hex');
    }
    // Handle escape format
    return Buffer.from(v, 'utf8');
  });
  
  // Network types
  typeOverrides.setTypeParser(types.INET, 'text', passThrough);
  typeOverrides.setTypeParser(types.CIDR, 'text', passThrough);
  typeOverrides.setTypeParser(types.MACADDR, 'text', passThrough);
  typeOverrides.setTypeParser(types.MACADDR8, 'text', passThrough);
  
  // Text search
  typeOverrides.setTypeParser(types.TSVECTOR, 'text', passThrough);
  typeOverrides.setTypeParser(types.TSQUERY, 'text', passThrough);
  
  // XML
  typeOverrides.setTypeParser(types.XML, 'text', passThrough);
  
  // Geometric types
  typeOverrides.setTypeParser(types.POINT, 'text', passThrough);
  typeOverrides.setTypeParser(types.LINE, 'text', passThrough);
  typeOverrides.setTypeParser(types.LSEG, 'text', passThrough);
  typeOverrides.setTypeParser(types.BOX, 'text', passThrough);
  typeOverrides.setTypeParser(types.PATH, 'text', passThrough);
  typeOverrides.setTypeParser(types.POLYGON, 'text', passThrough);
  typeOverrides.setTypeParser(types.CIRCLE, 'text', passThrough);
}

// Register on module load
registerDefaults();

// Helper to register array type parsers
export function registerArrayParser(
  elementOid: number,
  arrayOid: number,
  elementParser: TypeParser
): void {
  typeOverrides.setTypeParser(arrayOid, 'text', (v: string) => {
    if (v === null) return null;
    // Parse PostgreSQL array format: {elem1,elem2,...}
    if (!v.startsWith('{') || !v.endsWith('}')) {
      return v;
    }
    const content = v.slice(1, -1);
    if (!content) return [];
    return content.split(',').map(s => elementParser(s));
  });
}

// Register common array types
registerArrayParser(types.INT2, types.INT2_ARRAY, (v) => parseInt(v, 10));
registerArrayParser(types.INT4, types.INT4_ARRAY, (v) => parseInt(v, 10));
registerArrayParser(types.INT8, types.INT8_ARRAY, (v) => parseInt(v, 10));
registerArrayParser(types.FLOAT4, types.FLOAT4_ARRAY, (v) => parseFloat(v));
registerArrayParser(types.FLOAT8, types.FLOAT8_ARRAY, (v) => parseFloat(v));
registerArrayParser(types.TEXT, types.TEXT_ARRAY, (v) => v);
registerArrayParser(types.VARCHAR, types.VARCHAR_ARRAY, (v) => v);
registerArrayParser(types.BOOL, types.BOOL_ARRAY, (v) => v === 't');
registerArrayParser(types.DATE, types.DATE_ARRAY, (v) => v);
registerArrayParser(types.TIMESTAMP, types.TIMESTAMP_ARRAY, (v) => v);
registerArrayParser(types.TIMESTAMPTZ, types.TIMESTAMPTZ_ARRAY, (v) => v);