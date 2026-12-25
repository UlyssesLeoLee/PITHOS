/**
 * SQL escaping utilities
 * Compatible with node-postgres escape functions
 */

/**
 * Escapes a SQL identifier (table name, column name, etc.)
 * 
 * @param identifier The identifier to escape
 * @returns The escaped identifier
 */
export function escapeIdentifier(identifier: string): string {
  if (!identifier || typeof identifier !== 'string') {
    throw new Error('Identifier must be a non-empty string');
  }
  
  // Check if already quoted
  if (identifier.startsWith('"') && identifier.endsWith('"')) {
    return identifier;
  }
  
  // Escape double quotes by doubling them
  const escaped = identifier.replace(/"/g, '""');
  
  // Wrap in double quotes
  return `"${escaped}"`;
}

/**
 * Escapes a SQL literal value
 * 
 * @param value The value to escape
 * @returns The escaped literal
 */
export function escapeLiteral(value: any): string {
  if (value === null || value === undefined) {
    return 'NULL';
  }
  
  switch (typeof value) {
    case 'string':
      return escapeString(value);
    case 'number':
      return isFinite(value) ? String(value) : `'${value}'`;
    case 'boolean':
      return value ? 'TRUE' : 'FALSE';
    case 'object':
      if (value instanceof Date) {
        return `'${value.toISOString()}'`;
      }
      if (Array.isArray(value)) {
        return `ARRAY[${value.map(v => escapeLiteral(v)).join(', ')}]`;
      }
      if (Buffer.isBuffer(value)) {
        return `'\\x${value.toString('hex')}'`;
      }
      // For plain objects, serialize as JSON
      return `'${JSON.stringify(value).replace(/'/g, "''")}'`;
    default:
      return `'${String(value).replace(/'/g, "''")}'`;
  }
}

/**
 * Escapes a string for use in SQL
 * 
 * @param str The string to escape
 * @returns The escaped string wrapped in single quotes
 */
export function escapeString(str: string): string {
  // Escape single quotes by doubling them
  const escaped = str.replace(/'/g, "''");
  return `'${escaped}'`;
}

/**
 * Escapes an identifier for use in SQL (alias for escapeIdentifier)
 * 
 * @param identifier The identifier to escape
 * @returns The escaped identifier
 */
export function quoteIdentifier(identifier: string): string {
  return escapeIdentifier(identifier);
}

/**
 * Formats a query with parameters
 * 
 * @param query The query template with $1, $2, etc. placeholders
 * @param params The parameter values
 * @returns The formatted query (for debugging only - not safe for execution)
 */
export function formatQuery(query: string, params: any[]): string {
  let result = query;
  let paramIndex = 1;
  
  for (const param of params) {
    const placeholder = `$${paramIndex}`;
    const replacement = escapeLiteral(param);
    result = result.replace(new RegExp(`\\$${paramIndex}\\b`), replacement);
    paramIndex++;
  }
  
  return result;
}

/**
 * Splits a SQL string into individual statements
 * 
 * @param sql The SQL string to split
 * @returns Array of individual statements
 */
export function splitStatements(sql: string): string[] {
  const statements: string[] = [];
  let current = '';
  let inSingleQuote = false;
  let inDoubleQuote = false;
  let inDollarQuote = false;
  let dollarTag = '';
  let escaped = false;
  
  for (let i = 0; i < sql.length; i++) {
    const char = sql[i];
    const nextChar = sql[i + 1];
    
    current += char;
    
    if (escaped) {
      escaped = false;
      continue;
    }
    
    if (char === '\\') {
      escaped = true;
      continue;
    }
    
    if (!inDollarQuote) {
      if (char === "'" && !inDoubleQuote) {
        inSingleQuote = !inSingleQuote;
        continue;
      }
      
      if (char === '"' && !inSingleQuote) {
        inDoubleQuote = !inDoubleQuote;
        continue;
      }
      
      // Check for dollar quoting
      if (char === '$' && !inSingleQuote && !inDoubleQuote) {
        const tagMatch = sql.slice(i).match(/^\$([a-zA-Z_][a-zA-Z0-9_]*)?\$/);
        if (tagMatch) {
          inDollarQuote = true;
          dollarTag = tagMatch[0];
          continue;
        }
      }
    } else {
      // Check for end of dollar quote
      if (sql.slice(i).startsWith(dollarTag)) {
        inDollarQuote = false;
        dollarTag = '';
        continue;
      }
    }
    
    // Check for statement terminator
    if (char === ';' && !inSingleQuote && !inDoubleQuote && !inDollarQuote) {
      const trimmed = current.trim();
      if (trimmed.length > 1) { // More than just ';'
        statements.push(trimmed);
      }
      current = '';
    }
  }
  
  // Add remaining
  const trimmed = current.trim();
  if (trimmed) {
    statements.push(trimmed);
  }
  
  return statements;
}