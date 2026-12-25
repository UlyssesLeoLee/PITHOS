/**
 * Connection string parser
 * Compatible with node-postgres parseConnectionString
 */

export interface ParsedConnectionString {
  host?: string;
  port?: number;
  database?: string;
  user?: string;
  password?: string;
  ssl?: boolean | object;
  [key: string]: any;
}

/**
 * Parses a PostgreSQL connection string into a configuration object.
 * 
 * Supports both URL format and keyword=value format.
 * 
 * URL format:
 *   postgres://[user[:password]@][host][:port][/database][?param1=value1&param2=value2]
 *   postgresql://[user[:password]@][host][:port][/database][?param1=value1&param2=value2]
 * 
 * Keyword=value format:
 *   host=localhost port=5432 user=postgres password=secret dbname=mydb sslmode=require
 * 
 * @param connectionString The connection string to parse
 * @returns Parsed configuration object
 */
export function parseConnectionString(connectionString: string): ParsedConnectionString {
  if (!connectionString || typeof connectionString !== 'string') {
    throw new Error('Connection string must be a non-empty string');
  }
  
  // Check if it's a URL format
  const urlMatch = connectionString.match(/^postgres(?:ql)?:\/\/(.+)$/i);
  if (urlMatch) {
    return parseUrlConnectionString(urlMatch[1]);
  }
  
  // Otherwise, parse as keyword=value format
  return parseKeywordConnectionString(connectionString);
}

function parseUrlConnectionString(url: string): ParsedConnectionString {
  const config: ParsedConnectionString = {};
  
  // Parse user:password@host:port/database?params
  const urlRegex = /^(?:([^:@]+)(?::([^@]*))?@)?([^:/?#]+)(?::(\d+))?(?:\/([^?#]*))?(?:\?(.*))?$/;
  const match = url.match(urlRegex);
  
  if (!match) {
    throw new Error('Invalid connection URL format');
  }
  
  const [, user, password, host, port, database, queryString] = match;
  
  if (user) config.user = decodeURIComponent(user);
  if (password) config.password = decodeURIComponent(password);
  if (host) config.host = host;
  if (port) config.port = parseInt(port, 10);
  if (database) config.database = decodeURIComponent(database);
  
  // Parse query parameters
  if (queryString) {
    const params = parseQueryString(queryString);
    Object.assign(config, params);
  }
  
  // Handle sslmode
  if (config.sslmode) {
    config.ssl = config.sslmode !== 'disable';
    if (config.sslmode === 'verify-full' || config.sslmode === 'verify-ca') {
      config.ssl = { rejectUnauthorized: config.sslmode === 'verify-full' };
    }
    delete config.sslmode;
  }
  
  return config;
}

function parseKeywordConnectionString(str: string): ParsedConnectionString {
  const config: ParsedConnectionString = {};
  
  // Split by spaces, respecting quoted values
  const tokens = tokenizeKeywordString(str);
  
  for (const token of tokens) {
    const eqIndex = token.indexOf('=');
    if (eqIndex === -1) continue;
    
    const key = token.slice(0, eqIndex).trim().toLowerCase();
    const value = token.slice(eqIndex + 1).trim();
    
    // Handle quoted values
    let parsedValue = value;
    if ((value.startsWith("'") && value.endsWith("'")) || 
        (value.startsWith('"') && value.endsWith('"'))) {
      parsedValue = value.slice(1, -1);
    }
    
    // Map keyword aliases
    switch (key) {
      case 'host':
      case 'hostaddr':
        config.host = parsedValue;
        break;
      case 'port':
        config.port = parseInt(parsedValue, 10);
        break;
      case 'dbname':
      case 'database':
        config.database = parsedValue;
        break;
      case 'user':
      case 'username':
        config.user = parsedValue;
        break;
      case 'password':
      case 'passwd':
        config.password = parsedValue;
        break;
      case 'sslmode':
        config.sslmode = parsedValue;
        break;
      case 'ssl':
        config.ssl = parsedValue === 'true' || parsedValue === '1';
        break;
      case 'application_name':
        config.application_name = parsedValue;
        break;
      case 'connect_timeout':
        config.connectionTimeoutMillis = parseInt(parsedValue, 10) * 1000;
        break;
      case 'keepalives':
        config.keepAlive = parsedValue === '1' || parsedValue === 'true';
        break;
      default:
        // Pass through other parameters
        config[key] = parsedValue;
    }
  }
  
  // Handle sslmode
  if (config.sslmode) {
    config.ssl = config.sslmode !== 'disable';
    if (config.sslmode === 'verify-full' || config.sslmode === 'verify-ca') {
      config.ssl = { rejectUnauthorized: config.sslmode === 'verify-full' };
    }
    delete config.sslmode;
  }
  
  return config;
}

function parseQueryString(queryString: string): Record<string, any> {
  const params: Record<string, any> = {};
  
  for (const pair of queryString.split('&')) {
    const eqIndex = pair.indexOf('=');
    if (eqIndex === -1) continue;
    
    const key = decodeURIComponent(pair.slice(0, eqIndex));
    const value = decodeURIComponent(pair.slice(eqIndex + 1));
    
    // Handle array parameters (e.g., param=1&param=2)
    if (params[key] !== undefined) {
      if (!Array.isArray(params[key])) {
        params[key] = [params[key]];
      }
      params[key].push(value);
    } else {
      params[key] = value;
    }
  }
  
  return params;
}

function tokenizeKeywordString(str: string): string[] {
  const tokens: string[] = [];
  let current = '';
  let inSingleQuote = false;
  let inDoubleQuote = false;
  let escaped = false;
  
  for (let i = 0; i < str.length; i++) {
    const char = str[i];
    
    if (escaped) {
      current += char;
      escaped = false;
      continue;
    }
    
    if (char === '\\') {
      escaped = true;
      continue;
    }
    
    if (char === "'" && !inDoubleQuote) {
      inSingleQuote = !inSingleQuote;
      current += char;
      continue;
    }
    
    if (char === '"' && !inSingleQuote) {
      inDoubleQuote = !inDoubleQuote;
      current += char;
      continue;
    }
    
    if (char === ' ' && !inSingleQuote && !inDoubleQuote) {
      if (current.trim()) {
        tokens.push(current.trim());
      }
      current = '';
      continue;
    }
    
    current += char;
  }
  
  if (current.trim()) {
    tokens.push(current.trim());
  }
  
  return tokens;
}