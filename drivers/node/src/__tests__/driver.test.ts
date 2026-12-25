/**
 * Tests for PolyDB Node.js driver
 */

import { parseConnectionString } from '../utils/parseConnectionString';
import { escapeIdentifier, escapeLiteral, formatQuery, splitStatements } from '../utils/escape';
import { typeOverrides, types } from '../types/typeOverrides';
import { Client, Pool } from '../client';

// Mock socket for testing
class MockSocket {
  public onData: ((data: Buffer) => void) | null = null;
  public onError: ((err: Error) => void) | null = null;
  public onClose: ((hadError: boolean) => void) | null = null;
  public onConnect: (() => void) | null = null;
  public onDrain: (() => void) | null = null;
  public destroyed = false;
  public written: Buffer[] = [];
  
  write(data: Buffer): boolean {
    this.written.push(data);
    return true;
  }
  
  end(): void {
    this.destroyed = true;
    if (this.onClose) this.onClose(false);
  }
  
  destroy(): void {
    this.destroyed = true;
    if (this.onClose) this.onClose(true);
  }
  
  setTimeout(ms: number, callback: () => void): this {
    setTimeout(callback, ms);
    return this;
  }
  
  setKeepAlive(enable: boolean, delay: number): this {
    return this;
  }
  
  connect(opts: any): void {
    setTimeout(() => {
      if (this.onConnect) this.onConnect();
    }, 0);
  }
  
  on(event: string, listener: Function): this {
    switch (event) {
      case 'data': this.onData = listener as (data: Buffer) => void; break;
      case 'error': this.onError = listener as (err: Error) => void; break;
      case 'close': this.onClose = listener as (hadError: boolean) => void; break;
      case 'connect': this.onConnect = listener as () => void; break;
      case 'drain': this.onDrain = listener as () => void; break;
    }
    return this;
  }
  
  once(event: string, listener: Function): this {
    return this.on(event, listener);
  }
  
  off(event: string, listener: Function): this {
    return this;
  }
  
  emit(event: string, ...args: any[]): boolean {
    switch (event) {
      case 'data': if (this.onData) this.onData(args[0]); break;
      case 'error': if (this.onError) this.onError(args[0]); break;
      case 'close': if (this.onClose) this.onClose(args[0]); break;
      case 'connect': if (this.onConnect) this.onConnect(); break;
      case 'drain': if (this.onDrain) this.onDrain(); break;
    }
    return true;
  }
}

describe('parseConnectionString', () => {
  test('parses URL format with all components', () => {
    const result = parseConnectionString(
      'postgres://user:pass@localhost:5432/mydb?sslmode=require&application_name=test'
    );
    expect(result.user).toBe('user');
    expect(result.password).toBe('pass');
    expect(result.host).toBe('localhost');
    expect(result.port).toBe(5432);
    expect(result.database).toBe('mydb');
    expect(result.ssl).toEqual({ rejectUnauthorized: true });
    expect(result.application_name).toBe('test');
  });
  
  test('parses URL format with special characters', () => {
    const result = parseConnectionString(
      'postgres://user%40domain:pass%23word@localhost:5432/mydb'
    );
    expect(result.user).toBe('user@domain');
    expect(result.password).toBe('pass#word');
  });
  
  test('parses keyword=value format', () => {
    const result = parseConnectionString(
      'host=localhost port=5432 user=postgres password=secret dbname=mydb sslmode=require'
    );
    expect(result.host).toBe('localhost');
    expect(result.port).toBe(5432);
    expect(result.user).toBe('postgres');
    expect(result.password).toBe('secret');
    expect(result.database).toBe('mydb');
    expect(result.ssl).toEqual({ rejectUnauthorized: true });
  });
  
  test('parses keyword=value with quoted values', () => {
    const result = parseConnectionString(
      "host=localhost user='user name' password='pass word'"
    );
    expect(result.user).toBe('user name');
    expect(result.password).toBe('pass word');
  });
  
  test('handles sslmode=disable', () => {
    const result = parseConnectionString('postgres://user:pass@localhost/db?sslmode=disable');
    expect(result.ssl).toBe(false);
  });
  
  test('handles sslmode=prefer', () => {
    const result = parseConnectionString('postgres://user:pass@localhost/db?sslmode=prefer');
    expect(result.ssl).toBe(true);
  });
});

describe('escape utilities', () => {
  test('escapeIdentifier', () => {
    expect(escapeIdentifier('users')).toBe('"users"');
    expect(escapeIdentifier('user name')).toBe('"user name"');
    expect(escapeIdentifier('"quoted"')).toBe('"quoted"');
    expect(escapeIdentifier('table"name')).toBe('"table""name"');
  });
  
  test('escapeLiteral', () => {
    expect(escapeLiteral(null)).toBe('NULL');
    expect(escapeLiteral(undefined)).toBe('NULL');
    expect(escapeLiteral("hello")).toBe("'hello'");
    expect(escapeLiteral("it's")).toBe("'it''s'");
    expect(escapeLiteral(42)).toBe('42');
    expect(escapeLiteral(3.14)).toBe('3.14');
    expect(escapeLiteral(true)).toBe('TRUE');
    expect(escapeLiteral(false)).toBe('FALSE');
    expect(escapeLiteral(new Date('2024-01-01'))).toBe("'2024-01-01T00:00:00.000Z'");
    expect(escapeLiteral([1, 2, 3])).toBe('ARRAY[1, 2, 3]');
  });
  
  test('formatQuery', () => {
    expect(formatQuery('SELECT * FROM users WHERE id = $1', [42]))
      .toBe('SELECT * FROM users WHERE id = 42');
    expect(formatQuery('SELECT * FROM users WHERE name = $1', ["John's"]))
      .toBe("SELECT * FROM users WHERE name = 'John''s'");
  });
  
  test('splitStatements', () => {
    const sql = 'SELECT 1; SELECT 2; SELECT 3';
    const statements = splitStatements(sql);
    expect(statements).toHaveLength(3);
    expect(statements[0]).toBe('SELECT 1;');
    expect(statements[1]).toBe('SELECT 2;');
    expect(statements[2]).toBe('SELECT 3');
  });
  
  test('splitStatements handles quotes', () => {
    const sql = "SELECT 'hello; world'; SELECT 2;";
    const statements = splitStatements(sql);
    expect(statements).toHaveLength(2);
    expect(statements[0]).toBe("SELECT 'hello; world';");
    expect(statements[1]).toBe('SELECT 2;');
  });
});

describe('typeOverrides', () => {
  test('registers default parsers', () => {
    expect(typeOverrides.getTypeParser(types.INT4, 'text')).toBeDefined();
    expect(typeOverrides.getTypeParser(types.BOOL, 'text')).toBeDefined();
    expect(typeOverrides.getTypeParser(types.JSON, 'text')).toBeDefined();
    expect(typeOverrides.getTypeParser(types.TEXT, 'text')).toBeDefined();
  });
  
  test('parses integers', () => {
    const parser = typeOverrides.getTypeParser(types.INT4, 'text')!;
    expect(parser('42')).toBe(42);
    expect(parser('-1')).toBe(-1);
    expect(parser('0')).toBe(0);
    expect(parser(null)).toBeNull();
  });
  
  test('parses floats', () => {
    const parser = typeOverrides.getTypeParser(types.FLOAT8, 'text')!;
    expect(parser('3.14')).toBe(3.14);
    expect(parser('-1.5')).toBe(-1.5);
  });
  
  test('parses booleans', () => {
    const parser = typeOverrides.getTypeParser(types.BOOL, 'text')!;
    expect(parser('t')).toBe(true);
    expect(parser('f')).toBe(false);
  });
  
  test('parses JSON', () => {
    const parser = typeOverrides.getTypeParser(types.JSON, 'text')!;
    expect(parser('{"a": 1}')).toEqual({ a: 1 });
    expect(parser('[1, 2, 3]')).toEqual([1, 2, 3]);
    expect(parser('null')).toBeNull();
  });
  
  test('custom parser registration', () => {
    typeOverrides.setTypeParser(9999, 'text', (v) => `custom:${v}`);
    const parser = typeOverrides.getTypeParser(9999, 'text')!;
    expect(parser('test')).toBe('custom:test');
    
    // Cleanup
    typeOverrides.removeTypeParser(9999, 'text');
    expect(typeOverrides.getTypeParser(9999, 'text')).toBeUndefined();
  });
});

describe('Client', () => {
  test('creates client with default config', () => {
    const client = new Client();
    expect(client.config.host).toBe('localhost');
    expect(client.config.port).toBe(5432);
    expect(client.config.database).toBe('postgres');
    expect(client.config.user).toBe('postgres');
  });
  
  test('creates client with custom config', () => {
    const client = new Client({
      host: 'custom-host',
      port: 5433,
      database: 'customdb',
      user: 'customuser',
      password: 'custompass',
    });
    expect(client.config.host).toBe('custom-host');
    expect(client.config.port).toBe(5433);
    expect(client.config.database).toBe('customdb');
    expect(client.config.user).toBe('customuser');
    expect(client.config.password).toBe('custompass');
  });
});

describe('Pool', () => {
  test('creates pool with default config', () => {
    const pool = new Pool();
    expect(pool.config.max).toBe(20);
    expect(pool.config.min).toBe(0);
    pool.end();
  });
  
  test('creates pool with custom config', () => {
    const pool = new Pool({
      max: 10,
      min: 2,
      host: 'pool-host',
    });
    expect(pool.config.max).toBe(10);
    expect(pool.config.min).toBe(2);
    expect(pool.config.host).toBe('pool-host');
    pool.end();
  });
});