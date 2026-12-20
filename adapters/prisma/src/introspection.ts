import { Client } from 'pg';
import { DMMF } from '@prisma/generator-helper';

export interface IntrospectionResult {
  datamodel: DMMF.Datamodel;
  warnings: string[];
}

export class IntrospectionEngine {
  async introspect(connectionString: string): Promise<IntrospectionResult> {
    const client = new Client({ connectionString });
    
    try {
      await client.connect();
      
      // Get tables
      const tables = await this.getTables(client);
      
      // Get columns for each table
      const models: DMMF.Model[] = [];
      for (const table of tables) {
        const columns = await this.getColumns(client, table.schema, table.name);
        const indexes = await this.getIndexes(client, table.schema, table.name);
        const foreignKeys = await this.getForeignKeys(client, table.schema, table.name);
        const primaryKeys = await this.getPrimaryKeys(client, table.schema, table.name);
        
        const model = this.buildModel(table.name, columns, indexes, foreignKeys, primaryKeys);
        models.push(model);
      }
      
      // Get enums
      const enums = await this.getEnums(client);
      
      return {
        datamodel: {
          models,
          enums,
          types: [],
        },
        warnings: [],
      };
    } finally {
      await client.end();
    }
  }

  private async getTables(client: Client): Promise<Array<{ schema: string; name: string }>> {
    const result = await client.query(`
      SELECT table_schema, table_name
      FROM information_schema.tables
      WHERE table_type = 'BASE TABLE'
        AND table_schema NOT IN ('pg_catalog', 'information_schema', 'pg_toast')
      ORDER BY table_schema, table_name
    `);
    
    return result.rows.map(row => ({
      schema: row.table_schema,
      name: row.table_name,
    }));
  }

  private async getColumns(
    client: Client,
    schema: string,
    tableName: string
  ): Promise<Array<{
    name: string;
    type: string;
    isNullable: boolean;
    defaultValue: string | null;
    isIdentity: boolean;
    isGenerated: boolean;
    identityGeneration: string | null;
    comment: string | null;
  }>> {
    const result = await client.query(`
      SELECT 
        column_name,
        data_type,
        is_nullable,
        column_default,
        is_identity,
        identity_generation,
        col_description(format('%s.%s', table_schema, table_name)::regclass, ordinal_position) as comment
      FROM information_schema.columns
      WHERE table_schema = $1 AND table_name = $2
      ORDER BY ordinal_position
    `, [schema, tableName]);
    
    return result.rows.map(row => ({
      name: row.column_name,
      type: row.data_type,
      isNullable: row.is_nullable === 'YES',
      defaultValue: row.column_default,
      isIdentity: row.is_identity === 'YES',
      isGenerated: row.identity_generation !== null,
      identityGeneration: row.identity_generation,
      comment: row.comment,
    }));
  }

  private async getIndexes(
    client: Client,
    schema: string,
    tableName: string
  ): Promise<Array<{
    name: string;
    columns: string[];
    unique: boolean;
    type: string;
  }>> {
    const result = await client.query(`
      SELECT 
        i.relname as index_name,
        array_agg(a.attname ORDER BY a.attnum) as columns,
        ix.indisunique as unique,
        am.amname as type
      FROM pg_class t
      JOIN pg_namespace n ON n.oid = t.relnamespace
      JOIN pg_index ix ON ix.indrelid = t.oid
      JOIN pg_class i ON i.oid = ix.indexrelid
      JOIN pg_am am ON am.oid = i.relam
      JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = ANY(ix.indkey)
      WHERE n.nspname = $1
        AND t.relname = $2
        AND t.relkind = 'r'
        AND NOT ix.indisprimary
      GROUP BY i.relname, ix.indisunique, am.amname
      ORDER BY i.relname
    `, [schema, tableName]);
    
    return result.rows.map(row => ({
      name: row.index_name,
      columns: row.columns,
      unique: row.unique,
      type: row.type.toUpperCase(),
    }));
  }

  private async getForeignKeys(
    client: Client,
    schema: string,
    tableName: string
  ): Promise<Array<{
    name: string;
    columns: string[];
    referencedSchema: string;
    referencedTable: string;
    referencedColumns: string[];
    onUpdate: string;
    onDelete: string;
  }>> {
    const result = await client.query(`
      SELECT 
        tc.constraint_name,
        kcu.column_name,
        ccu.table_schema as referenced_schema,
        ccu.table_name as referenced_table,
        ccu.column_name as referenced_column,
        rc.update_rule,
        rc.delete_rule
      FROM information_schema.table_constraints tc
      JOIN information_schema.key_column_usage kcu
        ON tc.constraint_name = kcu.constraint_name
        AND tc.table_schema = kcu.table_schema
      JOIN information_schema.constraint_column_usage ccu
        ON tc.constraint_name = ccu.constraint_name
        AND tc.table_schema = ccu.table_schema
      JOIN information_schema.referential_constraints rc
        ON tc.constraint_name = rc.constraint_name
        AND tc.table_schema = rc.constraint_schema
      WHERE tc.table_schema = $1
        AND tc.table_name = $2
        AND tc.constraint_type = 'FOREIGN KEY'
      ORDER BY tc.constraint_name, kcu.ordinal_position
    `, [schema, tableName]);
    
    const fks = new Map<string, any>();
    for (const row of result.rows) {
      if (!fks.has(row.constraint_name)) {
        fks.set(row.constraint_name, {
          name: row.constraint_name,
          columns: [],
          referencedSchema: row.referenced_schema,
          referencedTable: row.referenced_table,
          referencedColumns: [],
          onUpdate: row.update_rule,
          onDelete: row.delete_rule,
        });
      }
      fks.get(row.constraint_name).columns.push(row.column_name);
      fks.get(row.constraint_name).referencedColumns.push(row.referenced_column);
    }
    
    return Array.from(fks.values());
  }

  private async getPrimaryKeys(
    client: Client,
    schema: string,
    tableName: string
  ): Promise<string[]> {
    const result = await client.query(`
      SELECT kcu.column_name
      FROM information_schema.table_constraints tc
      JOIN information_schema.key_column_usage kcu
        ON tc.constraint_name = kcu.constraint_name
        AND tc.table_schema = kcu.table_schema
      WHERE tc.table_schema = $1
        AND tc.table_name = $2
        AND tc.constraint_type = 'PRIMARY KEY'
      ORDER BY kcu.ordinal_position
    `, [schema, tableName]);
    
    return result.rows.map(row => row.column_name);
  }

  private async getEnums(client: Client): Promise<DMMF.DatamodelEnum[]> {
    const result = await client.query(`
      SELECT t.typname as enum_name, e.enumlabel as enum_value
      FROM pg_type t
      JOIN pg_enum e ON e.enumtypid = t.oid
      JOIN pg_namespace n ON n.oid = t.typnamespace
      WHERE n.nspname NOT IN ('pg_catalog', 'information_schema')
      ORDER BY t.typname, e.enumsortorder
    `);
    
    const enums = new Map<string, DMMF.DatamodelEnum>();
    for (const row of result.rows) {
      if (!enums.has(row.enum_name)) {
        enums.set(row.enum_name, {
          name: row.enum_name,
          values: [],
          dbName: null,
        });
      }
      enums.get(row.enum_name)!.values.push({ name: row.enum_value, dbName: null });
    }
    
    return Array.from(enums.values());
  }

  private buildModel(
    name: string,
    columns: any[],
    indexes: any[],
    foreignKeys: any[],
    primaryKeys: string[]
  ): DMMF.Model {
    const fields: DMMF.Field[] = columns.map(col => ({
      name: col.name,
      kind: 'scalar',
      isList: false,
      isRequired: !col.isNullable,
      isUnique: false, // Will be set from indexes
      isId: primaryKeys.includes(col.name),
      isGenerated: col.isIdentity,
      isUpdatedAt: false,
      type: this.mapPgTypeToPrisma(col.type),
      nativeType: {
        name: col.type,
        args: [],
      },
      default: col.defaultValue ? { name: 'dbgenerated', args: [col.defaultValue] } : null,
      hasDefaultValue: !!col.defaultValue,
      relationName: null,
      relationFromFields: [],
      relationToFields: [],
      relationOnDelete: null,
      documentation: col.comment,
    }));
    
    // Mark unique fields from unique indexes
    for (const index of indexes) {
      if (index.unique && index.columns.length === 1) {
        const field = fields.find(f => f.name === index.columns[0]);
        if (field) field.isUnique = true;
      }
    }
    
    // Add relation fields from foreign keys
    for (const fk of foreignKeys) {
      const field = fields.find(f => f.name === fk.columns[0]);
      if (field) {
        field.kind = 'object';
        field.isRequired = !field.isNullable; // FK columns are typically required
        field.type = fk.referencedTable; // Model name
        field.relationName = fk.name;
        field.relationFromFields = fk.columns;
        field.relationToFields = fk.referencedColumns;
        field.relationOnDelete = fk.onDelete.toLowerCase();
      }
    }
    
    // Composite unique indexes
    const uniqueIndexes = indexes
      .filter(i => i.unique)
      .map(i => ({
        name: i.name,
        fields: i.columns,
        source: 'index' as const,
      }));
    
    // Composite primary keys
    const idFields = primaryKeys.length > 1 ? primaryKeys : [];
    
    return {
      name: this.toPascalCase(name),
      dbName: name,
      fields,
      uniqueIndexes,
      uniqueFields: primaryKeys.length === 1 ? primaryKeys : [],
      primaryKey: primaryKeys.length > 0 ? {
        name: 'pk',
        fields: primaryKeys,
        source: 'primary_key' as const,
      } : null,
      indexes: indexes.map(i => ({
        name: i.name,
        fields: i.columns,
        unique: i.unique,
        type: i.type,
        dbName: i.name,
      })),
      isGenerated: false,
      documentation: null,
    };
  }

  private mapPgTypeToPrisma(pgType: string): string {
    const typeMap: Record<string, string> = {
      'boolean': 'Boolean',
      'smallint': 'Int',
      'integer': 'Int',
      'bigint': 'BigInt',
      'real': 'Float',
      'double precision': 'Float',
      'numeric': 'Decimal',
      'decimal': 'Decimal',
      'character varying': 'String',
      'varchar': 'String',
      'character': 'String',
      'text': 'String',
      'bytea': 'Bytes',
      'date': 'DateTime',
      'time without time zone': 'DateTime',
      'time with time zone': 'DateTime',
      'timestamp without time zone': 'DateTime',
      'timestamp with time zone': 'DateTime',
      'uuid': 'String', // Will add @db.Uuid
      'json': 'Json',
      'jsonb': 'Json',
      'ARRAY': 'Unsupported', // Handled specially
    };
    
    return typeMap[pgType.toLowerCase()] || 'Unsupported';
  }

  private toPascalCase(str: string): string {
    return str
      .split('_')
      .map(part => part.charAt(0).toUpperCase() + part.slice(1).toLowerCase())
      .join('');
  }
}