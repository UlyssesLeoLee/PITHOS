import { DMMF } from '@prisma/generator-helper';

export interface MigrationStep {
  sql: string;
  description: string;
}

export interface MigrationResult {
  steps: MigrationStep[];
  warnings: string[];
}

export class MigrationEngine {
  generateMigration(from: DMMF.Datamodel, to: DMMF.Datamodel): MigrationResult {
    const steps: MigrationStep[] = [];
    const warnings: string[] = [];
    
    // Compare models
    const fromModels = new Map(from.models.map(m => [m.name, m]));
    const toModels = new Map(to.models.map(m => [m.name, m]));
    
    // New models (CREATE TABLE)
    for (const [name, model] of toModels) {
      if (!fromModels.has(name)) {
        steps.push({
          sql: this.generateCreateTable(model),
          description: `Create table ${model.dbName || name}`,
        });
      }
    }
    
    // Deleted models (DROP TABLE)
    for (const [name, model] of fromModels) {
      if (!toModels.has(name)) {
        steps.push({
          sql: `DROP TABLE IF EXISTS "${model.dbName || name}" CASCADE;`,
          description: `Drop table ${model.dbName || name}`,
        });
      }
    }
    
    // Modified models
    for (const [name, toModel] of toModels) {
      const fromModel = fromModels.get(name);
      if (fromModel) {
        const modelSteps = this.diffModels(fromModel, toModel);
        steps.push(...modelSteps);
      }
    }
    
    // Enums
    const fromEnums = new Map(from.enums.map(e => [e.name, e]));
    const toEnums = new Map(to.enums.map(e => [e.name, e]));
    
    for (const [name, enumDef] of toEnums) {
      if (!fromEnums.has(name)) {
        steps.push({
          sql: this.generateCreateEnum(enumDef),
          description: `Create enum ${name}`,
        });
      } else {
        const fromEnum = fromEnums.get(name)!;
        const enumSteps = this.diffEnums(fromEnum, enumDef);
        steps.push(...enumSteps);
      }
    }
    
    for (const [name] of fromEnums) {
      if (!toEnums.has(name)) {
        steps.push({
          sql: `DROP TYPE "${name}" CASCADE;`,
          description: `Drop enum ${name}`,
        });
      }
    }
    
    return { steps, warnings };
  }
  
  private diffModels(from: DMMF.Model, to: DMMF.Model): MigrationStep[] {
    const steps: MigrationStep[] = [];
    const tableName = to.dbName || to.name;
    
    const fromFields = new Map(from.fields.map(f => [f.name, f]));
    const toFields = new Map(to.fields.map(f => [f.name, f]));
    
    // New fields (ADD COLUMN)
    for (const [name, field] of toFields) {
      if (!fromFields.has(name) && field.kind === 'scalar') {
        steps.push({
          sql: this.generateAddColumn(tableName, field),
          description: `Add column ${name} to ${tableName}`,
        });
      }
    }
    
    // Deleted fields (DROP COLUMN)
    for (const [name, field] of fromFields) {
      if (!toFields.has(name) && field.kind === 'scalar') {
        steps.push({
          sql: `ALTER TABLE "${tableName}" DROP COLUMN IF EXISTS "${name}" CASCADE;`,
          description: `Drop column ${name} from ${tableName}`,
        });
      }
    }
    
    // Modified fields
    for (const [name, toField] of toFields) {
      const fromField = fromFields.get(name);
      if (fromField && fromField.kind === 'scalar' && toField.kind === 'scalar') {
        const fieldSteps = this.diffFields(tableName, fromField, toField);
        steps.push(...fieldSteps);
      }
    }
    
    // Indexes
    const fromIndexes = new Map(from.indexes.map(i => [i.name, i]));
    const toIndexes = new Map(to.indexes.map(i => [i.name, i]));
    
    for (const [name, index] of toIndexes) {
      if (!fromIndexes.has(name)) {
        steps.push({
          sql: this.generateCreateIndex(tableName, index),
          description: `Create index ${name} on ${tableName}`,
        });
      }
    }
    
    for (const [name] of fromIndexes) {
      if (!toIndexes.has(name)) {
        steps.push({
          sql: `DROP INDEX IF EXISTS "${name}";`,
          description: `Drop index ${name}`,
        });
      }
    }
    
    // Unique constraints
    const fromUnique = new Map(from.uniqueIndexes.map(i => [i.name, i]));
    const toUnique = new Map(to.uniqueIndexes.map(i => [i.name, i]));
    
    for (const [name, index] of toUnique) {
      if (!fromUnique.has(name)) {
        steps.push({
          sql: this.generateUniqueConstraint(tableName, index),
          description: `Add unique constraint ${name} to ${tableName}`,
        });
      }
    }
    
    for (const [name] of fromUnique) {
      if (!toUnique.has(name)) {
        steps.push({
          sql: `ALTER TABLE "${tableName}" DROP CONSTRAINT IF EXISTS "${name}";`,
          description: `Drop unique constraint ${name} from ${tableName}`,
        });
      }
    }
    
    return steps;
  }
  
  private diffFields(tableName: string, from: DMMF.Field, to: DMMF.Field): MigrationStep[] {
    const steps: MigrationStep[] = [];
    
    // Type change
    if (from.type !== to.type || from.nativeType?.name !== to.nativeType?.name) {
      steps.push({
        sql: `ALTER TABLE "${tableName}" ALTER COLUMN "${to.name}" TYPE ${this.getPgType(to)} USING "${to.name}"::${this.getPgType(to)};`,
        description: `Change type of column ${to.name} in ${tableName}`,
      });
    }
    
    // Nullable change
    if (from.isRequired !== to.isRequired) {
      if (to.isRequired) {
        steps.push({
          sql: `ALTER TABLE "${tableName}" ALTER COLUMN "${to.name}" SET NOT NULL;`,
          description: `Set column ${to.name} NOT NULL in ${tableName}`,
        });
      } else {
        steps.push({
          sql: `ALTER TABLE "${tableName}" ALTER COLUMN "${to.name}" DROP NOT NULL;`,
          description: `Drop NOT NULL from column ${to.name} in ${tableName}`,
        });
      }
    }
    
    // Default change
    if (from.hasDefaultValue !== to.hasDefaultValue || from.default?.args[0] !== to.default?.args[0]) {
      if (to.hasDefaultValue) {
        steps.push({
          sql: `ALTER TABLE "${tableName}" ALTER COLUMN "${to.name}" SET DEFAULT ${to.default!.args[0]};`,
          description: `Set default for column ${to.name} in ${tableName}`,
        });
      } else {
        steps.push({
          sql: `ALTER TABLE "${tableName}" ALTER COLUMN "${to.name}" DROP DEFAULT;`,
          description: `Drop default for column ${to.name} in ${tableName}`,
        });
      }
    }
    
    return steps;
  }
  
  private diffEnums(from: DMMF.DatamodelEnum, to: DMMF.DatamodelEnum): MigrationStep[] {
    const steps: MigrationStep[] = [];
    const fromValues = new Set(from.values.map(v => v.name));
    const toValues = new Set(to.values.map(v => v.name));
    
    // New values
    for (const value of toValues) {
      if (!fromValues.has(value)) {
        steps.push({
          sql: `ALTER TYPE "${to.name}" ADD VALUE '${value}';`,
          description: `Add value ${value} to enum ${to.name}`,
        });
      }
    }
    
    // Note: Cannot remove enum values in PostgreSQL without recreating type
    // This would require a more complex migration
    
    return steps;
  }
  
  private generateCreateTable(model: DMMF.Model): string {
    const tableName = model.dbName || model.name;
    const columns: string[] = [];
    
    for (const field of model.fields) {
      if (field.kind === 'scalar') {
        let colDef = `"${field.name}" ${this.getPgType(field)}`;
        
        if (field.isId) {
          colDef += ' GENERATED BY DEFAULT AS IDENTITY';
        }
        
        if (!field.isRequired) {
          colDef += ' NULL';
        } else {
          colDef += ' NOT NULL';
        }
        
        if (field.hasDefaultValue && field.default) {
          colDef += ` DEFAULT ${field.default.args[0]}`;
        }
        
        columns.push(colDef);
      }
    }
    
    // Primary key
    if (model.primaryKey) {
      columns.push(`PRIMARY KEY (${model.primaryKey.fields.map(f => `"${f}"`).join(', ')})`);
    }
    
    // Unique constraints
    for (const unique of model.uniqueIndexes) {
      if (unique.fields.length > 1) {
        columns.push(`UNIQUE (${unique.fields.map(f => `"${f}"`).join(', ')})`);
      }
    }
    
    return `CREATE TABLE "${tableName}" (\n  ${columns.join(',\n  ')}\n);`;
  }
  
  private generateAddColumn(tableName: string, field: DMMF.Field): string {
    let colDef = `"${field.name}" ${this.getPgType(field)}`;
    
    if (!field.isRequired) {
      colDef += ' NULL';
    } else {
      colDef += ' NOT NULL';
    }
    
    if (field.hasDefaultValue && field.default) {
      colDef += ` DEFAULT ${field.default.args[0]}`;
    }
    
    return `ALTER TABLE "${tableName}" ADD COLUMN ${colDef};`;
  }
  
  private generateCreateIndex(tableName: string, index: DMMF.Index): string {
    const cols = index.fields.map(f => `"${f}"`).join(', ');
    const unique = index.unique ? 'UNIQUE ' : '';
    const using = index.type !== 'BTREE' ? ` USING ${index.type}` : '';
    
    return `CREATE ${unique}INDEX "${index.name}" ON "${tableName}"${using} (${cols});`;
  }
  
  private generateUniqueConstraint(tableName: string, index: DMMF.Index): string {
    const cols = index.fields.map(f => `"${f}"`).join(', ');
    return `ALTER TABLE "${tableName}" ADD CONSTRAINT "${index.name}" UNIQUE (${cols});`;
  }
  
  private generateCreateEnum(enumDef: DMMF.DatamodelEnum): string {
    const values = enumDef.values.map(v => `'${v.name}'`).join(', ');
    return `CREATE TYPE "${enumDef.name}" AS ENUM (${values});`;
  }
  
  private getPgType(field: DMMF.Field): string {
    const nativeType = field.nativeType?.name?.toLowerCase() || field.type.toLowerCase();
    
    const typeMap: Record<string, string> = {
      'string': 'TEXT',
      'int': 'INTEGER',
      'bigint': 'BIGINT',
      'float': 'DOUBLE PRECISION',
      'decimal': 'NUMERIC',
      'boolean': 'BOOLEAN',
      'datetime': 'TIMESTAMPTZ',
      'date': 'DATE',
      'time': 'TIME',
      'bytes': 'BYTEA',
      'json': 'JSONB',
      'uuid': 'UUID',
    };
    
    // Handle native type annotations
    if (field.nativeType?.args?.length > 0) {
      const args = field.nativeType.args.join(', ');
      return `${typeMap[nativeType] || 'TEXT'}(${args})`;
    }
    
    return typeMap[nativeType] || 'TEXT';
  }
}