import { DMMF } from '@prisma/generator-helper';

export class TypeMapper {
  // Prisma scalar type -> PolyDB/PostgreSQL type mapping
  private static readonly PRISMA_TO_POLYDB: Record<string, string> = {
    'String': 'TEXT',
    'Boolean': 'BOOLEAN',
    'Int': 'INTEGER',
    'BigInt': 'BIGINT',
    'Float': 'DOUBLE PRECISION',
    'Decimal': 'NUMERIC',
    'DateTime': 'TIMESTAMPTZ',
    'Json': 'JSONB',
    'Bytes': 'BYTEA',
    'Uuid': 'UUID',
  };

  // Prisma scalar type -> Prisma native type attributes
  private static readonly NATIVE_TYPE_ATTRIBUTES: Record<string, string[]> = {
    'String': ['@db.Text', '@db.VarChar(n)', '@db.Char(n)'],
    'Int': ['@db.SmallInt', '@db.Integer', '@db.BigInt'],
    'BigInt': ['@db.BigInt'],
    'Float': ['@db.Real', '@db.DoublePrecision'],
    'Decimal': ['@db.Decimal(p, s)'],
    'DateTime': ['@db.Date', '@db.Time', '@db.Timestamp', '@db.Timestamptz'],
    'Json': ['@db.Json', '@db.JsonB'],
    'Bytes': ['@db.ByteA'],
    'Uuid': ['@db.Uuid'],
  };

  transformDatamodel(datamodel: DMMF.Datamodel): DMMF.Datamodel {
    const models = datamodel.models.map(model => this.transformModel(model));
    const enums = datamodel.enums.map(enumDef => this.transformEnum(enumDef));
    
    return {
      models,
      enums,
      types: datamodel.types,
    };
  }

  private transformModel(model: DMMF.Model): DMMF.Model {
    const fields = model.fields.map(field => this.transformField(field, model));
    
    return {
      ...model,
      fields,
    };
  }

  private transformField(field: DMMF.Field, model: DMMF.Model): DMMF.Field {
    if (field.kind !== 'scalar') {
      return field;
    }

    // Determine native type attribute
    let nativeType = field.nativeType;
    
    if (!nativeType) {
      // Infer native type from field type and attributes
      nativeType = this.inferNativeType(field);
    }

    // Add PolyDB-specific native type info
    const polyDbNativeType = this.getPolyDbNativeType(field, nativeType);

    return {
      ...field,
      nativeType: polyDbNativeType,
    };
  }

  private inferNativeType(field: DMMF.Field): { name: string; args: string[] } | null {
    // Check for explicit @db attributes in documentation or other metadata
    // For now, return default mapping
    const defaultNativeTypes: Record<string, string> = {
      'String': 'Text',
      'Int': 'Integer',
      'BigInt': 'BigInt',
      'Float': 'DoublePrecision',
      'Decimal': 'Decimal',
      'Boolean': 'Boolean',
      'DateTime': 'Timestamptz',
      'Json': 'JsonB',
      'Bytes': 'ByteA',
      'Uuid': 'Uuid',
    };

    const defaultType = defaultNativeTypes[field.type];
    if (defaultType) {
      return { name: defaultType, args: [] };
    }
    return null;
  }

  private getPolyDbNativeType(
    field: DMMF.Field,
    nativeType: { name: string; args: string[] } | null
  ): { name: string; args: string[] } | null {
    if (!nativeType) return null;

    // Map Prisma native types to PolyDB/PostgreSQL equivalents
    const nativeTypeMap: Record<string, { name: string; args: string[] }> = {
      // String types
      'Text': { name: 'text', args: [] },
      'VarChar': { name: 'varchar', args: nativeType.args },
      'Char': { name: 'char', args: nativeType.args },
      
      // Integer types
      'SmallInt': { name: 'smallint', args: [] },
      'Integer': { name: 'integer', args: [] },
      'BigInt': { name: 'bigint', args: [] },
      
      // Float types
      'Real': { name: 'real', args: [] },
      'DoublePrecision': { name: 'double precision', args: [] },
      
      // Decimal
      'Decimal': { name: 'numeric', args: nativeType.args.length > 0 ? nativeType.args : ['10', '2'] },
      
      // Boolean
      'Boolean': { name: 'boolean', args: [] },
      
      // Date/Time types
      'Date': { name: 'date', args: [] },
      'Time': { name: 'time', args: [] },
      'Timestamp': { name: 'timestamp', args: [] },
      'Timestamptz': { name: 'timestamptz', args: [] },
      
      // JSON
      'Json': { name: 'json', args: [] },
      'JsonB': { name: 'jsonb', args: [] },
      
      // Binary
      'ByteA': { name: 'bytea', args: [] },
      
      // UUID
      'Uuid': { name: 'uuid', args: [] },
    };

    return nativeTypeMap[nativeType.name] || nativeType;
  }

  private transformEnum(enumDef: DMMF.DatamodelEnum): DMMF.DatamodelEnum {
    // Enums in PolyDB are implemented as CHECK constraints or native ENUM types
    // For now, keep as-is
    return enumDef;
  }

  // Get PolyDB type for a Prisma scalar type
  static getPolyDbType(prismaType: string): string {
    return this.PRISMA_TO_POLYDB[prismaType] || 'TEXT';
  }

  // Get available native type attributes for a Prisma scalar type
  static getNativeTypeAttributes(prismaType: string): string[] {
    return this.NATIVE_TYPE_ATTRIBUTES[prismaType] || [];
  }

  // Validate if a native type is supported for a Prisma scalar type
  static isValidNativeType(prismaType: string, nativeType: string): boolean {
    const validTypes = this.NATIVE_TYPE_ATTRIBUTES[prismaType];
    if (!validTypes) return false;
    
    const baseNativeType = nativeType.replace(/^@db\./, '');
    return validTypes.some(v => v.replace('@db.', '') === baseNativeType || v.startsWith(baseNativeType));
  }
}