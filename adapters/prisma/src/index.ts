import { Generator, GeneratorOptions, GenerateOptions, DMMF } from '@prisma/generator-helper';
import { IntrospectionEngine } from './introspection';
import { MigrationEngine } from './migration';
import { TypeMapper } from './type_mapping';
import { ClientGenerator } from './client_generator';

export class PolydbGenerator extends Generator {
  private introspectionEngine: IntrospectionEngine;
  private migrationEngine: MigrationEngine;
  private typeMapper: TypeMapper;
  private clientGenerator: ClientGenerator;

  constructor() {
    super();
    this.introspectionEngine = new IntrospectionEngine();
    this.migrationEngine = new MigrationEngine();
    this.typeMapper = new TypeMapper();
    this.clientGenerator = new ClientGenerator();
  }

  getProviderName(): string {
    return 'polydb';
  }

  async generate(options: GenerateOptions): Promise<void> {
    const { datamodel, schema, generator } = options;
    
    // 1. Process data model
    const processedModel = this.processDataModel(datamodel);
    
    // 2. Generate Prisma Client
    const clientOutput = await this.clientGenerator.generate({
      datamodel: processedModel,
      schema,
      generator,
      outputDir: generator.output?.value || './node_modules/@prisma/client',
    });
    
    // 3. Write generated files
    for (const file of clientOutput.files) {
      await this.writeFile(file.path, file.content);
    }
    
    // 4. Generate runtime helpers
    await this.writeRuntimeFiles(generator.output?.value || './node_modules/@prisma/client');
  }

  private processDataModel(datamodel: DMMF.Datamodel): DMMF.Datamodel {
    // Apply PolyDB-specific transformations
    // - Map unsupported types to supported equivalents
    // - Add PolyDB-specific attributes
    return this.typeMapper.transformDatamodel(datamodel);
  }

  private async writeRuntimeFiles(outputDir: string): Promise<void> {
    const runtimeContent = this.clientGenerator.generateRuntime();
    await this.writeFile(`${outputDir}/polydb-runtime.ts`, runtimeContent);
  }

  // Introspection methods for `prisma db pull`
  async introspect(connectionString: string): Promise<DMMF.Datamodel> {
    return this.introspectionEngine.introspect(connectionString);
  }

  // Migration methods for `prisma migrate dev`
  async generateMigration(
    from: DMMF.Datamodel,
    to: DMMF.Datamodel
  ): Promise<string> {
    return this.migrationEngine.generateMigration(from, to);
  }
}

// CLI entry point
if (require.main === module) {
  const generator = new PolydbGenerator();
  generator.generate({
    datamodel: { models: [], enums: [], types: [] },
    schema: { datasources: [], generators: [] },
    generator: { name: 'polydb', provider: 'polydb', output: { value: './node_modules/@prisma/client' }, config: {}, binaryTargets: [] },
  }).catch(console.error);
}

export default PolydbGenerator;