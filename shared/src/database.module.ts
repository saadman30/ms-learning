import {
  DynamicModule,
  Global,
  Logger,
  Module,
  OnModuleDestroy,
} from '@nestjs/common';
import { Pool } from 'pg';

export const PG_POOL = 'PG_POOL';

@Global()
@Module({})
export class DatabaseModule {
  private static pool: Pool;

  static forRoot(): DynamicModule {
    return {
      module: DatabaseModule,
      providers: [
        {
          provide: PG_POOL,
          useFactory: async () => {
            const logger = new Logger('DatabaseModule');
            const pool = new Pool({
              host: process.env.DATABASE_HOST || 'localhost',
              port: parseInt(process.env.DATABASE_PORT || '5432', 10),
              user: process.env.DATABASE_USER || 'postgres',
              password: process.env.DATABASE_PASSWORD || 'postgres',
              database: process.env.DATABASE_NAME || 'postgres',
              max: 20,
            });

            for (let attempt = 1; attempt <= 30; attempt++) {
              try {
                await pool.query('SELECT 1');
                logger.log('PostgreSQL pool ready');
                DatabaseModule.pool = pool;
                return pool;
              } catch (err) {
                logger.warn(
                  `DB connect ${attempt}/30: ${(err as Error).message}`,
                );
                if (attempt === 30) throw err;
                await new Promise((r) => setTimeout(r, 2000));
              }
            }
            return pool;
          },
        },
      ],
      exports: [PG_POOL],
    };
  }

  static getPool(): Pool {
    return DatabaseModule.pool;
  }
}

@Module({})
export class DatabaseShutdownModule implements OnModuleDestroy {
  async onModuleDestroy() {
    if (DatabaseModule.getPool()) {
      await DatabaseModule.getPool().end();
    }
  }
}
