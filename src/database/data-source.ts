import 'reflect-metadata';
import { DataSource, DataSourceOptions } from 'typeorm';
import { DataAsset } from '../assets/data-asset.entity';
import { OutboxEvent } from '../outbox/outbox-event.entity';
import { ProcessedMessage } from '../classification/processed-message.entity';
import { Init1766300000000 } from './migrations/1766300000000-Init';

export const entities = [DataAsset, OutboxEvent, ProcessedMessage];
export const migrations = [Init1766300000000];

/** Schema changes only through migrations; synchronize stays off. */
export const dataSourceOptions = (url: string): DataSourceOptions => ({
  type: 'postgres',
  url,
  entities,
  migrations,
  synchronize: false,
  migrationsRun: false,
  extra: { max: 20 },
});

/** Used by the TypeORM CLI: `npm run migration:run`. */
export default new DataSource(
  dataSourceOptions(process.env.DATABASE_URL ?? 'postgres://inventory:inventory@localhost:5432/inventory'),
);
