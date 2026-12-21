import { Module } from '@nestjs/common';
import { ConfigModule, ConfigService } from '@nestjs/config';
import { TypeOrmModule } from '@nestjs/typeorm';
import { AssetsController } from './assets/assets.controller';
import { AssetsService } from './assets/assets.service';
import { ClassifierConsumer } from './classification/classifier.consumer';
import { PiiScanClient } from './classification/pii-scan.client';
import { AppConfig, configuration } from './config/configuration';
import { dataSourceOptions } from './database/data-source';
import { HealthController } from './health/health.controller';
import { KafkaService } from './kafka/kafka.service';
import { OutboxRelay } from './outbox/outbox.relay';
import { OutboxService } from './outbox/outbox.service';

@Module({
  imports: [
    ConfigModule.forRoot({ isGlobal: true, load: [configuration] }),
    TypeOrmModule.forRootAsync({
      inject: [ConfigService],
      useFactory: (config: ConfigService) => ({
        ...dataSourceOptions(config.getOrThrow<AppConfig>('app').databaseUrl),
        // Apply pending migrations on start-up. With several replicas you would
        // run `npm run migration:run` as a deploy step instead.
        migrationsRun: process.env.MIGRATIONS_RUN !== 'false',
      }),
    }),
  ],
  controllers: [AssetsController, HealthController],
  providers: [KafkaService, OutboxService, OutboxRelay, PiiScanClient, ClassifierConsumer, AssetsService],
})
export class AppModule {}
