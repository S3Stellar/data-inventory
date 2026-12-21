import { Injectable, Logger, OnApplicationBootstrap } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { Consumer, EachMessagePayload } from 'kafkajs';
import { DataSource, EntityManager } from 'typeorm';
import { DataAsset } from '../assets/data-asset.entity';
import { AppConfig } from '../config/configuration';
import { KafkaService } from '../kafka/kafka.service';
import { OutboxService } from '../outbox/outbox.service';
import { PermanentScanError, PiiScanClient } from './pii-scan.client';
import { ProcessedMessage } from './processed-message.entity';
import { classify } from './sensitivity';

export interface DiscoveredEvent {
  assetId: string;
  source: string;
  uri: string;
  contentHash: string;
  content: string;
}

export const CONSUMER_NAME = 'classifier';

/**
 * Consumes `asset.discovered`, classifies the content with pii-scan and
 * records the result.
 *
 * Delivery is at-least-once (offsets are committed after the handler
 * resolves). Effectively-once processing comes from the idempotency ledger:
 * the processed_messages insert, the asset update and the `asset.classified`
 * outbox event commit in ONE transaction, so a duplicate delivery either finds
 * the ledger row and skips, or loses the insert race and rolls back.
 *
 * Transient failures are retried in-process with backoff; after
 * `maxAttempts`, or on a permanent error, the message is copied to the
 * dead-letter topic with the error in its headers and the asset is marked
 * failed, so one poison message never blocks its partition.
 */
@Injectable()
export class ClassifierConsumer implements OnApplicationBootstrap {
  private readonly log = new Logger(ClassifierConsumer.name);
  private consumer?: Consumer;
  private readonly cfg: AppConfig;

  constructor(
    private readonly ds: DataSource,
    private readonly kafka: KafkaService,
    private readonly outbox: OutboxService,
    private readonly scanner: PiiScanClient,
    config: ConfigService,
  ) {
    this.cfg = config.getOrThrow<AppConfig>('app');
  }

  async onApplicationBootstrap(): Promise<void> {
    if (!this.cfg.consumer.enabled) return;
    this.consumer = this.kafka.createConsumer();
    await this.consumer.connect();
    await this.consumer.subscribe({ topic: this.kafka.topics.discovered, fromBeginning: true });
    await this.consumer.run({ partitionsConsumedConcurrently: 3, eachMessage: (p) => this.onMessage(p) });
  }

  async onMessage({ message, heartbeat }: EachMessagePayload): Promise<void> {
    const messageId = message.headers?.['event-id']?.toString();
    if (!messageId || !message.value) {
      this.log.warn('dropping message without event-id or value');
      return;
    }
    const event = JSON.parse(message.value.toString()) as DiscoveredEvent;
    if (await this.alreadyProcessed(messageId)) return;

    const max = this.cfg.consumer.maxAttempts;
    for (let attempt = 1; ; attempt++) {
      try {
        const findings = await this.scanner.scan(event.content);
        await this.record(messageId, event, classify(findings));
        return;
      } catch (err) {
        const permanent = err instanceof PermanentScanError;
        if (permanent || attempt >= max) {
          await this.deadLetter(messageId, event, err as Error, attempt);
          return;
        }
        this.log.warn(`attempt ${attempt}/${max} for ${event.uri} failed: ${(err as Error).message}`);
        await heartbeat();
        await new Promise((r) => setTimeout(r, 250 * 2 ** (attempt - 1)));
      }
    }
  }

  private async alreadyProcessed(messageId: string): Promise<boolean> {
    return this.ds.getRepository(ProcessedMessage).exists({ where: { consumer: CONSUMER_NAME, messageId } });
  }

  /** Claims the message in the ledger; returns false if another delivery won. */
  private async claim(m: EntityManager, messageId: string): Promise<boolean> {
    const rows: unknown[] = await m.query(
      `INSERT INTO processed_messages (consumer, message_id) VALUES ($1, $2)
       ON CONFLICT DO NOTHING RETURNING message_id`,
      [CONSUMER_NAME, messageId],
    );
    return rows.length === 1;
  }

  private async record(messageId: string, event: DiscoveredEvent, c: ReturnType<typeof classify>): Promise<void> {
    await this.ds.transaction(async (m) => {
      if (!(await this.claim(m, messageId))) return;
      const asset = await m.findOne(DataAsset, { where: { id: event.assetId }, lock: { mode: 'pessimistic_write' } });
      // Content changed again after this event was emitted: a newer event will classify it.
      if (!asset || asset.contentHash !== event.contentHash) return;
      Object.assign(asset, {
        status: 'classified',
        sensitivity: c.sensitivity,
        findingsByType: c.findingsByType,
        sampleFindings: c.sampleFindings,
        lastError: null,
        classifiedAt: new Date(),
      });
      await m.save(asset);
      await this.outbox.enqueue(m, this.kafka.topics.classified, asset.id, {
        assetId: asset.id,
        source: asset.source,
        uri: asset.uri,
        sensitivity: c.sensitivity,
        findingsByType: c.findingsByType,
      });
    });
  }

  /**
   * Marks the asset failed and enqueues the dead-letter copy in the same
   * transaction, so the failure record and the DLQ message can never diverge.
   */
  private async deadLetter(messageId: string, event: DiscoveredEvent, err: Error, attempts: number) {
    this.log.error(`dead-lettering ${event.uri} after ${attempts} attempt(s): ${err.message}`);
    await this.ds.transaction(async (m) => {
      if (!(await this.claim(m, messageId))) return;
      await m.update(
        DataAsset,
        { id: event.assetId, contentHash: event.contentHash },
        { status: 'failed', lastError: err.message.slice(0, 1000) },
      );
      await this.outbox.enqueue(m, this.kafka.topics.dlq, event.assetId, {
        originalEventId: messageId,
        error: err.message.slice(0, 500),
        attempts,
        event: { ...event },
      });
    });
  }
}
