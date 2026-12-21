import { Injectable, Logger, OnApplicationBootstrap, OnApplicationShutdown } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { DataSource, IsNull } from 'typeorm';
import { AppConfig } from '../config/configuration';
import { KafkaService } from '../kafka/kafka.service';
import { OutboxEvent } from './outbox-event.entity';

/**
 * Polls the outbox and publishes unsent events to Kafka.
 *
 * Rows are claimed with SELECT ... FOR UPDATE SKIP LOCKED inside a
 * transaction, so several replicas can run the relay concurrently without
 * sending the same row twice; a crash before COMMIT just releases the rows for
 * the next poll (at-least-once). Each message carries the outbox id in an
 * `event-id` header, which consumers use for de-duplication.
 */
@Injectable()
export class OutboxRelay implements OnApplicationBootstrap, OnApplicationShutdown {
  private readonly log = new Logger(OutboxRelay.name);
  private timer?: NodeJS.Timeout;
  private running = false;
  private stopped = false;
  private readonly cfg: AppConfig['outbox'];

  constructor(
    private readonly ds: DataSource,
    private readonly kafka: KafkaService,
    config: ConfigService,
  ) {
    this.cfg = config.getOrThrow<AppConfig>('app').outbox;
  }

  onApplicationBootstrap(): void {
    this.timer = setInterval(() => void this.tick(), this.cfg.pollMs);
  }

  async onApplicationShutdown(): Promise<void> {
    this.stopped = true;
    if (this.timer) clearInterval(this.timer);
    while (this.running) await new Promise((r) => setTimeout(r, 20));
  }

  /** Publishes one batch. Returns the number of events sent. Public for tests. */
  async tick(): Promise<number> {
    if (this.running || this.stopped) return 0;
    this.running = true;
    try {
      return await this.ds.transaction(async (m) => {
        const rows = await m
          .getRepository(OutboxEvent)
          .createQueryBuilder('o')
          .where('o.published_at IS NULL')
          .orderBy('o.created_at', 'ASC')
          .limit(this.cfg.batchSize)
          .setLock('pessimistic_write')
          .setOnLocked('skip_locked')
          .getMany();
        if (rows.length === 0) return 0;

        const byTopic = new Map<string, OutboxEvent[]>();
        for (const r of rows) byTopic.set(r.topic, [...(byTopic.get(r.topic) ?? []), r]);
        for (const [topic, events] of byTopic) {
          await this.kafka.send(
            topic,
            events.map((e) => ({
              key: e.messageKey,
              value: JSON.stringify(e.payload),
              headers: { 'event-id': e.id, 'content-type': 'application/json' },
            })),
          );
        }
        await m.getRepository(OutboxEvent).update(
          rows.map((r) => r.id),
          { publishedAt: new Date() },
        );
        return rows.length;
      });
    } catch (err) {
      this.log.warn(`publish failed, will retry: ${(err as Error).message}`);
      return 0;
    } finally {
      this.running = false;
    }
  }

  /** Number of events waiting to be published (exposed on /health). */
  backlog(): Promise<number> {
    return this.ds.getRepository(OutboxEvent).count({ where: { publishedAt: IsNull() } });
  }
}
