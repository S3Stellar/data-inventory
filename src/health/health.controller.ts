import { Controller, Get, ServiceUnavailableException } from '@nestjs/common';
import { DataSource } from 'typeorm';
import { KafkaService } from '../kafka/kafka.service';
import { OutboxRelay } from '../outbox/outbox.relay';

@Controller('health')
export class HealthController {
  constructor(
    private readonly ds: DataSource,
    private readonly kafka: KafkaService,
    private readonly relay: OutboxRelay,
  ) {}

  /** Liveness: the process is up. */
  @Get('live')
  live() {
    return { status: 'ok' };
  }

  /** Readiness: database and Kafka reachable; reports the outbox backlog. */
  @Get('ready')
  async ready() {
    const db = await this.ds.query('SELECT 1').then(() => true, () => false);
    const kafka = await this.kafka.ping();
    const outboxBacklog = db ? await this.relay.backlog() : null;
    const body = { status: db && kafka ? 'ok' : 'degraded', db, kafka, outboxBacklog };
    if (!db || !kafka) throw new ServiceUnavailableException(body);
    return body;
  }
}
