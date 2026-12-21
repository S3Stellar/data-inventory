import { Injectable, Logger, OnApplicationShutdown, OnModuleInit } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { Admin, Consumer, Kafka, logLevel, Message, Producer } from 'kafkajs';
import { AppConfig } from '../config/configuration';

/**
 * Owns the Kafka client: one idempotent producer for the whole app, topic
 * provisioning on start-up, consumer creation and orderly shutdown.
 */
@Injectable()
export class KafkaService implements OnModuleInit, OnApplicationShutdown {
  private readonly log = new Logger(KafkaService.name);
  private readonly kafka: Kafka;
  private readonly cfg: AppConfig['kafka'];
  private producer: Producer;
  private admin: Admin;
  private readonly consumers: Consumer[] = [];

  constructor(config: ConfigService) {
    this.cfg = config.getOrThrow<AppConfig>('app').kafka;
    this.kafka = new Kafka({
      clientId: this.cfg.clientId,
      brokers: this.cfg.brokers,
      logLevel: logLevel.WARN,
      retry: { initialRetryTime: 300, retries: 8 },
    });
  }

  async onModuleInit(): Promise<void> {
    this.admin = this.kafka.admin();
    await this.admin.connect();
    await this.ensureTopics();
    // Idempotent producer: the broker de-duplicates retried sends, so a network
    // retry cannot write the same record twice within a producer session.
    this.producer = this.kafka.producer({ idempotent: true, maxInFlightRequests: 1, allowAutoTopicCreation: false });
    await this.producer.connect();
    this.log.log(`connected to ${this.cfg.brokers.join(',')}`);
  }

  private async ensureTopics(): Promise<void> {
    const existing = new Set(await this.admin.listTopics());
    const wanted = Object.values(this.cfg.topics).filter((t) => !existing.has(t));
    if (wanted.length === 0) return;
    await this.admin.createTopics({
      waitForLeaders: true,
      topics: wanted.map((topic) => ({ topic, numPartitions: this.cfg.partitions, replicationFactor: 1 })),
    });
    this.log.log(`created topics: ${wanted.join(', ')}`);
  }

  get topics(): AppConfig['kafka']['topics'] {
    return this.cfg.topics;
  }

  async send(topic: string, messages: Message[]): Promise<void> {
    await this.producer.send({ topic, messages, acks: -1 });
  }

  createConsumer(groupId = this.cfg.groupId): Consumer {
    const c = this.kafka.consumer({ groupId, sessionTimeout: 30000, heartbeatInterval: 3000, allowAutoTopicCreation: false });
    this.consumers.push(c);
    return c;
  }

  async ping(): Promise<boolean> {
    try {
      await this.admin.describeCluster();
      return true;
    } catch {
      return false;
    }
  }

  async onApplicationShutdown(): Promise<void> {
    await Promise.allSettled(this.consumers.map((c) => c.disconnect()));
    await Promise.allSettled([this.producer?.disconnect(), this.admin?.disconnect()]);
  }
}
