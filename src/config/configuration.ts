export interface AppConfig {
  port: number;
  databaseUrl: string;
  kafka: {
    clientId: string;
    brokers: string[];
    groupId: string;
    topics: { discovered: string; classified: string; dlq: string };
    partitions: number;
  };
  piiScan: { url: string; timeoutMs: number; retries: number };
  outbox: { pollMs: number; batchSize: number };
  maxContentBytes: number;
  consumer: { maxAttempts: number; enabled: boolean };
}

const int = (v: string | undefined, d: number) => (v ? Number.parseInt(v, 10) : d);

/** Reads configuration from the environment with defaults that match docker-compose.yml. */
export const configuration = (): { app: AppConfig } => ({
  app: {
    port: int(process.env.PORT, 3000),
    databaseUrl: process.env.DATABASE_URL ?? 'postgres://inventory:inventory@localhost:5432/inventory',
    kafka: {
      clientId: process.env.KAFKA_CLIENT_ID ?? 'data-inventory',
      brokers: (process.env.KAFKA_BROKERS ?? 'localhost:9092').split(',').map((b) => b.trim()),
      groupId: process.env.KAFKA_GROUP_ID ?? 'inventory-classifier',
      topics: {
        discovered: process.env.TOPIC_DISCOVERED ?? 'asset.discovered',
        classified: process.env.TOPIC_CLASSIFIED ?? 'asset.classified',
        dlq: process.env.TOPIC_DLQ ?? 'asset.discovered.dlq',
      },
      partitions: int(process.env.KAFKA_PARTITIONS, 6),
    },
    piiScan: {
      url: process.env.PII_SCAN_URL ?? 'http://localhost:8080',
      timeoutMs: int(process.env.PII_SCAN_TIMEOUT_MS, 10000),
      retries: int(process.env.PII_SCAN_RETRIES, 2),
    },
    outbox: { pollMs: int(process.env.OUTBOX_POLL_MS, 250), batchSize: int(process.env.OUTBOX_BATCH, 100) },
    maxContentBytes: int(process.env.MAX_CONTENT_BYTES, 1024 * 1024),
    consumer: {
      maxAttempts: int(process.env.CONSUMER_MAX_ATTEMPTS, 3),
      enabled: (process.env.CONSUMER_ENABLED ?? 'true') !== 'false',
    },
  },
});
