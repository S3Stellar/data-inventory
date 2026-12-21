/**
 * Full flow against real PostgreSQL and Kafka (Testcontainers) and a fake
 * pii-scan HTTP server:
 *   POST /assets -> outbox -> Kafka -> consumer -> pii-scan -> inventory row
 * plus duplicate delivery, dead-lettering and unchanged-content behaviour.
 */
import { INestApplication, ValidationPipe } from '@nestjs/common';
import { Test } from '@nestjs/testing';
import { KafkaContainer, StartedKafkaContainer } from '@testcontainers/kafka';
import { PostgreSqlContainer, StartedPostgreSqlContainer } from '@testcontainers/postgresql';
import { createServer, Server } from 'node:http';
import { AddressInfo } from 'node:net';
import request from 'supertest';
import { DataSource } from 'typeorm';
import { Kafka } from 'kafkajs';

jest.setTimeout(240_000);

let pg: StartedPostgreSqlContainer;
let kafka: StartedKafkaContainer;
let scanner: Server;
let app: INestApplication;
let ds: DataSource;

/** Fake pii-scan: flags "4111" as a card, "@" as an email, and fails on "EXPLODE". */
function startFakeScanner(): Promise<Server> {
  const srv = createServer((req, res) => {
    let body = '';
    req.on('data', (c) => (body += c));
    req.on('end', () => {
      const { text } = JSON.parse(body) as { text: string };
      if (text.includes('EXPLODE')) {
        res.writeHead(500).end('scanner exploded');
        return;
      }
      const findings = [];
      if (text.includes('4111')) findings.push({ type: 'credit_card', line: 1, col: 1, masked: '**** **** **** 1111', confidence: 'high' });
      if (text.includes('@')) findings.push({ type: 'email', line: 1, col: 1, masked: 'd***@example.com', confidence: 'high' });
      res.writeHead(200, { 'content-type': 'application/json' }).end(JSON.stringify({ findings }));
    });
  });
  return new Promise((r) => srv.listen(0, '127.0.0.1', () => r(srv)));
}

async function waitFor<T>(fn: () => Promise<T | undefined>, timeoutMs = 60_000): Promise<T> {
  const end = Date.now() + timeoutMs;
  for (;;) {
    const v = await fn();
    if (v !== undefined) return v;
    if (Date.now() > end) throw new Error('timed out waiting for condition');
    await new Promise((r) => setTimeout(r, 250));
  }
}

const assetStatus = async (id: string, want: string) => {
  const res = await request(app.getHttpServer()).get(`/assets/${id}`);
  return res.body.status === want ? res.body : undefined;
};

beforeAll(async () => {
  [pg, kafka, scanner] = await Promise.all([
    new PostgreSqlContainer('postgres:16-alpine').start(),
    new KafkaContainer('confluentinc/cp-kafka:7.8.0').withKraft().start(),
    startFakeScanner(),
  ]);
  process.env.DATABASE_URL = pg.getConnectionUri();
  process.env.KAFKA_BROKERS = `${kafka.getHost()}:${kafka.getMappedPort(9093)}`;
  process.env.PII_SCAN_URL = `http://127.0.0.1:${(scanner.address() as AddressInfo).port}`;
  process.env.KAFKA_PARTITIONS = '3';
  process.env.CONSUMER_MAX_ATTEMPTS = '2';
  process.env.PII_SCAN_RETRIES = '0';
  process.env.OUTBOX_POLL_MS = '100';

  // Import after env is set: configuration() reads process.env at module load of AppModule.
  const { AppModule } = await import('../../src/app.module');
  const mod = await Test.createTestingModule({ imports: [AppModule] }).compile();
  app = mod.createNestApplication();
  app.useGlobalPipes(new ValidationPipe({ whitelist: true, forbidNonWhitelisted: true, transform: true }));
  app.enableShutdownHooks();
  await app.init();
  ds = app.get(DataSource);
});

afterAll(async () => {
  await app?.close();
  await Promise.allSettled([pg?.stop(), kafka?.stop(), new Promise((r) => scanner?.close(r))]);
});

describe('data-inventory (e2e)', () => {
  it('classifies submitted content end to end', async () => {
    const res = await request(app.getHttpServer())
      .post('/assets')
      .send({ source: 'laptop', uri: 'exports/customers.csv', content: 'dana@example.com,4111 1111 1111 1111' })
      .expect(202);
    expect(res.body.queued).toBe(true);

    const asset = await waitFor(() => assetStatus(res.body.id, 'classified'));
    expect(asset.sensitivity).toBe('high');
    expect(asset.findingsByType).toEqual({ credit_card: 1, email: 1 });
    expect(JSON.stringify(asset)).not.toContain('4111 1111 1111 1111');

    // The asset.classified event was written to the outbox and published.
    const published = await waitFor(async () => {
      const [{ n }] = await ds.query(
        `SELECT count(*)::int AS n FROM outbox_events WHERE topic = 'asset.classified' AND payload->>'assetId' = $1 AND published_at IS NOT NULL`,
        [res.body.id],
      );
      return n === 1 ? n : undefined;
    });
    expect(published).toBe(1);
  });

  it('does not re-queue unchanged content, but does re-queue changed content', async () => {
    const body = { source: 'laptop', uri: 'notes.txt', content: 'nothing sensitive here' };
    const first = await request(app.getHttpServer()).post('/assets').send(body).expect(202);
    await waitFor(() => assetStatus(first.body.id, 'classified'));

    const again = await request(app.getHttpServer()).post('/assets').send(body).expect(202);
    expect(again.body).toMatchObject({ id: first.body.id, queued: false });

    const changed = await request(app.getHttpServer())
      .post('/assets')
      .send({ ...body, content: 'now with dana@example.com' })
      .expect(202);
    expect(changed.body).toMatchObject({ id: first.body.id, queued: true });
    const updated = await waitFor(() => assetStatus(first.body.id, 'classified'));
    expect(updated.sensitivity).toBe('low');
  });

  it('processes a duplicated Kafka delivery only once', async () => {
    const res = await request(app.getHttpServer())
      .post('/assets')
      .send({ source: 'laptop', uri: 'dup.txt', content: '4111 1111 1111 1111' })
      .expect(202);
    await waitFor(() => assetStatus(res.body.id, 'classified'));

    // Re-publish the exact same discovered event (same event-id), as a redelivery would.
    const [evt] = await ds.query(
      `SELECT id, payload FROM outbox_events WHERE topic = 'asset.discovered' AND payload->>'assetId' = $1`,
      [res.body.id],
    );
    const client = new Kafka({ brokers: [process.env.KAFKA_BROKERS!] });
    const producer = client.producer();
    await producer.connect();
    await producer.send({
      topic: 'asset.discovered',
      messages: [{ key: res.body.id, value: JSON.stringify(evt.payload), headers: { 'event-id': evt.id } }],
    });
    await producer.disconnect();
    await new Promise((r) => setTimeout(r, 3000));

    const [{ n }] = await ds.query(
      `SELECT count(*)::int AS n FROM outbox_events WHERE topic = 'asset.classified' AND payload->>'assetId' = $1`,
      [res.body.id],
    );
    expect(n).toBe(1);
    const [{ ledger }] = await ds.query(`SELECT count(*)::int AS ledger FROM processed_messages WHERE message_id = $1`, [evt.id]);
    expect(ledger).toBe(1);
  });

  it('dead-letters content the scanner keeps failing on', async () => {
    const res = await request(app.getHttpServer())
      .post('/assets')
      .send({ source: 'laptop', uri: 'poison.txt', content: 'EXPLODE' })
      .expect(202);
    const failed = await waitFor(() => assetStatus(res.body.id, 'failed'));
    expect(failed.lastError).toContain('500');

    const dlq = await waitFor(async () => {
      const rows = await ds.query(
        `SELECT payload FROM outbox_events WHERE topic = 'asset.discovered.dlq' AND payload->'event'->>'assetId' = $1 AND published_at IS NOT NULL`,
        [res.body.id],
      );
      return rows.length === 1 ? rows[0].payload : undefined;
    });
    expect(dlq.attempts).toBe(2);
  });

  it('lists, filters and summarises the inventory', async () => {
    const high = await request(app.getHttpServer()).get('/assets?sensitivity=high').expect(200);
    expect(high.body.total).toBeGreaterThanOrEqual(2);
    expect(high.body.items.every((a: { sensitivity: string }) => a.sensitivity === 'high')).toBe(true);

    const cards = await request(app.getHttpServer()).get('/assets?type=credit_card').expect(200);
    expect(cards.body.total).toBeGreaterThanOrEqual(2);

    const stats = await request(app.getHttpServer()).get('/assets/stats').expect(200);
    expect(stats.body.bySensitivity.high).toBeGreaterThanOrEqual(2);
    expect(stats.body.byStatus.failed).toBe(1);

    await request(app.getHttpServer()).get('/assets?sensitivity=extreme').expect(400);
    await request(app.getHttpServer()).post('/assets').send({ source: 'bad source!', uri: 'x', content: 'y' }).expect(400);
    await request(app.getHttpServer()).get('/health/ready').expect(200);
  });
});
