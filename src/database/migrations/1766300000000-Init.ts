import { MigrationInterface, QueryRunner } from 'typeorm';

export class Init1766300000000 implements MigrationInterface {
  name = 'Init1766300000000';

  public async up(q: QueryRunner): Promise<void> {
    await q.query(`CREATE EXTENSION IF NOT EXISTS "pgcrypto"`);
    await q.query(`
      CREATE TABLE "data_assets" (
        "id" uuid PRIMARY KEY DEFAULT gen_random_uuid(),
        "source" varchar(100) NOT NULL,
        "uri" text NOT NULL,
        "content_hash" char(64) NOT NULL,
        "size_bytes" integer NOT NULL,
        "status" varchar(16) NOT NULL DEFAULT 'pending',
        "sensitivity" varchar(8),
        "findings_by_type" jsonb NOT NULL DEFAULT '{}',
        "sample_findings" jsonb NOT NULL DEFAULT '[]',
        "last_error" text,
        "discovered_at" timestamptz NOT NULL DEFAULT now(),
        "classified_at" timestamptz,
        "updated_at" timestamptz NOT NULL DEFAULT now()
      )`);
    await q.query(`CREATE UNIQUE INDEX "uq_asset_source_uri" ON "data_assets" ("source", "uri")`);
    await q.query(`CREATE INDEX "ix_asset_sensitivity" ON "data_assets" ("sensitivity")`);
    await q.query(`
      CREATE TABLE "outbox_events" (
        "id" uuid PRIMARY KEY DEFAULT gen_random_uuid(),
        "topic" varchar(200) NOT NULL,
        "message_key" varchar(200) NOT NULL,
        "payload" jsonb NOT NULL,
        "created_at" timestamptz NOT NULL DEFAULT now(),
        "published_at" timestamptz
      )`);
    await q.query(`CREATE INDEX "ix_outbox_unpublished" ON "outbox_events" ("created_at") WHERE "published_at" IS NULL`);
    await q.query(`
      CREATE TABLE "processed_messages" (
        "consumer" varchar(100) NOT NULL,
        "message_id" varchar(100) NOT NULL,
        "processed_at" timestamptz NOT NULL DEFAULT now(),
        PRIMARY KEY ("consumer", "message_id")
      )`);
  }

  public async down(q: QueryRunner): Promise<void> {
    await q.query(`DROP TABLE "processed_messages"`);
    await q.query(`DROP TABLE "outbox_events"`);
    await q.query(`DROP TABLE "data_assets"`);
  }
}
