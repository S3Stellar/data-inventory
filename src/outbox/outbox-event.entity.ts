import { Column, CreateDateColumn, Entity, Index, PrimaryGeneratedColumn } from 'typeorm';

/**
 * Transactional outbox row. Business changes and the event describing them
 * are written in the same database transaction; a relay publishes unsent rows
 * to Kafka afterwards. This removes the dual-write problem (DB committed but
 * the Kafka send failed, or the reverse).
 */
@Entity({ name: 'outbox_events' })
@Index('ix_outbox_unpublished', ['createdAt'], { where: '"published_at" IS NULL' })
export class OutboxEvent {
  @PrimaryGeneratedColumn('uuid')
  id: string;

  @Column({ type: 'varchar', length: 200 })
  topic: string;

  /** Kafka message key: events for one asset stay ordered on one partition. */
  @Column({ name: 'message_key', type: 'varchar', length: 200 })
  messageKey: string;

  @Column({ type: 'jsonb' })
  payload: Record<string, unknown>;

  @CreateDateColumn({ name: 'created_at', type: 'timestamptz' })
  createdAt: Date;

  @Column({ name: 'published_at', type: 'timestamptz', nullable: true })
  publishedAt: Date | null;
}
