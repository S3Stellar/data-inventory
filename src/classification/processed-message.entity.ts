import { CreateDateColumn, Entity, PrimaryColumn } from 'typeorm';

/**
 * Idempotency ledger. Kafka delivers at least once, so a consumer can see the
 * same event twice (rebalances, retries, replica races). The composite primary
 * key lets exactly one transaction claim a message; any duplicate insert
 * affects zero rows and the handler skips its side effects.
 */
@Entity({ name: 'processed_messages' })
export class ProcessedMessage {
  @PrimaryColumn({ type: 'varchar', length: 100 })
  consumer: string;

  @PrimaryColumn({ name: 'message_id', type: 'varchar', length: 100 })
  messageId: string;

  @CreateDateColumn({ name: 'processed_at', type: 'timestamptz' })
  processedAt: Date;
}
