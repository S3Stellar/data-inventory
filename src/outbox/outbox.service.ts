import { Injectable } from '@nestjs/common';
import { EntityManager } from 'typeorm';
import { OutboxEvent } from './outbox-event.entity';

/** Adds events to the outbox inside the caller's transaction. */
@Injectable()
export class OutboxService {
  async enqueue(
    manager: EntityManager,
    topic: string,
    key: string,
    payload: Record<string, unknown>,
  ): Promise<OutboxEvent> {
    const row = manager.create(OutboxEvent, { topic, messageKey: key, payload });
    return manager.save(row);
  }
}
