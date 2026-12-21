import { Injectable, NotFoundException, PayloadTooLargeException } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { createHash } from 'node:crypto';
import { DataSource } from 'typeorm';
import { AppConfig } from '../config/configuration';
import { KafkaService } from '../kafka/kafka.service';
import { OutboxService } from '../outbox/outbox.service';
import { DataAsset } from './data-asset.entity';
import { DiscoverAssetDto, ListAssetsQuery } from './dto';

export interface DiscoverResult {
  id: string;
  status: DataAsset['status'];
  /** false when the content was unchanged and already classified. */
  queued: boolean;
}

@Injectable()
export class AssetsService {
  private readonly maxBytes: number;

  constructor(
    private readonly ds: DataSource,
    private readonly outbox: OutboxService,
    private readonly kafka: KafkaService,
    config: ConfigService,
  ) {
    this.maxBytes = config.getOrThrow<AppConfig>('app').maxContentBytes;
  }

  /**
   * Upserts an asset and, if its content is new or changed, enqueues an
   * `asset.discovered` event in the same transaction (transactional outbox).
   * Re-submitting identical content is a no-op, which makes re-scans cheap.
   */
  async discover(dto: DiscoverAssetDto): Promise<DiscoverResult> {
    const size = Buffer.byteLength(dto.content, 'utf8');
    if (size > this.maxBytes) throw new PayloadTooLargeException(`content exceeds ${this.maxBytes} bytes`);
    const contentHash = createHash('sha256').update(dto.content).digest('hex');

    return this.ds.transaction(async (m) => {
      // Row lock on the natural key serialises concurrent submissions of the same asset.
      let asset = await m.findOne(DataAsset, {
        where: { source: dto.source, uri: dto.uri },
        lock: { mode: 'pessimistic_write' },
      });
      if (asset && asset.contentHash === contentHash && asset.status !== 'failed') {
        return { id: asset.id, status: asset.status, queued: false };
      }
      if (!asset) {
        // ON CONFLICT handles two first-time submissions racing on the unique index.
        await m
          .createQueryBuilder()
          .insert()
          .into(DataAsset)
          .values({ source: dto.source, uri: dto.uri, contentHash, sizeBytes: size, status: 'pending' })
          .orIgnore()
          .execute();
        asset = await m.findOneOrFail(DataAsset, {
          where: { source: dto.source, uri: dto.uri },
          lock: { mode: 'pessimistic_write' },
        });
      }
      Object.assign(asset, {
        contentHash,
        sizeBytes: size,
        status: 'pending',
        sensitivity: null,
        findingsByType: {},
        sampleFindings: [],
        lastError: null,
        classifiedAt: null,
      });
      await m.save(asset);
      await this.outbox.enqueue(m, this.kafka.topics.discovered, asset.id, {
        assetId: asset.id,
        source: asset.source,
        uri: asset.uri,
        contentHash,
        content: dto.content,
      });
      return { id: asset.id, status: asset.status, queued: true };
    });
  }

  async get(id: string): Promise<DataAsset> {
    const a = await this.ds.getRepository(DataAsset).findOne({ where: { id } });
    if (!a) throw new NotFoundException();
    return a;
  }

  async list(q: ListAssetsQuery): Promise<{ total: number; items: DataAsset[] }> {
    const qb = this.ds.getRepository(DataAsset).createQueryBuilder('a');
    if (q.sensitivity) qb.andWhere('a.sensitivity = :s', { s: q.sensitivity });
    if (q.status) qb.andWhere('a.status = :st', { st: q.status });
    if (q.source) qb.andWhere('a.source = :src', { src: q.source });
    if (q.type) qb.andWhere('a.findings_by_type ? :t', { t: q.type });
    qb.orderBy(`CASE a.sensitivity WHEN 'high' THEN 0 WHEN 'medium' THEN 1 WHEN 'low' THEN 2 ELSE 3 END`, 'ASC')
      .addOrderBy('a.discovered_at', 'DESC')
      .take(q.limit)
      .skip(q.offset);
    const [items, total] = await qb.getManyAndCount();
    return { total, items };
  }

  /** Inventory overview: assets per sensitivity and status, and findings per type. */
  async stats(): Promise<{
    bySensitivity: Record<string, number>;
    byStatus: Record<string, number>;
    findingsByType: Record<string, number>;
  }> {
    const rows = (sql: string) => this.ds.query(sql) as Promise<{ k: string | null; n: string }[]>;
    const toMap = (r: { k: string | null; n: string }[]) =>
      Object.fromEntries(r.map((x) => [x.k ?? 'unclassified', Number(x.n)]));
    const [sens, status, types] = await Promise.all([
      rows(`SELECT sensitivity AS k, count(*) AS n FROM data_assets GROUP BY sensitivity`),
      rows(`SELECT status AS k, count(*) AS n FROM data_assets GROUP BY status`),
      rows(`SELECT key AS k, sum(value::int) AS n FROM data_assets, jsonb_each_text(findings_by_type) GROUP BY key`),
    ]);
    return { bySensitivity: toMap(sens), byStatus: toMap(status), findingsByType: toMap(types) };
  }
}
