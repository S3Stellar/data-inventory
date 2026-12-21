import { Column, CreateDateColumn, Entity, Index, PrimaryGeneratedColumn, UpdateDateColumn } from 'typeorm';

export type AssetStatus = 'pending' | 'classified' | 'failed';
export type Sensitivity = 'none' | 'low' | 'medium' | 'high';

/** A masked example of what was found. Raw values are never stored. */
export interface SampleFinding {
  type: string;
  masked: string;
  line: number;
  confidence: string;
}

/**
 * One piece of content (a file, an object in a bucket, a SaaS document) and
 * what we know about the sensitive data inside it.
 */
@Entity({ name: 'data_assets' })
@Index('uq_asset_source_uri', ['source', 'uri'], { unique: true })
@Index('ix_asset_sensitivity', ['sensitivity'])
export class DataAsset {
  @PrimaryGeneratedColumn('uuid')
  id: string;

  @Column({ type: 'varchar', length: 100 })
  source: string;

  @Column({ type: 'text' })
  uri: string;

  @Column({ name: 'content_hash', type: 'char', length: 64 })
  contentHash: string;

  @Column({ name: 'size_bytes', type: 'integer' })
  sizeBytes: number;

  @Column({ type: 'varchar', length: 16, default: 'pending' })
  status: AssetStatus;

  @Column({ type: 'varchar', length: 8, nullable: true })
  sensitivity: Sensitivity | null;

  @Column({ name: 'findings_by_type', type: 'jsonb', default: () => "'{}'" })
  findingsByType: Record<string, number>;

  @Column({ name: 'sample_findings', type: 'jsonb', default: () => "'[]'" })
  sampleFindings: SampleFinding[];

  @Column({ name: 'last_error', type: 'text', nullable: true })
  lastError: string | null;

  @CreateDateColumn({ name: 'discovered_at', type: 'timestamptz' })
  discoveredAt: Date;

  @Column({ name: 'classified_at', type: 'timestamptz', nullable: true })
  classifiedAt: Date | null;

  @UpdateDateColumn({ name: 'updated_at', type: 'timestamptz' })
  updatedAt: Date;
}
