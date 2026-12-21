import { SampleFinding, Sensitivity } from '../assets/data-asset.entity';

/** Shape of one finding returned by pii-scan's POST /v1/scan. */
export interface ScanFinding {
  type: string;
  line: number;
  col: number;
  masked: string;
  confidence: 'high' | 'medium';
}

/** Which data types make content sensitive, and how much. */
const WEIGHT: Record<string, Exclude<Sensitivity, 'none'>> = {
  credit_card: 'high',
  iban: 'high',
  us_ssn: 'high',
  israeli_id: 'medium',
  email: 'low',
  phone: 'low',
  ipv4: 'low',
};
const RANK: Record<Sensitivity, number> = { none: 0, low: 1, medium: 2, high: 3 };

export interface Classification {
  sensitivity: Sensitivity;
  findingsByType: Record<string, number>;
  sampleFindings: SampleFinding[];
}

/**
 * Turns raw findings into an inventory record:
 * - the level is the highest weight among high-confidence findings; a
 *   medium-confidence finding counts one level lower, so a lone 9-digit number
 *   that happens to pass the ID checksum does not mark a file "high";
 * - many low-level personal fields together (10+ emails or phones) mean a
 *   contact list, which is raised to medium;
 * - only up to `maxSamples` masked examples are kept, never raw values.
 */
export function classify(findings: ScanFinding[], maxSamples = 5): Classification {
  const findingsByType: Record<string, number> = {};
  let level: Sensitivity = 'none';
  let lowCount = 0;

  for (const f of findings) {
    findingsByType[f.type] = (findingsByType[f.type] ?? 0) + 1;
    const weight = WEIGHT[f.type] ?? 'low';
    let effective: Sensitivity = weight;
    if (f.confidence !== 'high') effective = weight === 'high' ? 'medium' : 'low';
    if (RANK[effective] > RANK[level]) level = effective;
    if (weight === 'low') lowCount++;
  }
  if (lowCount >= 10 && RANK[level] < RANK.medium) level = 'medium';

  const sampleFindings = [...findings]
    .sort((a, b) => RANK[WEIGHT[b.type] ?? 'low'] - RANK[WEIGHT[a.type] ?? 'low'])
    .slice(0, maxSamples)
    .map(({ type, masked, line, confidence }) => ({ type, masked, line, confidence }));

  return { sensitivity: level, findingsByType, sampleFindings };
}
