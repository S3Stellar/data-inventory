import { Injectable } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { AppConfig } from '../config/configuration';
import { ScanFinding } from './sensitivity';

/** A failure that will not go away by retrying (bad request, payload too large). */
export class PermanentScanError extends Error {}

/** HTTP client for pii-scan (https://github.com/S3Stellar/pii-scan). */
@Injectable()
export class PiiScanClient {
  private readonly cfg: AppConfig['piiScan'];

  constructor(config: ConfigService) {
    this.cfg = config.getOrThrow<AppConfig>('app').piiScan;
  }

  /**
   * Scans text and returns masked findings. Retries network errors and 5xx
   * responses with exponential backoff; 4xx responses fail immediately.
   */
  async scan(text: string): Promise<ScanFinding[]> {
    let lastErr: Error = new Error('unreachable');
    for (let attempt = 0; attempt <= this.cfg.retries; attempt++) {
      if (attempt > 0) await sleep(200 * 2 ** (attempt - 1));
      try {
        const res = await fetch(`${this.cfg.url}/v1/scan`, {
          method: 'POST',
          headers: { 'content-type': 'application/json' },
          body: JSON.stringify({ text }),
          signal: AbortSignal.timeout(this.cfg.timeoutMs),
        });
        if (res.ok) {
          const body = (await res.json()) as { findings: ScanFinding[] };
          return body.findings ?? [];
        }
        const detail = (await res.text()).slice(0, 200);
        if (res.status >= 400 && res.status < 500) {
          throw new PermanentScanError(`pii-scan rejected the request (${res.status}): ${detail}`);
        }
        lastErr = new Error(`pii-scan ${res.status}: ${detail}`);
      } catch (err) {
        if (err instanceof PermanentScanError) throw err;
        lastErr = err as Error;
      }
    }
    throw lastErr;
  }
}

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
