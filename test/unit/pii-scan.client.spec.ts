import { ConfigService } from '@nestjs/config';
import { PermanentScanError, PiiScanClient } from '../../src/classification/pii-scan.client';
import { configuration } from '../../src/config/configuration';

const client = (retries = 2) => {
  const cfg = configuration();
  cfg.app.piiScan = { url: 'http://scanner', timeoutMs: 1000, retries };
  return new PiiScanClient(new ConfigService(cfg));
};

const json = (status: number, body: unknown) =>
  new Response(JSON.stringify(body), { status, headers: { 'content-type': 'application/json' } });

describe('PiiScanClient', () => {
  let fetchMock: jest.SpyInstance;
  beforeEach(() => {
    fetchMock = jest.spyOn(globalThis, 'fetch');
  });
  afterEach(() => fetchMock.mockRestore());

  it('posts the text and returns findings', async () => {
    fetchMock.mockResolvedValueOnce(json(200, { findings: [{ type: 'email', masked: 'a***@b.io' }] }));
    const out = await client().scan('a@b.io');
    expect(out).toHaveLength(1);
    const [url, init] = fetchMock.mock.calls[0];
    expect(url).toBe('http://scanner/v1/scan');
    expect(JSON.parse(init.body)).toEqual({ text: 'a@b.io' });
  });

  it('retries 5xx and network errors, then succeeds', async () => {
    fetchMock
      .mockResolvedValueOnce(new Response('boom', { status: 503 }))
      .mockRejectedValueOnce(new TypeError('fetch failed'))
      .mockResolvedValueOnce(json(200, { findings: [] }));
    await expect(client(2).scan('x')).resolves.toEqual([]);
    expect(fetchMock).toHaveBeenCalledTimes(3);
  });

  it('gives up after the configured retries', async () => {
    fetchMock.mockImplementation(async () => new Response('down', { status: 500 }));
    await expect(client(1).scan('x')).rejects.toThrow('pii-scan 500');
    expect(fetchMock).toHaveBeenCalledTimes(2);
  });

  it('does not retry 4xx: they are permanent', async () => {
    fetchMock.mockImplementation(async () => new Response('too large', { status: 413 }));
    await expect(client(3).scan('x')).rejects.toBeInstanceOf(PermanentScanError);
    expect(fetchMock).toHaveBeenCalledTimes(1);
  });
});
