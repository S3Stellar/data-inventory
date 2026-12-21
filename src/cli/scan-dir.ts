/**
 * Walks a directory and submits every text file to the inventory API.
 *
 *   npm run scan-dir -- <dir> [--source NAME] [--api http://localhost:3000] [--max-bytes 1048576]
 *
 * Binary files (NUL byte in the first 8 KB), files over --max-bytes and
 * hidden directories are skipped. Files are sent in batches of 50; unchanged
 * files are recognised by content hash on the server and not re-queued.
 */
import { createReadStream } from 'node:fs';
import { readdir, readFile, stat } from 'node:fs/promises';
import { join, relative, resolve } from 'node:path';

interface Args {
  dir: string;
  source: string;
  api: string;
  maxBytes: number;
}

function parseArgs(argv: string[]): Args {
  const out: Args = { dir: '', source: 'local', api: process.env.INVENTORY_API ?? 'http://localhost:3000', maxBytes: 1 << 20 };
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a === '--source') out.source = argv[++i];
    else if (a === '--api') out.api = argv[++i];
    else if (a === '--max-bytes') out.maxBytes = Number(argv[++i]);
    else if (!out.dir) out.dir = a;
  }
  if (!out.dir) {
    console.error('usage: scan-dir <dir> [--source NAME] [--api URL] [--max-bytes N]');
    process.exit(2);
  }
  return out;
}

async function* walk(dir: string): AsyncGenerator<string> {
  for (const e of await readdir(dir, { withFileTypes: true })) {
    const p = join(dir, e.name);
    if (e.isDirectory()) {
      if (!e.name.startsWith('.') && e.name !== 'node_modules') yield* walk(p);
    } else if (e.isFile()) {
      yield p;
    }
  }
}

async function looksBinary(path: string): Promise<boolean> {
  return new Promise((res, rej) => {
    const s = createReadStream(path, { start: 0, end: 8191 });
    let bin = false;
    s.on('data', (c) => {
      if ((c as Buffer).includes(0)) bin = true;
    });
    s.on('end', () => res(bin));
    s.on('error', rej);
  });
}

async function post(api: string, assets: { source: string; uri: string; content: string }[]) {
  const res = await fetch(`${api}/assets/batch`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ assets }),
  });
  if (!res.ok) throw new Error(`API ${res.status}: ${(await res.text()).slice(0, 300)}`);
  return (await res.json()) as { results: { queued: boolean }[] };
}

async function main() {
  const args = parseArgs(process.argv.slice(2));
  const root = resolve(args.dir);
  let batch: { source: string; uri: string; content: string }[] = [];
  let sent = 0;
  let queued = 0;
  let skipped = 0;
  const flush = async () => {
    if (batch.length === 0) return;
    const r = await post(args.api, batch);
    sent += batch.length;
    queued += r.results.filter((x) => x.queued).length;
    batch = [];
  };
  for await (const file of walk(root)) {
    const st = await stat(file);
    if (st.size === 0 || st.size > args.maxBytes || (await looksBinary(file))) {
      skipped++;
      continue;
    }
    batch.push({ source: args.source, uri: relative(root, file).split('\\').join('/'), content: await readFile(file, 'utf8') });
    if (batch.length >= 50) await flush();
  }
  await flush();
  console.log(`submitted ${sent} files (${queued} new or changed, ${sent - queued} unchanged), skipped ${skipped}`);
  console.log(`inventory: ${args.api}/assets?sensitivity=high   stats: ${args.api}/assets/stats`);
}

main().catch((e) => {
  console.error(e.message);
  process.exit(1);
});
