import { readdirSync } from 'node:fs';
import { spawnSync } from 'node:child_process';
import { join } from 'node:path';

const folders = ['mqtt', 'acl', 'ledger', 'broker', 'operations', 'bin', 'test', 'examples'];
for (const folder of folders) {
  const paths = readdirSync(folder, { recursive: true });
  for (const path of paths.filter((name) => name.endsWith('.mjs'))) {
    const child = spawnSync(process.execPath, ['--check', join(folder, path)], { stdio: 'inherit' });
    if (child.error) throw child.error;
    if (child.status !== 0) process.exit(child.status ?? 1);
  }
}
