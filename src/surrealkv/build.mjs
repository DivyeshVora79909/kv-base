import { spawnSync } from 'node:child_process';
import { copyFileSync, mkdirSync, renameSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { join, resolve, delimiter } from 'node:path';
import { homedir } from 'node:os';

const cwd = fileURLToPath(new URL('.', import.meta.url));
const local = resolve(cwd, '../../.local');
const target = resolve(process.env.CARGO_TARGET_DIR ?? join(local, 'surrealkv-target'));
const cargo = process.env.CARGO ?? 'cargo';
const build = spawnSync(cargo, ['build', '--locked', '--release', '--target-dir', target], {
  cwd,
  env: { ...process.env, PATH: [process.env.PATH, join(homedir(), '.cargo', 'bin')].join(delimiter) },
  stdio: 'inherit',
});
if (build.error) throw build.error;
if (build.status !== 0) process.exit(build.status ?? 1);
const library =
  process.platform === 'win32'
    ? 'kv_base_surrealkv.dll'
    : process.platform === 'darwin'
      ? 'libkv_base_surrealkv.dylib'
      : 'libkv_base_surrealkv.so';
mkdirSync(local, { recursive: true, mode: 0o700 });
const dest = join(local, 'surrealkv.node');
// Replace atomically, even when an earlier build is loaded in another process.
copyFileSync(join(target, 'release', library), dest + '.' + process.pid);
renameSync(dest + '.' + process.pid, dest);
