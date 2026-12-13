import { createHash } from 'node:crypto';
import { constants } from 'node:fs';
import { chmod, lstat, mkdir, open, readdir, rename, unlink } from 'node:fs/promises';
import { isAbsolute, join } from 'node:path';
import { fail } from './values.mjs';

const readOnly = constants.O_RDONLY | constants.O_NOFOLLOW;

async function syncDirectory(path) {
  const handle = await open(path, readOnly | constants.O_DIRECTORY);
  try {
    await handle.sync();
  } finally {
    await handle.close();
  }
}

async function privateDirectory(path) {
  await mkdir(path, { recursive: true, mode: 0o700 });
  const info = await lstat(path);
  if (!info.isDirectory() || info.isSymbolicLink()) fail('INVALID_OBJECT', 'Private directory required');
  await chmod(path, 0o700);
}

// A private, operator-selected directory for one tenant and model. Never
// interpret a record ID, tenant name or filename from a client as a path.
export function fileStorage(directory) {
  return async () => {
    if (typeof directory !== 'string' || !isAbsolute(directory) || directory.includes('\0'))
      fail('INVALID_OBJECT', 'Expected an absolute directory');
    const stages = join(directory, 'stages'),
      objects = join(directory, 'objects');
    for (const path of [directory, stages, objects]) await privateDirectory(path);

    function pathFor(kind, name) {
      if (!['stages', 'objects'].includes(kind) || typeof name !== 'string' || !/^[a-f0-9-]{36}$/.test(name))
        fail('INVALID_OBJECT', 'Invalid private object key');
      return join(directory, kind, name);
    }
    async function stage(name) {
      const flags = constants.O_WRONLY | constants.O_CREAT | constants.O_EXCL | constants.O_NOFOLLOW;
      const handle = await open(pathFor('stages', name), flags, 0o600);
      return {
        async write(chunk) {
          let offset = 0;
          while (offset < chunk.length) {
            const { bytesWritten } = await handle.write(chunk, offset, chunk.length - offset);
            if (!bytesWritten) fail('OBJECT_STORAGE', 'Object write made no progress');
            offset += bytesWritten;
          }
        },
        async commit() {
          await handle.sync();
          await handle.close();
          await syncDirectory(stages);
        },
        close: () => handle.close(),
      };
    }
    async function inspect(kind, name, limit, expected, stream = false) {
      const path = pathFor(kind, name);
      const before = expected ? undefined : await lstat(path, { bigint: true });
      if (before && !before.isFile()) fail('OBJECT_FILE_INTEGRITY', 'Expected a regular file');
      const handle = await open(path, readOnly);
      let streaming = false;
      try {
        const info = before ?? (await handle.stat({ bigint: true }));
        if (!info.isFile()) fail('OBJECT_FILE_INTEGRITY', 'Expected a regular file');
        if (expected && info.size !== BigInt(expected.bytes))
          fail('OBJECT_DIGEST', 'Persisted object size differs');
        if (info.size > BigInt(limit)) fail('WORK_LIMIT', 'Object byte budget exceeded');
        const hash = createHash('sha256'),
          buffer = Buffer.alloc(64 * 1024);
        let bytes = 0;
        while (bytes < Number(info.size)) {
          const { bytesRead } = await handle.read(
            buffer,
            0,
            Math.min(buffer.length, Number(info.size) - bytes),
            bytes,
          );
          if (!bytesRead) fail('OBJECT_FILE_INTEGRITY', 'Private file is truncated');
          hash.update(buffer.subarray(0, bytesRead));
          bytes += bytesRead;
        }
        const final = await handle.stat({ bigint: true });
        if (['ino', 'dev', 'size', 'mtimeNs', 'ctimeNs'].some(field => info[field] !== final[field]))
          fail('OBJECT_STATE_CHANGED', 'Private file changed during checking');
        const sha256 = hash.digest('hex');
        if (expected && expected.sha256 !== sha256) fail('OBJECT_DIGEST', 'Persisted digest differs');
        if (stream) {
          const result = handle.createReadStream({ start: 0, autoClose: true });
          streaming = true;
          return result;
        }
        return { bytes, sha256 };
      } finally {
        if (!streaming) await handle.close();
      }
    }
    const verify = (kind, name, facts) => inspect(kind, name, facts.bytes, facts);
    async function promote({ stage, file, bytes, sha256 }) {
      const expected = { bytes, sha256 },
        target = pathFor('objects', file);
      try {
        await verify('objects', file, expected);
      } catch (error) {
        if (error.code !== 'ENOENT') throw error;
        try {
          await verify('stages', stage, expected);
          await rename(pathFor('stages', stage), target);
        } catch (cause) {
          if (cause.code !== 'ENOENT') throw cause;
          // Another driver may have already published the exact same file.
          await verify('objects', file, expected);
        }
      }
      const handle = await open(target, readOnly);
      try {
        await handle.chmod(0o400);
        await handle.sync();
      } finally {
        await handle.close();
      }
      await syncDirectory(objects);
      await syncDirectory(stages);
      await verify('objects', file, expected);
    }
    async function read({ file, bytes, sha256 }) {
      return inspect('objects', file, bytes, { bytes, sha256 }, true);
    }
    async function discard(attempts, file) {
      async function remove(path) {
        try {
          await unlink(path);
        } catch (error) {
          if (error.code !== 'ENOENT') throw error;
        }
      }
      for (const name of attempts) await remove(pathFor('stages', name));
      await syncDirectory(stages);
      if (file !== undefined) {
        await remove(pathFor('objects', file));
        await syncDirectory(objects);
      }
    }
    const list = async () => ({
      stages: (await readdir(stages)).sort(),
      objects: (await readdir(objects)).sort(),
    });
    return Object.freeze({ stage, promote, read, discard, list, inspect });
  };
}
