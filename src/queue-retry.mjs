import { physicalRootKey, readPhysicalHeader, rootKey } from './keys.mjs';
import { fail } from './values.mjs';

// One shared marker per logical queue (including tenant and ordering).
// Keep it outside generated AVL state so index maintenance cannot erase it.
const key = id => 'queue-retry/' + id;
export async function readRetry(tx, id) {
  const entry = await tx.get(key(id));
  if (entry === undefined) return;
  if (typeof entry?.until !== 'bigint' || entry.until < 0n ||
      !Number.isInteger(entry.failures) || entry.failures < 0 || entry.failures > 6)
    fail('CORRUPT_STATE', 'Invalid queue retry deadline');
  return entry;
}

// Check inside the transaction that changes a job. Discovery and queue
// reads can both predate a failure committed by another worker.
export async function blocked(tx, engine, index, partition, now) {
  const id = rootKey(engine.catalog, { tenant:engine.tenant, index, partition });
  const retry = await readRetry(tx,id);
  return retry !== undefined && retry.until > now;
}

export function retryAfter(reason, time, retryMs, step) {
  return {
    until: time + (BigInt(retryMs) << BigInt(reason === 'failure' ? step : 0)),
    failures: reason === 'failure' ? Math.min(step+1,6) : 0,
  };
}

export async function finishRetry(group, observed, reason, time, retryMs) {
  const { engine, id, scope } = group;
  if (!engine.transact || (reason === 'success' && !observed)) return;
  const next = retryAfter(reason,time,retryMs,observed?.failures ?? 0);
  // Retry only bookkeeping. A failed commit acknowledgement must never
  // repeat the handler or extend the deadline on each retry.
  for (let attempt = 0; ; attempt++) {
    try {
      return await engine.transact(async tx => {
        const current = await readRetry(tx,id);
        if (reason === 'success') {
          if (current?.until === observed.until && current.failures === observed.failures)
            await tx.delete(key(id));
          return;
        }
        // A peer may already have installed the delay that made this
        // worker find no work. Do not restart the wait for that observation.
        if (current && (current.until >= next.until || (reason === 'empty' && current.until > time)))
          return current;
        const header = readPhysicalHeader(engine.catalog, scope.view, await tx.get(physicalRootKey(engine.catalog,scope)));
        if (!header || header.aggregates[group.due] > time) return;
        // Overlapping workers can see the same expired marker. Count that
        // wave once and never regress the failure step on a late response.
        if (current && current.until > time)
          next.failures = Math.max(next.failures,current.failures);
        await tx.set(key(id),next);
        return next;
      });
    } catch (error) {
      if (attempt >= 2 || !['STORAGE_CONFLICT','COMMIT_UNKNOWN'].includes(error?.code)) throw error;
    }
  }
}
