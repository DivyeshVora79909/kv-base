import { minHeap } from './min-heap.mjs';

// Select the resident working set before publishing AVL edits. The worst
// retained row is at the heap head. Freeze time for a pass so comparisons
// remain transitive, even if discovery takes longer than a timer interval.
export function rootWindow(limit) {
  const kept = new Map();
  let now = 0n, cursor = '', retrying = false, heap = minHeap(compare);
  const earlier = (a,b) => a === b ? 0 : a < b ? 1 : -1;
  function compare(a,b) {
    const x = a.row.contributions, y = b.row.contributions;
    const ready = x.wake <= now;
    if (ready !== (y.wake <= now)) return ready ? 1 : -1;
    if (!ready && x.wake !== y.wake) return earlier(x.wake, y.wake);
    if ((!ready || !retrying) && x.best !== y.best) return earlier(x.best, y.best);
    const left = a.group.id, right = b.group.id;
    if ((left > cursor) !== (right > cursor)) return left > cursor ? 1 : -1;
    return earlier(left, right);
  }

  function rebuild() {
    heap = minHeap(compare);
    for (const item of kept.values()) heap.push(item);
  }

  function begin(time) {
    // Give the next equal-priority queue a turn regardless of directory
    // completion order. Dispatch inside the window still uses the live clock.
    let last, blocked;
    for (const item of kept.values()) {
      if (item.row.contributions.wake <= now && (!last || compare(item,last) < 0)) last = item;
      if (item.group.retryAt && (!blocked || compare(item,blocked) < 0)) blocked = item;
    }
    // A full window of failing or resource-gated queues can hide all
    // other work even when retryMs is much shorter than the walk period.
    // Rotate the next ready window by identity after such a stall.
    retrying = Boolean(blocked);
    if (blocked || last) cursor = (blocked ?? last).group.id;
    now = time;
    rebuild();
  }

  function select(changes) {
    for (const item of changes) {
      if (!item.group.discovered) continue;
      if (!item.row) kept.delete(item.group);
      else {
        kept.set(item.group, item);
        heap.push(item);
      }
    }
    const displaced = new Set();
    while (kept.size > limit) {
      const item = heap.pop();
      if (kept.get(item.group) !== item) continue;
      kept.delete(item.group);
      displaced.add(item.group);
    }
    // Lazy removal of superseded rows, bounded even for a single hot key.
    if (heap.length > 2 * limit) rebuild();
    if (!displaced.size) return { changes, displaced };
    const selected = changes.filter(({group}) => !displaced.has(group));
    for (const group of displaced) if (group.row) selected.push({ group });
    return { changes: selected, displaced };
  }

  function reset(groups) {
    kept.clear();
    for (const group of groups) if (group.discovered && group.row) kept.set(group, { group, row: group.row });
    rebuild();
  }
  return { begin, select, reset, forget: group => kept.delete(group), size: () => kept.size };
}

// Retain deadlines by queue identity, independently of AVL residency. No
// engines, rows or callbacks here. If even the scalar slots fill up, keep
// the latest displaced deadline as a conservative floor for unknown IDs.
export function retryWindow(limit) {
  const saved = new Map();
  const compare = (a,b) => a.at < b.at ? -1 : a.at > b.at ? 1 : 0;
  let heap = minHeap(compare), floor = 0n, overflows = 0;

  function restore(group, time) {
    const slot = saved.get(group.id);
    group.retryAt = slot?.at ?? (floor > time ? floor : 0n);
    group.failures = slot?.failures ?? 0;
  }

  function remember({id, retryAt:at, failures}, time) {
    if (at > time) {
      const slot = {id, at, failures};
      saved.set(id, slot);
      heap.push(slot);
    } else saved.delete(id);
    while (saved.size > limit) {
      const oldest = heap.pop();
      if (saved.get(oldest.id) !== oldest) continue;
      saved.delete(oldest.id);
      if (oldest.at > time) {
        if (oldest.at > floor) floor = oldest.at;
        overflows++;
      }
    }
    if (heap.length > 2 * limit) {
      heap = minHeap(compare);
      for (const slot of saved.values()) heap.push(slot);
    }
  }

  return {
    restore, remember,
    stats: () => ({ retrySlots: saved.size, retryOverflows: overflows }),
    clear() { saved.clear(); heap = minHeap(compare); floor = 0n; },
  };
}
