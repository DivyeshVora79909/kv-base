import { minHeap } from './min-heap.mjs';
import { randomBytes } from 'node:crypto';
import { forBatches, readBatches } from './kv-data.mjs';
import { canonical, decodeDomain, fail } from './values.mjs';
import { compareKey, normalizeRange, belowRange, aboveRange } from './range.mjs';
import { rootKey, nodeKey, occurrenceToken } from './keys.mjs';
import { normalizeScope } from './index-declaration.mjs';
import { createPackedOverlay, packedReadTx } from './packed-storage.mjs';
import { packedRootKey } from './keys.mjs';

function enter(seen, token) {
  if (seen.has(token)) fail('CORRUPT_STATE', 'Cyclic tree traversal');
  seen.add(token);
}

function context(tx, catalog, scope, writes) {
  scope = normalizeScope(catalog, scope);
  const view = catalog.views[scope.view];
  if (!view) fail('INVALID_VIEW', 'Unknown view');
  if (!writes && catalog.indexes?.[scope.view]?.packKey) tx = packedReadTx(tx, catalog, scope);
  const contract = view.contract;
  // One edit owns the nodes on its search path. Rotations and summary updates
  // can reuse them, including freshly saved children. Never share across edits.
  const nodes = writes ? new Map() : undefined;
  const prefix=nodeKey(catalog,scope,'');
  const key=token=>prefix+token;
  const remember=(token,node)=>{
    if (!node || occurrenceToken(node) !== token || !Number.isSafeInteger(node.height) || node.height < 1 || !Number.isSafeInteger(node.size) || node.size < 1 || ![node.left,node.right].every(link => link === null || typeof link === 'string')) fail('CORRUPT_STATE', 'Missing or mismatched tree node');
    nodes?.set(token, node);
    return node;
  };
  const get = async token => {
    if (token === null) return undefined;
    if (typeof token !== 'string') fail('CORRUPT_STATE', 'Invalid tree link');
    if (nodes?.has(token)) return nodes.get(token);
    const node = await tx.get(key(token));
    return remember(token,node);
  };
  const children = async links => {
    const missing=[...new Set(links.filter(token=>token!==null && !nodes.has(token)))];
    const rows=await readBatches(tx,missing.map(key));
    missing.forEach((id,i)=>remember(id,rows[i]));
    return links.map(id=>nodes.get(id));
  };
  const identity = () => Object.assign(Object.create(null), Object.fromEntries(Object.entries(contract.aggregates).map(([k,a]) => [k,a.implementation.identity()])));
  const combine = (a,b) => Object.assign(Object.create(null), Object.fromEntries(Object.entries(contract.aggregates).map(([k,v]) => [k,v.implementation.combine(a[k], b[k])])));
  const compare = (a,b) => compareKey(contract.order,a,b);
  const save = async (n, children) => {
    const [l,r] = children ?? await Promise.all([get(n.left),get(n.right)]);
    n.height = 1 + Math.max(l?.height ?? 0,r?.height ?? 0);
    n.size = 1 + (l?.size ?? 0) + (r?.size ?? 0);
    if (!Number.isSafeInteger(n.size)) fail('COUNT_OVERFLOW', 'Tree size exceeds safe integer');
    n.aggregates = combine(combine(l?.aggregates ?? identity(),n.contributions),r?.aggregates ?? identity());
    const token = occurrenceToken(n);
    writes.set(token,n);
    nodes.set(token,n);
    return n;
  };
  const rotate = async (n, direction) => {
    const other = direction === 'left' ? 'right' : 'left';
    const child = await get(n[other]);
    n[other] = child[direction];
    child[direction] = occurrenceToken(n);
    await save(n); await save(child);
    return child;
  };
  const balance = async n => {
    const [l,r] = await Promise.all([get(n.left),get(n.right)]);
    if ((l?.height ?? 0) - (r?.height ?? 0) > 1) {
      const [ll,lr] = await Promise.all([get(l.left),get(l.right)]);
      if ((lr?.height ?? 0) > (ll?.height ?? 0)) n.left = occurrenceToken(await rotate(l,'left'));
      return rotate(n,'right');
    }
    if ((r?.height ?? 0) - (l?.height ?? 0) > 1) {
      const [rl,rr] = await Promise.all([get(r.left),get(r.right)]);
      if ((rl?.height ?? 0) > (rr?.height ?? 0)) n.right = occurrenceToken(await rotate(r,'right'));
      return rotate(n,'left');
    }
    return save(n,[l,r]);
  };
  return {get,key,children,identity,combine,compare,save,balance,contract};
}
export async function readRoot(tx,catalog,scope) {
  scope = normalizeScope(catalog, scope);
  if (catalog.indexes?.[scope.view]?.packKey) tx = packedReadTx(tx, catalog, scope);
  const header = await tx.get(rootKey(catalog,scope));
  if (header === undefined) return undefined;
  if (!header || typeof header.head !== 'string') fail('CORRUPT_STATE', 'Invalid root header');
  return context(tx,catalog,scope).get(header.head);
}
// Persistent roots carry the complete fold. Pointer-only trees (including
// the volatile forest) still keep that information in the first node.
export async function readTreeSummary(tx, catalog, scope, c = context(tx, catalog, scope)) {
  scope = normalizeScope(catalog, scope);
  if (catalog.indexes?.[scope.view]?.packKey) tx = packedReadTx(tx, catalog, scope);
  const key = rootKey(catalog, scope),
    header = await tx.get(key);
  if (header === undefined) return { size: 0, aggregates: c.identity() };
  const corrupt = () => fail('CORRUPT_STATE', 'Invalid root summary');
  if (!header || typeof header.head !== 'string' || !header.head.length) corrupt();
  const fields = Object.keys(header).length;
  if (fields === 1) {
    const node = await c.get(header.head);
    return { size: node.size, aggregates: node.aggregates };
  }
  const { aggregates, partition, revision, size } = header;
  if (
    fields !== 5 ||
    !Number.isSafeInteger(size) ||
    size < 1 ||
    typeof revision !== 'string' ||
    !/^[0-9a-f]{32}$/.test(revision) ||
    !aggregates ||
    typeof aggregates !== 'object' ||
    ![Object.prototype, null].includes(Object.getPrototypeOf(aggregates)) ||
    Object.keys(aggregates).length !== Object.keys(c.contract.aggregates).length ||
    Object.keys(c.contract.aggregates).some(name => !Object.hasOwn(aggregates, name))
  )
    corrupt();
  try {
    if (rootKey(catalog, { ...scope, partition }) !== key) corrupt();
  } catch {
    corrupt();
  }
  return { size, aggregates };
}

async function setHead(tx,catalog,scope,before,after) {
  if (before === after) return;
  if (after === null) await tx.delete(rootKey(catalog,scope));
  else await tx.set(rootKey(catalog,scope),{head:after});
}
// Group projected occurrences without losing repeated membership slots.
export function partitionEdits(catalog, originalRevisions, onHeader) {
  const partitions = new Map();
  const packed = new Map();
  function collect(rows, side, changed) {
    for (const row of rows) {
      const { tenant, view, partition } = row;
      const packKey = catalog.indexes?.[view]?.packKey;
      if (packKey !== undefined) {
        const pKey = packedRootKey(catalog, tenant, packKey, partition);
        let group = packed.get(pKey);
        if (!group) {
          group = { tenant, packKey, partition, views: new Map() };
          packed.set(pKey, group);
        }
        let item = group.views.get(view);
        if (!item) {
          item = { scope: { tenant, view, partition }, before: [], after: [] };
          group.views.set(view, item);
        }
        item[side].push(row);
        if (changed) item.changed = true;
        continue;
      }
      const key = rootKey(catalog, row);
      if (!partitions.has(key))
        partitions.set(key, { scope: { tenant, view, partition }, before: [], after: [] });
      const group = partitions.get(key);
      group[side].push(row);
      if (changed) group.changed = true;
    }
  }
  return {
    add(before, after, changed = false) {
      collect(before, 'before', changed);
      collect(after, 'after', changed);
    },
    async apply(tx) {
      // Disjoint roots own disjoint node keys. Overlap their I/O within this
      // transaction, draining the entire batch before validation or rollback.
      const edit = ({ scope, before, after, changed }) =>
        editPartition(tx, catalog, scope, before, after, originalRevisions, changed, onHeader);
      const editPacked = async ({ tenant, packKey, partition, views }) => {
        const overlay = createPackedOverlay(tx, catalog, tenant, packKey, partition);
        for (const { scope, before, after, changed } of views.values()) {
          await editPartition(overlay.viewTx(scope), catalog, scope, before, after, originalRevisions, changed, onHeader);
        }
        await overlay.flush();
      };
      const tasks = [
        ...[...partitions.values()].map(item => () => edit(item)),
        ...[...packed.values()].map(item => () => editPacked(item)),
      ];
      if (tasks.length === 1) return tasks[0]();
      await forBatches(tasks, 8, fn => fn());
    },
  };
}

/** One transaction, one partition. All occurrences come from validated projections.
 * Split the sorted edit run at each existing pivot. Unaffected subtrees keep
 * their head. Process a frontier together, then join from the leaves upwards.
 * A move removes its old key before the stable token gets its new position.
 */
export async function editPartition(tx,catalog,scope,before,after,originalRevisions,sourceChanged,onHeader) {
  const header=await tx.get(rootKey(catalog,scope));
  if (header!==undefined && (!header || typeof header.head!=='string')) fail('CORRUPT_STATE','Invalid root header');
  const writes=new Map(), c=context(tx,catalog,scope,writes);
  const token=node=>node ? occurrenceToken(node) : null;
  const height=node=>node?.height ?? 0;
  const corrupt=()=>fail('CORRUPT_STATE','Missing, duplicate or inconsistent AVL occurrence');
  const next=new Map(after.map(row=>[token(row),row]));
  if (next.size!==after.length) corrupt();
  const old=before.map(row=>{
    const id=token(row), replacement=next.get(id);
    if (replacement && !c.compare(row,replacement)) {
      next.delete(id);
      return {row,replacement};
    }
    return {row};
  });
  let root=await c.get(header?.head ?? null);

  // Join descends only the inner spine of the taller tree. Once heights
  // differ by at most one, insert the pivot and repair on the way back.
  async function join(left,pivot,right) {
    if (Math.abs(height(left)-height(right))<=1) {
      pivot.left=token(left); pivot.right=token(right);
      return c.save(pivot,[left,right]);
    }
    const taller=height(left)>height(right)?left:right;
    const side=taller===left?'right':'left';
    const inner=await c.get(taller[side]);
    if (height(inner)>=taller.height) corrupt();
    taller[side]=token(taller===left ? await join(inner,pivot,right) : await join(left,pivot,inner));
    return c.balance(taller);
  }
  async function detachMin(node) {
    if (node.left===null) return [node, await c.get(node.right)];
    const child=await c.get(node.left);
    if (child.height>=node.height) corrupt();
    const [pivot,rest]=await detachMin(child);
    node.left=token(rest);
    return [pivot,await c.balance(node)];
  }
  async function concat(left,right) {
    if (!left || !right) return left ?? right;
    const [pivot,rest]=await detachMin(right);
    return join(left,pivot,rest);
  }

  async function merge(edits,inserting) {
    edits.sort((a,b)=>c.compare(a.row,b.row));
    async function build(lo,hi) {
      if (lo===hi) return;
      const mid=lo+Math.floor((hi-lo)/2);
      const {sourceId,slot,order,contributions}=edits[mid].row;
      const left=await build(lo,mid), right=await build(mid+1,hi);
      return join(left,{sourceId,slot,order,contributions},right);
    }
    const top={node:root,lo:0,hi:edits.length}, visited=[], seen=new Set();
    let level=[top];
    while (level.length) {
      const levelStart=visited.length, links=[], children=[];
      for (const part of level) {
        const {node,lo,hi}=part;
        if (!node) {
          if (!inserting) corrupt();
          part.result=await build(lo,hi);
          part.changed=true;
          continue;
        }
        enter(seen,token(node));
        let low=lo,high=hi;
        while (low<high) {
          const mid=low+Math.floor((high-low)/2);
          if (c.compare(edits[mid].row,node)<0) low=mid+1;
          else high=mid;
        }
        const hit=low<hi && !c.compare(edits[low].row,node);
        if (hit) {
          const {row,replacement}=edits[low];
          const prior=canonical(node.contributions);
          if (inserting || canonical(row.contributions)!==prior) corrupt();
          if (!replacement) part.remove=true;
          else if (canonical(replacement.contributions)!==prior) {
            node.contributions=replacement.contributions;
            part.changed=true;
          }
        }
        part.left={lo,hi:low};
        part.right={lo:low+Number(hit),hi};
        visited.push(part);
        links.push(node.left,node.right);
      }
      const loaded=await c.children(links);
      for (let i=0;i<links.length;i+=2) {
        const part=visited[levelStart+i/2];
        for (const [side,node] of [[part.left,loaded[i]],[part.right,loaded[i+1]]]) {
          if (height(node)>=part.node.height) corrupt();
          side.node=node;
          if (side.lo<side.hi) children.push(side);
          else side.result=node;
        }
      }
      level=children;
    }
    for (const part of visited.reverse()) {
      const {node,left,right}=part;
      part.changed=part.changed || part.remove || left.changed || right.changed;
      if (!part.changed) part.result=node;
      else if (part.remove) {
        writes.set(token(node),undefined);
        part.result=await concat(left.result,right.result);
      } else part.result=await join(left.result,node,right.result);
    }
    root=top.result;
  }
  if (old.length) await merge(old,false);
  if (next.size) {
    const keys=[...next.keys()].filter(id=>!writes.has(id) || writes.get(id)!==undefined).map(c.key);
    if ((await readBatches(tx,keys)).some(value=>value!==undefined)) corrupt();
    await merge([...next.values()].map(row=>({row})),true);
  }
  for (const [id,node] of writes) {
    if (node) await tx.set(c.key(id),node);
    else await tx.delete(c.key(id));
  }
  // Persistent source indexes publish one compact summary per nonempty
  // partition. Payload edits also fence continuations. Internal scratch
  // trees and volatile indexes need only a head pointer.
  if (originalRevisions && (sourceChanged || writes.size)) {
    const key=canonical(scope);
    if (!originalRevisions.has(key)) originalRevisions.set(key,{scope,revision:header?.revision});
    const nextHeader = root ? {head:token(root),revision:randomBytes(16).toString('hex'),
      partition:scope.partition,size:root.size,aggregates:root.aggregates} : undefined;
    if (nextHeader) await tx.set(rootKey(catalog,scope),nextHeader);
    else await setHead(tx,catalog,scope,header?.head ?? null,null);
    onHeader?.(key,scope,header,nextHeader);
  } else await setHead(tx,catalog,scope,header?.head ?? null,token(root));
}
export async function treeGet(tx,catalog,scope,key) {
  const c=context(tx,catalog,scope);
  decodeDomain(c.contract.order,key.order); decodeDomain('id',key.sourceId); decodeDomain('string',key.slot);
  let n=await readRoot(tx,catalog,scope);
  const seen=new Set();
  while(n) { enter(seen,occurrenceToken(n)); const comparison=c.compare(key,n); if(!comparison)return n; n=await c.get(n[comparison<0?'left':'right']); }
}
// Count an inclusive prefix of the leading integer axis. Subtracting the
// right size avoids reading the left sibling when the whole left side fits.
export async function countThrough(tx, catalog, scope, upper) {
  const c = context(tx, catalog, scope),
    seen = new Set();
  let node = await readRoot(tx, catalog, scope),
    count = 0;
  while (node) {
    enter(seen, occurrenceToken(node));
    const included = decodeDomain('integer', node.order[0]) <= upper;
    const child = await c.get(included ? node.right : node.left);
    if (child && child.size >= node.size) fail('CORRUPT_STATE', 'Invalid subtree size');
    if (included) count += node.size - (child?.size ?? 0);
    node = child;
  }
  return count;
}

export async function treeSelect(tx,catalog,scope,rank) {
  if(!Number.isSafeInteger(rank)||rank<0) fail('INVALID_RANK','Rank must be a nonnegative safe integer');
  const c=context(tx,catalog,scope); let n=await readRoot(tx,catalog,scope);
  const seen=new Set();
  while(n) { enter(seen,occurrenceToken(n)); const l=await c.get(n.left), size=l?.size??0; if(rank===size)return n; if(rank<size)n=l;else {rank-=size+1;n=await c.get(n.right);} }
}
export async function treeAggregate(tx,catalog,scope,options={}) {
  const c=context(tx,catalog,scope), range=normalizeRange(c.contract.order,options);
  const {lower,upper}=range, seen=new Set();
  const below=n=>belowRange(c.contract.order,n,range);
  const above=n=>aboveRange(c.contract.order,n,range);
  // Once the split lies within the range, each boundary follows one spine;
  // all subtrees between those spines contribute their stored summaries.
  async function suffix(n) { if(!n)return c.identity(); enter(seen,occurrenceToken(n)); if(below(n))return suffix(await c.get(n.right)); return c.combine(c.combine(await suffix(await c.get(n.left)),n.contributions),(await c.get(n.right))?.aggregates??c.identity()); }
  async function prefix(n) { if(!n)return c.identity(); enter(seen,occurrenceToken(n)); if(above(n))return prefix(await c.get(n.left)); return c.combine(c.combine((await c.get(n.left))?.aggregates??c.identity(),n.contributions),await prefix(await c.get(n.right))); }
  if(lower===undefined&&upper===undefined)return (await readTreeSummary(tx,catalog,scope,c)).aggregates;
  let n=await readRoot(tx,catalog,scope);
  while(n) { enter(seen,occurrenceToken(n)); if(below(n))n=await c.get(n.right);else if(above(n))n=await c.get(n.left);else return c.combine(c.combine(await suffix(await c.get(n.left)),n.contributions),await prefix(await c.get(n.right))); }
  return c.identity();
}

// Split an ordered prefix into disjoint subtrees and individual pivots.
// Each subtree advertises its minimum score. Break equal scores by inorder
// position, so an expansion always leads to the next winning occurrence.
export async function bestInPrefix(tx, catalog, scope, upper, minimum, limit) {
  const c = context(tx, catalog, scope),
    seen = new Set();
  const heap = minHeap((a, b) => (a.score < b.score ? -1 : a.score > b.score ? 1 : a.offset - b.offset));
  const subtree = (node, offset) => {
    if (node) heap.push({ node, offset, score: node.aggregates[minimum], whole: true });
  };
  async function split(node, offset, whole) {
    enter(seen, occurrenceToken(node));
    const [left, right] = await Promise.all([c.get(node.left), c.get(node.right)]);
    subtree(left, offset);
    const rank = offset + (left?.size ?? 0);
    heap.push({ node, offset: rank, score: node.contributions[minimum] });
    if (whole) subtree(right, rank + 1);
    return { node: right, offset: rank + 1 };
  }
  let node = await readRoot(tx, catalog, scope),
    offset = 0;
  while (node) {
    if (aboveRange(c.contract.order, node, { upper })) {
      enter(seen, occurrenceToken(node));
      node = await c.get(node.left);
    } else ({ node, offset } = await split(node, offset, false));
  }
  const results = [];
  while (heap.length && results.length < limit) {
    const item = heap.pop();
    if (item.whole) await split(item.node, item.offset, true);
    else results.push(item.node);
  }
  return results;
}
