import { normalizeScope } from './index-declaration.mjs';
import { decodeDomain, fail } from './values.mjs';
import { rootKey, nodeKey, occurrenceToken, packedRootKey, packedNodeKey } from './keys.mjs';
import { compareKey, belowRange, aboveRange, containsRange } from './range.mjs';

const corrupt = () => fail('CORRUPT_STATE', 'Invalid ordered stream tree');

/** Internal same-snapshot inorder iterator. The caller supplies normalized cuts
 * and a budgeted fetch(keys, nodes) operation. A persistent stack avoids seeking
 * from the root for every row; loaded nodes and pending heads are never refetched.
 * Pruned subtrees remain the independent full checker's responsibility.
 */
export async function createOrderedStream(catalog, scope, range, fetch, components) {
  scope = normalizeScope(catalog, scope);
  const packKey = catalog.indexes?.[scope.view]?.packKey;
  const headerKey = packKey
    ? packedRootKey(catalog, scope.tenant, packKey, scope.partition)
    : rootKey(catalog, scope);
  const fixedScope = structuredClone(scope),
    cuts = structuredClone(range);
  const domain = catalog.views[scope.view].contract.order;
  const compare = (a, b) => compareKey(domain, a, b);
  const headers = await fetch([headerKey], false);
  if (!Array.isArray(headers) || headers.length !== 1) corrupt();
  const rawHeader = headers[0];
  const header = packKey
    ? rawHeader === undefined
      ? undefined
      : rawHeader && typeof rawHeader === 'object' && Object.hasOwn(rawHeader, scope.view)
        ? rawHeader[scope.view]
        : undefined
    : rawHeader;
  if (
    header !== undefined &&
    (!header || typeof header.head !== 'string' || typeof header.revision !== 'string')
  )
    corrupt();
  const parents = new Set(),
    stack = [];
  let pending = header === undefined ? null : { token: header.head };
  if (pending) parents.add(pending.token);
  let reading = false;

  async function load(item) {
    let node;
    const key = packKey
      ? packedNodeKey(catalog, fixedScope.tenant, packKey, fixedScope.partition, item.token)
      : nodeKey(catalog, fixedScope, item.token);
    const values = await fetch([key], true);
    if (!Array.isArray(values) || values.length !== 1) corrupt();
    const rawNode = values[0];
    node = packKey
      ? rawNode && typeof rawNode === 'object' && Object.hasOwn(rawNode, fixedScope.view)
        ? rawNode[fixedScope.view]
        : undefined
      : rawNode;
    try {
      if (
        !node ||
        occurrenceToken(node) !== item.token ||
        !Number.isSafeInteger(node.height) ||
        node.height < 1 ||
        !Number.isSafeInteger(node.size) ||
        node.size < 1 ||
        ![node.left, node.right].every(link => link === null || typeof link === 'string')
      )
        corrupt();
      decodeDomain(domain, node.order);
      decodeDomain('id', node.sourceId);
      decodeDomain('string', node.slot);
    } catch {
      corrupt();
    }
    // Claim links even when their subtrees will be pruned. A loaded branch
    // cannot link back to an ancestor or share a child with another branch.
    for (const token of [node.left, node.right]) {
      if (token === null) continue;
      if (parents.has(token)) corrupt();
      parents.add(token);
    }
    if (node.left === null && node.right === null && (node.height !== 1 || node.size !== 1)) corrupt();
    if (
      (item.lower && compare(node, item.lower) <= 0) ||
      (item.upper && compare(node, item.upper) >= 0) ||
      (item.parent && (node.height >= item.parent.height || node.size >= item.parent.size))
    )
      corrupt();
    return node;
  }

  // A lexicographic subtree bounds component i only while both enclosing
  // keys agree on all earlier components. A gap in the prefix ends that proof.
  function disjoint({ lower, upper }) {
    for (let i = 0; i < components.length; i++) {
      const range = components[i];
      if (
        range &&
        ((lower && aboveRange(domain[i], { order: lower.order[i] }, range)) ||
          (upper && belowRange(domain[i], { order: upper.order[i] }, range)))
      )
        return true;
      if (!lower || !upper || lower.order[i] !== upper.order[i]) break;
    }
    return false;
  }

  const rightOf = ({ node, upper }) =>
    node.right === null ? null : { token: node.right, lower: node, upper, parent: node };
  async function next(before) {
    if (reading) fail('INVALID_READ', 'Ordered stream advances must be sequential');
    reading = true;
    try {
      // A monotone lower cut can discard an entire pending left branch
      // and its pivot, even when the pivot has many equal leading fields.
      while (before && stack.length && before(stack.at(-1).node)) pending = rightOf(stack.pop());
      for (;;) {
        while (pending) {
          if (components && disjoint(pending)) {
            pending = null;
            break;
          }
          const item = pending,
            node = await load(item);
          if ((before && before(node)) || belowRange(domain, node, cuts)) {
            pending = rightOf({ node, upper: item.upper });
          } else if (aboveRange(domain, node, cuts)) {
            pending =
              node.left === null ? null : { token: node.left, lower: item.lower, upper: node, parent: node };
          } else {
            stack.push({ node, upper: item.upper });
            pending =
              node.left === null ? null : { token: node.left, lower: item.lower, upper: node, parent: node };
          }
        }
        const item = stack.pop();
        if (!item) return undefined;
        pending = rightOf(item);
        if (
          !components ||
          components.every(
            (range, i) => !range || containsRange(domain[i], { order: item.node.order[i] }, range),
          )
        )
          return item.node;
      }
    } finally {
      reading = false;
    }
  }
  return { next, revision: header?.revision ?? null };
}
