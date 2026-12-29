import { decodeDomain, fail } from './values.mjs';
import { packedRootKey, packedNodeKey, rootKey, nodeKey } from './keys.mjs';

const isContainer = v =>
  v !== undefined &&
  v !== null &&
  typeof v === 'object' &&
  !Array.isArray(v) &&
  [Object.prototype, null].includes(Object.getPrototypeOf(v));

/** Transparent read adapter for one ordering inside a physically packed class.
 * Maps logical rootKey/nodeKey reads to the shared packed KV container.
 */
export function packedReadTx(tx, catalog, scope) {
  const index = catalog.indexes?.[scope.view];
  if (!index?.packKey) return tx;
  const { packKey } = index;
  const view = scope.view;
  const logicalRoot = rootKey(catalog, scope);
  const logicalNodePrefix = nodeKey(catalog, scope, '');
  const partition = decodeDomain(index.contract.partition, scope.partition);
  const pRoot = packedRootKey(catalog, scope.tenant, packKey, partition);

  function mapKey(key) {
    if (key === logicalRoot) return pRoot;
    if (key.startsWith(logicalNodePrefix)) {
      const token = key.slice(logicalNodePrefix.length);
      return packedNodeKey(catalog, scope.tenant, packKey, partition, token);
    }
    return null;
  }
  function extract(container) {
    if (container === undefined) return undefined;
    if (!isContainer(container)) fail('CORRUPT_STATE', 'Invalid packed container');
    return Object.hasOwn(container, view) ? container[view] : undefined;
  }

  return {
    ...tx,
    async get(key) {
      const physical = mapKey(key);
      if (physical === null) return tx.get(key);
      return extract(await tx.get(physical));
    },
    async getMany(keys) {
      const mapped = keys.map(mapKey);
      const physKeys = keys.map((k, i) => mapped[i] ?? k);
      const values = await tx.getMany(physKeys);
      return values.map((v, i) => (mapped[i] === null ? v : extract(v)));
    },
  };
}

/** Shared in-memory overlay for editing all orderings of a packed class in one
 * partition, flushing each modified physical root or node container once.
 */
export function createPackedOverlay(tx, catalog, tenant, packKey, partition) {
  const pRoot = packedRootKey(catalog, tenant, packKey, partition);
  const cache = new Map();
  const dirty = new Set();

  async function loadPhysical(physKeys) {
    const missing = [...new Set(physKeys.filter(k => !cache.has(k)))];
    if (missing.length) {
      const rows = await tx.getMany(missing);
      missing.forEach((k, i) => {
        const val = rows[i];
        if (val !== undefined && !isContainer(val)) fail('CORRUPT_STATE', 'Invalid packed container');
        cache.set(k, val === undefined ? undefined : { ...val });
      });
    }
  }

  function viewTx(scope) {
    const view = scope.view;
    const logicalRoot = rootKey(catalog, scope);
    const logicalNodePrefix = nodeKey(catalog, scope, '');
    function mapKey(key) {
      if (key === logicalRoot) return pRoot;
      if (key.startsWith(logicalNodePrefix)) {
        const token = key.slice(logicalNodePrefix.length);
        return packedNodeKey(catalog, tenant, packKey, partition, token);
      }
      return null;
    }
    return {
      ...tx,
      async get(key) {
        const phys = mapKey(key);
        if (phys === null) return tx.get(key);
        await loadPhysical([phys]);
        const container = cache.get(phys);
        return container && Object.hasOwn(container, view) ? container[view] : undefined;
      },
      async getMany(keys) {
        const mapped = keys.map(mapKey);
        const toLoad = mapped.filter(Boolean);
        if (toLoad.length) await loadPhysical(toLoad);
        const passthroughIdx = [],
          passthroughKeys = [];
        mapped.forEach((p, i) => {
          if (p === null) {
            passthroughIdx.push(i);
            passthroughKeys.push(keys[i]);
          }
        });
        const passthroughVals = passthroughKeys.length ? await tx.getMany(passthroughKeys) : [];
        let pOffset = 0;
        return mapped.map(phys => {
          if (phys === null) return passthroughVals[pOffset++];
          const container = cache.get(phys);
          return container && Object.hasOwn(container, view) ? container[view] : undefined;
        });
      },
      async set(key, value) {
        const phys = mapKey(key);
        if (phys === null) return tx.set(key, value);
        await loadPhysical([phys]);
        let container = cache.get(phys);
        if (!container) {
          container = Object.create(null);
          cache.set(phys, container);
        }
        container[view] = value;
        dirty.add(phys);
      },
      async delete(key) {
        const phys = mapKey(key);
        if (phys === null) return tx.delete(key);
        await loadPhysical([phys]);
        const container = cache.get(phys);
        if (container && Object.hasOwn(container, view)) {
          delete container[view];
          dirty.add(phys);
        }
      },
    };
  }

  async function flush() {
    for (const phys of dirty) {
      const container = cache.get(phys);
      if (!container || Object.keys(container).length === 0) await tx.delete(phys);
      else await tx.set(phys, { ...container });
    }
  }

  return { viewTx, flush };
}
