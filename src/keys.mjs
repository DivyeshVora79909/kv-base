import { canonical, decodeDomain, fail, fingerprint } from './values.mjs';
import { normalizeScope } from './index-declaration.mjs';

// Binary tuple components stay valid UTF-8 so every adapter can use its
// existing ordered string interface. 00 00 ends text, 00 01 escapes NUL.
// Digest tags retain all 256 bits. No hash or dictionary of user keys.
const digest = /^(@next\/derived\/|@next\/producer\/)?([0-9a-f]{64})$/;
function part(value) {
  if (typeof value === 'boolean') return value ? '\x05' : '\x06';
  if (typeof value === 'bigint') return '\x07' + value.toString() + '\0';
  decodeDomain('string', value);
  const match = value.length >= 64 && digest.exec(value);
  if (match) {
    const tag = !match[1] ? '\x02' : match[1] === '@next/derived/' ? '\x03' : '\x04';
    return tag + Buffer.from(match[2], 'hex').toString('base64url');
  }
  return '\x01' + value.replaceAll('\0', '\0\x01') + '\0\0';
}
const tuple = values => values.map(part).join('');

export const definitionsKey = tenant => `definitions/${canonical(tenant)}`;
export const catalogKey = tenant => `catalog/${canonical(tenant)}`;
export const activeGenerationKey = (catalog, tenant) =>
  `engine/v1/${canonical(tenant)}/${catalog.storageId}/active`;
export const generationKey = (catalog, tenant, generation, key) =>
  generation ? `generation/v1/${canonical(tenant)}/${catalog.storageId}/${generation}/${key}` : key;
export const initialGeneration = catalog => ({ catalog: catalog.identity, generation: 0, retired: [] });
export const sourcePrefix = tenant => `source/${part(tenant)}/`;
export const sourceKey = (tenant, id) => `${sourcePrefix(tenant)}${part(id)}`;
export const space = (kind, catalog, tenant) =>
  `${kind}/${part(tenant)}${part(catalog.storageId ?? catalog.identity)}/`;
export const allRootsPrefix = (catalog, tenant) => space('root', catalog, tenant);
export const allNodesPrefix = (catalog, tenant) => space('node', catalog, tenant);
export const allIncomingPrefix = (catalog, tenant) => space('incoming', catalog, tenant);
// Every owner can be probed independently. No counter is shared by writers.
export const ownersPrefix = (catalog, tenant) => space('owner', catalog, tenant);
export const ownerPrefix = (catalog, tenant, owner) => `${ownersPrefix(catalog, tenant)}${part(owner)}/`;
export const ownerKey = (catalog, record) =>
  ownerPrefix(catalog, record.tenant, record.owner) + part(record.id);
export const allClaimsPrefix = (catalog, tenant) => space('claim', catalog, tenant);
function scopeParts(catalog, scope) {
  scope = normalizeScope(catalog, scope);
  const view = scope && Object.hasOwn(catalog.views, scope.view) && catalog.views[scope.view];
  if (!view || !Array.isArray(scope.partition) || scope.partition.length !== view.contract.partition.length)
    fail('INVALID_SCOPE', 'Unknown view or incompatible partition');
  decodeDomain('id', scope.tenant);
  return [scope.view, decodeDomain(view.contract.partition, scope.partition)];
}
// Compact deterministic 64-bit view tag: shortens physical root/node keys
// without renumbering existing indexes when new models are added later.
function viewPart(catalog, view) {
  if (catalog.compactIds) {
    return '\x08' + Buffer.from(fingerprint(view).slice(0, 16), 'hex').toString('base64url');
  }
  return part(view);
}

// Group roots eligible for scheduling without writing a second directory.
export const timedRootsPrefix = (catalog, tenant) => allRootsPrefix(catalog, tenant) + 'timed/';
export const indexRootsPrefix = (catalog, tenant, view) =>
  (catalog.indexes?.[view]?.timed ? timedRootsPrefix : allRootsPrefix)(catalog, tenant) + viewPart(catalog, view) + '/';

// Place the common owner dimension last in root keys only. The public
// partition tuple and the AVL comparison order always stay as declared.
// Packed classes store a shared container under `pack/<packKey>/`, so owner
// prefix scans do not apply directly to packed views.
export function ownerRootsPrefix(catalog, tenant, view, base, position) {
  if (catalog.indexes[view]?.packKey !== undefined) return;
  if (catalog.indexes[view].rootOwner !== position) return;
  return indexRootsPrefix(catalog, tenant, view) + tuple(base.filter((_, i) => i !== position));
}
export function rootKey(catalog, scope) {
  const [view, partition] = scopeParts(catalog, scope);
  const position = catalog.indexes?.[view]?.rootOwner;
  if (position !== undefined) partition.push(...partition.splice(position, 1));
  return indexRootsPrefix(catalog, scope.tenant, view) + tuple(partition);
}
export const occurrenceToken = occurrence => part(occurrence.sourceId) + part(occurrence.slot);
export function sourcePartFromToken(token) {
  if (typeof token !== 'string' || !token.length) fail('CORRUPT_STATE', 'Invalid occurrence token');
  const tag = token[0];
  if (tag === '\x02' || tag === '\x03' || tag === '\x04') return token.slice(0, 44);
  if (tag === '\x01') {
    for (let i = 1; i < token.length; i++) {
      if (token[i] === '\0') {
        if (token[i + 1] === '\0') return token.slice(0, i + 2);
        if (token[i + 1] === '\x01') {
          i++;
          continue;
        }
        fail('CORRUPT_STATE', 'Malformed occurrence token');
      }
    }
  }
  fail('CORRUPT_STATE', 'Unsupported occurrence token');
}
export const packedRootKey = (catalog, tenant, packKey, partition) =>
  `${allRootsPrefix(catalog, tenant)}pack/${part(packKey)}/${tuple(partition)}`;
export const packedRootsPrefix = (catalog, tenant, packKey) =>
  `${allRootsPrefix(catalog, tenant)}pack/${part(packKey)}/`;
export const packedNodeKey = (catalog, tenant, packKey, partition, token) =>
  `${allNodesPrefix(catalog, tenant)}pack/${part(packKey)}/${tuple(partition)}/${sourcePartFromToken(token)}`;
export const packedNodesPrefix = (catalog, tenant, packKey) =>
  `${allNodesPrefix(catalog, tenant)}pack/${part(packKey)}/`;
export function physicalRootKey(catalog, scope) {
  scope = normalizeScope(catalog, scope);
  const idx = catalog.indexes?.[scope.view];
  if (idx?.packKey !== undefined) {
    const partition = decodeDomain(catalog.views[scope.view].contract.partition, scope.partition);
    return packedRootKey(catalog, scope.tenant, idx.packKey, partition);
  }
  return rootKey(catalog, scope);
}
export function readPhysicalHeader(catalog, view, raw) {
  if (raw === undefined) return undefined;
  const idx = catalog.indexes?.[view];
  if (idx?.packKey !== undefined) {
    if (!raw || typeof raw !== 'object' || Array.isArray(raw)) fail('CORRUPT_STATE', 'Invalid packed root container');
    return Object.hasOwn(raw, view) ? raw[view] : undefined;
  }
  return raw;
}
export const indexNodesPrefix = (catalog, tenant, view) => allNodesPrefix(catalog, tenant) + viewPart(catalog, view) + '/';
export function nodeKey(catalog, scope, token) {
  const [view, partition] = scopeParts(catalog, scope);
  return indexNodesPrefix(catalog, scope.tenant, view) + tuple(partition) + '/' + token;
}
export const incomingPrefix = (catalog, tenant, targetId) =>
  `${allIncomingPrefix(catalog, tenant)}${part(targetId)}/`;
export const incomingKey = (catalog, tenant, targetId, occurrence) =>
  `${incomingPrefix(catalog, tenant, targetId)}${occurrenceToken(occurrence)}/${occurrence.position}`;
export const claimKey = (catalog, tenant, model, slot, values) =>
  `${allClaimsPrefix(catalog, tenant)}${canonical([model, slot, values])}`;

export const reactivePrefix = (catalog, tenant) => space('reactive/v1', catalog, tenant);
export const routesPrefix = (catalog, tenant) => space('routes/v1', catalog, tenant);
export const producerPrefix = (catalog, tenant) => `${reactivePrefix(catalog, tenant)}producer/`;
export const producerKey = (catalog, tenant, id) => `${producerPrefix(catalog, tenant)}${part(id)}`;
export const reservationPrefix = (catalog, tenant) => `${reactivePrefix(catalog, tenant)}reservation/`;
export const reservationKey = (catalog, tenant, id) => `${reservationPrefix(catalog, tenant)}${part(id)}`;
export const potentialOwnerPrefix = (catalog, tenant) => `${reactivePrefix(catalog, tenant)}owner/`;
export const potentialOwnerKey = (catalog, tenant, id) =>
  `${potentialOwnerPrefix(catalog, tenant)}${part(id)}`;
