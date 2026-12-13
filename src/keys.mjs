import { canonical, decodeDomain, fail } from './values.mjs';
import { normalizeScope } from './index-declaration.mjs';

export const definitionsKey = tenant => `definitions/${canonical(tenant)}`;
export const catalogKey = tenant => `catalog/${canonical(tenant)}`;
export const activeGenerationKey = (catalog, tenant) => `engine/v1/${canonical(tenant)}/${catalog.storageId}/active`;
export const initialGeneration = catalog => ({catalog: catalog.identity, generation: 0, retired: []});
export const sourcePrefix = tenant => `source/${canonical(tenant)}/`;
export const sourceKey = (tenant, id) => `${sourcePrefix(tenant)}${canonical(id)}`;
const space = (kind, catalog, tenant) => `${kind}/${canonical(tenant)}/${catalog.storageId ?? catalog.identity}/`;
export const allRootsPrefix = (catalog, tenant) => space('root', catalog, tenant);
export const allNodesPrefix = (catalog, tenant) => space('node', catalog, tenant);
export const allIncomingPrefix = (catalog, tenant) => space('incoming', catalog, tenant);
// Every owner can be probed independently. No counter is shared by writers.
export const ownersPrefix = (catalog, tenant) => space('owner', catalog, tenant);
export const ownerPrefix = (catalog, tenant, owner) => `${ownersPrefix(catalog,tenant)}${canonical(owner)}/`;
export const ownerKey = (catalog, record) => ownerPrefix(catalog, record.tenant, record.owner) + canonical(record.id);
export const allClaimsPrefix = (catalog, tenant) => space('claim', catalog, tenant);
function scopeParts(catalog, scope) {
  scope = normalizeScope(catalog, scope);
  const view = scope && Object.hasOwn(catalog.views, scope.view) && catalog.views[scope.view];
  if (!view || !Array.isArray(scope.partition) || scope.partition.length !== view.contract.partition.length) fail('INVALID_SCOPE', 'Unknown view or incompatible partition');
  decodeDomain('id', scope.tenant);
  return [scope.view, scope.partition.map((value, index) => decodeDomain(view.contract.partition[index], value))];
}
// Group roots eligible for scheduling without writing a second directory.
export const timedRootsPrefix = (catalog,tenant) => allRootsPrefix(catalog,tenant)+'timed/';
export const indexRootsPrefix = (catalog,tenant,view) =>
  (catalog.indexes?.[view]?.timed ? timedRootsPrefix : allRootsPrefix)(catalog,tenant)+canonical(view)+'/';
export function rootKey(catalog, scope) {
  const [view,partition]=scopeParts(catalog,scope);
  return indexRootsPrefix(catalog,scope.tenant,view)+canonical(partition);
}
export const occurrenceToken = occurrence => canonical([occurrence.sourceId, occurrence.slot]);
// Nodes encode [view, partition] as a canonical tuple. Keep the outer
// array open at the comma so similarly named indexes cannot overlap.
export const indexNodesPrefix = (catalog,tenant,view) =>
  allNodesPrefix(catalog,tenant) + canonical([view]).slice(0,-2) + ',';
export const nodeKey = (catalog, scope, token) => `${allNodesPrefix(catalog, scope.tenant)}${canonical(scopeParts(catalog, scope))}/${token}`;
export const incomingPrefix = (catalog, tenant, targetId) => `${allIncomingPrefix(catalog, tenant)}${canonical(targetId)}/`;
export const incomingKey = (catalog, tenant, targetId, occurrence) => `${incomingPrefix(catalog, tenant, targetId)}${canonical([occurrence.sourceId, occurrence.slot, occurrence.position])}`;
export const claimKey = (catalog, tenant, model, slot, values) => `${allClaimsPrefix(catalog, tenant)}${canonical([model, slot, values])}`;

export const reactivePrefix = (catalog, tenant) => `reactive/v1/${canonical(tenant)}/${catalog.storageId ?? catalog.identity}/`;
export const producerPrefix = (catalog, tenant) => `${reactivePrefix(catalog, tenant)}producer/`;
export const producerKey = (catalog, tenant, id) => `${producerPrefix(catalog, tenant)}${canonical(id)}`;
export const reservationPrefix = (catalog, tenant) => `${reactivePrefix(catalog, tenant)}reservation/`;
export const reservationKey = (catalog, tenant, id) => `${reservationPrefix(catalog, tenant)}${canonical(id)}`;
export const potentialOwnerPrefix = (catalog, tenant) => `${reactivePrefix(catalog, tenant)}owner/`;
export const potentialOwnerKey = (catalog, tenant, id) => `${potentialOwnerPrefix(catalog, tenant)}${canonical(id)}`;
