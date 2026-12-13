import { prepareCatalog } from '../../src/catalog.mjs';
import { catalog as original } from './bulk-entries.mjs';

export const added = ['Entry', ['group'], ['tie', 'at']];
export function extension(base = original, options = {}) {
  const definition = structuredClone(base.definition);
  const model = definition.models.Entry;
  model.indexes.push({ ...model.indexes[0], orderFields: added[2], ...options });
  model.memberships.push({
    ...model.memberships[0],
    slot: 'inverted',
    index: added,
    order: [{ field: 'tie' }, { field: 'at' }],
  });
  return definition;
}
export const extended = prepareCatalog(extension());
