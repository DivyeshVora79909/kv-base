import { activityIndexes, activityRecords, structuralActivityDefinition } from './structural.mjs';

export const movementIndex = activityIndexes.ownerEffective;

export function authorizedDefinition() {
  const definition = structuredClone(structuralActivityDefinition);
  definition.name = 'authorized-activity';
  definition.models.movement.access = true;
  definition.models.resource.access = true;
  return definition;
}

export function authorizedRecords() {
  // Alice can update her own contribution and read the team contribution.
  return activityRecords().map(record => record.id === 'add' ? {...record,owner:'alice'} : record);
}

export function authorityDefinition() {
  const principal = (id, kind, parents, resources = {}, admin = false) => ({
    id, kind, parents, active: true, grants: { admin, resources },
  });
  return { tenant: 'tenant', principals: [
    principal('tenant', 'tenant', []),
    principal('administrator', 'user', ['tenant'], {}, true),
    principal('team', 'group', ['tenant'], {
      movement: ['read', 'create', 'update'], resource: ['read', 'use'],
    }),
    principal('alice', 'user', ['team']),
    principal('other-team', 'group', ['tenant']),
  ] };
}
