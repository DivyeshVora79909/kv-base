// A separate model space on the same transaction. Prefix all bounds, including
// empty scans, and keep post-commit listeners local to the owning engine.
export function namespace(tx, prefix) {
  const key = value => prefix + value;
  return {
    get: id => tx.get(key(id)),
    getMany: ids => tx.getMany(ids.map(key)),
    set: (id, value) => tx.set(key(id), value),
    delete: id => tx.delete(key(id)),
    inspect: () => tx.inspect(),
    async scan(options = {}) {
      const bounds = { ...options, prefix: key(options.prefix ?? '') };
      for (const name of ['gte', 'gt', 'lt', 'lte']) {
        if (options[name] !== undefined) bounds[name] = key(options[name]);
      }
      const rows = await tx.scan(bounds);
      return rows.map(row => ({ ...row, key: row.key.slice(prefix.length) }));
    },
  };
}
