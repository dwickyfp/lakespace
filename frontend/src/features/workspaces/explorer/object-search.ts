type Named = { name: string; schema?: string | null };

/** `/objects/databases/{database}/objects`: every relation of a database, with its schema. */
export type DatabaseObjects = {
  tables: Named[];
  views: Named[];
  materialized_views: Named[];
};

export type ObjectKind = keyof DatabaseObjects;

export const OBJECT_KINDS: ReadonlyArray<readonly [ObjectKind, string]> = [
  ["tables", "Tables"],
  ["views", "Views"],
  ["materialized_views", "Materialized Views"],
];

/** The most objects a search lists at once. */
export const MATCH_LIMIT = 200;

export type DatabaseMatch = {
  database: string;
  /** Without `objects` the schema matched by its own name, and all of it shows. */
  schemas: Array<{ name: string; objects?: Array<{ kind: ObjectKind; name: string }> }>;
};

/**
 * The databases, schemas and objects whose names contain the term. An object
 * shows under its schema and database; a schema or database that matches by
 * its own name shows with everything in it.
 */
export function matchObjects(
  term: string,
  databases: Array<{ name: string; schemas?: Array<{ name: string }>; objects?: DatabaseObjects }>,
): { matches: DatabaseMatch[]; total: number; shown: number } {
  const needle = term.trim().toLowerCase();
  const hit = (name: string) => name.toLowerCase().includes(needle);
  const matches: DatabaseMatch[] = [];
  let total = 0;
  let shown = 0;
  for (const database of databases) {
    const found = new Map<string, Array<{ kind: ObjectKind; name: string }>>();
    for (const [kind] of OBJECT_KINDS)
      for (const object of database.objects?.[kind] ?? []) {
        if (!hit(object.name)) continue;
        total += 1;
        if (shown >= MATCH_LIMIT) continue;
        shown += 1;
        const schema = object.schema ?? "public";
        found.set(schema, [...(found.get(schema) ?? []), { kind, name: object.name }]);
      }
    const whole = hit(database.name) && !found.size;
    const schemas: DatabaseMatch["schemas"] = (database.schemas ?? [])
      .filter((schema) => whole || hit(schema.name))
      .map((schema) => ({ name: schema.name }));
    for (const [name, objects] of found)
      if (!schemas.some((schema) => schema.name === name)) schemas.push({ name, objects });
    if (whole || schemas.length) {
      const own = (whole ? 1 : 0) + schemas.filter((schema) => !schema.objects && hit(schema.name)).length;
      total += own;
      shown += own;
      matches.push({ database: database.name, schemas });
    }
  }
  return { matches, total, shown };
}
