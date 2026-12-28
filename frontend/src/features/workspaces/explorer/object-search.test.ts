import { describe, expect, it } from "vitest";
import { MATCH_LIMIT, matchObjects } from "./object-search";

const relations = (tables: Array<[string, string]>, views: Array<[string, string]> = []) => ({
  tables: tables.map(([schema, name]) => ({ schema, name })),
  views: views.map(([schema, name]) => ({ schema, name })),
  materialized_views: [],
});

const lake = {
  name: "lake",
  schemas: [{ name: "sales" }, { name: "hr" }],
  objects: relations([["sales", "orders"], ["hr", "people"]], [["sales", "orders_by_day"]]),
};

describe("matchObjects", () => {
  it("lists an object under its schema and database, without the ones that do not match", () => {
    expect(matchObjects(" ORD ", [lake, { name: "other", schemas: [], objects: relations([]) }])).toEqual({
      matches: [
        {
          database: "lake",
          schemas: [
            { name: "sales", objects: [{ kind: "tables", name: "orders" }, { kind: "views", name: "orders_by_day" }] },
          ],
        },
      ],
      total: 2,
      shown: 2,
    });
  });

  it("shows a schema or a database that matches by its own name whole", () => {
    expect(matchObjects("hr", [lake]).matches).toEqual([{ database: "lake", schemas: [{ name: "hr" }] }]);
    expect(matchObjects("lak", [lake]).matches).toEqual([
      { database: "lake", schemas: [{ name: "sales" }, { name: "hr" }] },
    ]);
  });

  it("matches database names while their objects still load", () => {
    expect(matchObjects("lake", [{ name: "lake" }]).matches).toEqual([{ database: "lake", schemas: [] }]);
  });

  it("stops at the limit and still counts every match", () => {
    const many = relations(Array.from({ length: MATCH_LIMIT + 5 }, (_, index) => ["sales", `t_${index}`]));
    const found = matchObjects("t_", [{ name: "lake", schemas: [{ name: "sales" }], objects: many }]);
    expect(found.matches[0].schemas[0].objects).toHaveLength(MATCH_LIMIT);
    expect(found).toMatchObject({ total: MATCH_LIMIT + 5, shown: MATCH_LIMIT });
  });

  it("finds nothing for a name no database has", () => {
    expect(matchObjects("zzz", [lake])).toEqual({ matches: [], total: 0, shown: 0 });
  });
});
