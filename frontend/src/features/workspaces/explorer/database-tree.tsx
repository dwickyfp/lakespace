import {
  memo,
  useEffect,
  useState,
  type ButtonHTMLAttributes,
  type Dispatch,
  type KeyboardEvent,
  type ReactNode,
  type SetStateAction,
} from "react";
import { useQueries, useQuery } from "@tanstack/react-query";
import { ChevronRight, Cloud, Database, Layers, Table2 } from "../icons";
import { api } from "@/lib/api-client";
import { cn } from "@/lib/utils";
import { Button } from "@/components/ui/button";
import { LoadErrorCard } from "@/components/ui/load-error-card";
import { Skeleton } from "@/components/ui/skeleton";
import { useHostedCatalogs } from "../hosted-catalogs";
import { LAKESPACE_TABLE_MIME } from "../notebook/helpers";
import { TableItemWithPopover, TablePopoverProvider } from "../table-item-with-popover";
import type { SchemaResponse, SchemaTreeResponse } from "../types";
import {
  MATCH_LIMIT,
  OBJECT_KINDS,
  matchObjects,
  type DatabaseObjects,
  type ObjectKind,
} from "./object-search";

const NOTHING: ReadonlySet<string> = new Set();
const NO_EXPANDED: Record<string, boolean> = {};
const roleQuery = (role?: string) => (role ? `?role=${encodeURIComponent(role)}` : "");
const plural = (count: number) => (count === 1 ? "match" : "matches");

type SetSchemas = Dispatch<SetStateAction<Record<string, Array<{ name: string }>>>>;

/** Arrow keys on the tree, as the ARIA tree pattern has them. */
function onTreeKeyDown(event: KeyboardEvent<HTMLDivElement>) {
  if (event.altKey || event.ctrlKey || event.metaKey) return;
  const rows = [...event.currentTarget.querySelectorAll<HTMLElement>('[role="treeitem"]')];
  const at = rows.indexOf(document.activeElement as HTMLElement);
  if (at < 0) return;
  const row = rows[at];
  const branch = row.hasAttribute("data-branch");
  const open = row.getAttribute("aria-expanded") === "true";
  const level = Number(row.getAttribute("aria-level"));
  let next: HTMLElement | undefined;
  if (event.key === "ArrowDown") next = rows[at + 1];
  else if (event.key === "ArrowUp") next = rows[at - 1];
  else if (event.key === "Home") next = rows[0];
  else if (event.key === "End") next = rows[rows.length - 1];
  else if (event.key === "ArrowRight") {
    if (branch && !open) row.click();
    else if (branch && Number(rows[at + 1]?.getAttribute("aria-level")) > level) next = rows[at + 1];
  } else if (event.key === "ArrowLeft") {
    if (branch && open) row.click();
    else next = rows.slice(0, at).reverse().find((item) => Number(item.getAttribute("aria-level")) < level);
  } else return;
  event.preventDefault();
  next?.focus();
}

/** Explorer rows share the file tree's geometry: 28 high, 16 px icons, 16 px a level. */
const rowClass =
  "flex h-7 w-full min-w-0 items-center gap-1.5 rounded-sm pr-2 text-left type-body text-ink-secondary outline-none hover:bg-muted focus-visible:ring-2 focus-visible:ring-ring focus-visible:ring-inset";
const indent = (depth: number, leaf = false) => ({ paddingLeft: 6 + depth * 16 + (leaf ? 22 : 0) });

/** A row that opens and closes the rows under it. */
function Branch({
  depth,
  open,
  icon,
  label,
  trailing,
  children,
  ...props
}: {
  depth: number;
  open: boolean;
  icon?: ReactNode;
  label: string;
  trailing?: ReactNode;
  children: ReactNode;
} & ButtonHTMLAttributes<HTMLButtonElement>) {
  return (
    <div role="none" className="flex flex-col gap-px">
      <button
        type="button"
        role="treeitem"
        aria-level={depth + 1}
        aria-expanded={open}
        data-branch=""
        className={rowClass}
        style={indent(depth)}
        {...props}
      >
        <ChevronRight aria-hidden className={cn("size-4 shrink-0 text-muted-foreground", open && "rotate-90")} />
        {icon}
        <span className="min-w-0 flex-1 truncate">{label}</span>
        {trailing}
      </button>
      {open ? (
        <div role="group" aria-label={label} className="flex flex-col gap-px">
          {children}
        </div>
      ) : null}
    </div>
  );
}

function RowsLoading({ depth, label }: { depth: number; label: string }) {
  return (
    <div role="status" aria-label={label} className="flex h-7 items-center pr-2" style={indent(depth, true)}>
      <Skeleton className="h-3 w-24" />
    </div>
  );
}

function RowsError({ depth, label, onRetry }: { depth: number; label: string; onRetry: () => void }) {
  return (
    <div role="alert" className="flex min-h-7 flex-wrap items-center gap-x-2 pr-2 type-caption text-status-danger" style={indent(depth, true)}>
      {label}
      <Button variant="link" size="sm" className="type-caption" onClick={onRetry}>
        Try again
      </Button>
    </div>
  );
}

function RowsNote({ depth, children }: { depth: number; children: ReactNode }) {
  return (
    <p className="flex min-h-7 items-center pr-2 type-caption text-muted-foreground" style={indent(depth, true)}>
      {children}
    </p>
  );
}

/**
 * The databases the active role can read, down to their tables. While the
 * search field has text it lists the databases, schemas and objects whose
 * names match, opened up to each match.
 */
export const DatabaseTree = memo(function DatabaseTree({
  databases,
  loading,
  failed,
  retrying,
  onRetry,
  search,
  expandedDatabases,
  expandedSchemas,
  onToggleDatabase,
  onToggleSchema,
  role,
  setSchemasByDatabase,
}: {
  databases: Array<{ name: string }> | undefined;
  loading: boolean;
  failed: boolean;
  retrying: boolean;
  onRetry: () => void;
  search: string;
  expandedDatabases: Record<string, boolean>;
  expandedSchemas: Record<string, boolean>;
  onToggleDatabase: (name: string) => void;
  onToggleSchema: (key: string) => void;
  role?: string;
  setSchemasByDatabase: SetSchemas;
}) {
  if (!databases) {
    if (failed)
      return (
        <LoadErrorCard title="Databases could not load" onRetry={onRetry} retrying={retrying} healthLink={false}>
          Your files and queries are not affected.
        </LoadErrorCard>
      );
    return loading ? (
      <div role="status" aria-label="Loading databases" className="flex flex-col gap-3 px-2 py-2">
        <Skeleton className="h-3 w-32" />
        <Skeleton className="h-3 w-24" />
        <Skeleton className="h-3 w-28" />
      </div>
    ) : null;
  }
  const term = search.trim().toLowerCase();
  if (term)
    return (
      <TablePopoverProvider>
        <SearchTree term={term} databases={databases} role={role} />
      </TablePopoverProvider>
    );
  if (!databases.length)
    return <p className="px-2 py-1.5 type-caption text-muted-foreground">No databases your role can read</p>;
  return (
    <TablePopoverProvider>
      <div role="tree" aria-label="Database objects" onKeyDown={onTreeKeyDown} className="flex flex-col gap-px">
        {databases.map(({ name }) => (
          <DatabaseNode
            key={name}
            database={name}
            expanded={expandedDatabases[name] ?? false}
            // Closed databases get one constant, so opening a schema
            // re-renders only the database that holds it.
            expandedSchemas={expandedDatabases[name] ? expandedSchemas : NO_EXPANDED}
            onToggleDatabase={onToggleDatabase}
            onToggleSchema={onToggleSchema}
            role={role}
            setSchemasByDatabase={setSchemasByDatabase}
          />
        ))}
      </div>
    </TablePopoverProvider>
  );
});

function DatabaseIcon({ database }: { database: string }) {
  // A hosted warehouse (Snowflake) has the cloud glyph; other catalogs the database one (02).
  const Glyph = useHostedCatalogs().has(database) ? Cloud : Database;
  return <Glyph aria-hidden className="size-4 shrink-0 text-muted-foreground" />;
}

const SchemaIcon = () => <Layers aria-hidden className="size-4 shrink-0 text-muted-foreground" />;

const DatabaseNode = memo(function DatabaseNode({
  database,
  expanded,
  expandedSchemas,
  onToggleDatabase,
  onToggleSchema,
  role,
  setSchemasByDatabase,
}: {
  database: string;
  expanded: boolean;
  expandedSchemas: Record<string, boolean>;
  onToggleDatabase: (name: string) => void;
  onToggleSchema: (key: string) => void;
  role?: string;
  setSchemasByDatabase: SetSchemas;
}) {
  return (
    <Branch
      depth={0}
      open={expanded}
      label={database}
      icon={<DatabaseIcon database={database} />}
      onClick={() => onToggleDatabase(database)}
    >
      <DatabaseSchemas
        database={database}
        expandedSchemas={expandedSchemas}
        onToggleSchema={onToggleSchema}
        role={role}
        setSchemasByDatabase={setSchemasByDatabase}
      />
    </Branch>
  );
});

/**
 * An open database's schemas. Its query exists only while the database is
 * open, instead of one idle query per listed database.
 */
function DatabaseSchemas({
  database,
  expandedSchemas,
  onToggleSchema,
  role,
  setSchemasByDatabase,
}: {
  database: string;
  expandedSchemas: Record<string, boolean>;
  onToggleSchema: (key: string) => void;
  role?: string;
  setSchemasByDatabase: SetSchemas;
}) {
  const { data, isError, refetch } = useQuery<SchemaResponse>({
    queryKey: ["db-schemas", database, role],
    queryFn: () =>
      api.get<SchemaResponse>(`/objects/databases/${encodeURIComponent(database)}/schemas${roleQuery(role)}`),
  });

  useEffect(() => {
    if (data) {
      setSchemasByDatabase((prev) =>
        prev[database] === data.schemas ? prev : { ...prev, [database]: data.schemas },
      );
    }
  }, [database, data, setSchemasByDatabase]);

  if (!data)
    return isError ? (
      <RowsError depth={0} label={`${database} could not load`} onRetry={() => void refetch()} />
    ) : (
      <RowsLoading depth={0} label={`Loading ${database}`} />
    );
  if (!data.schemas.length) return <RowsNote depth={0}>Nothing your role can read</RowsNote>;
  return data.schemas.map((schema) => (
    <SchemaNode
      key={schema.name}
      database={database}
      schema={schema.name}
      expanded={expandedSchemas[`${database}:${schema.name}`] ?? false}
      onToggleSchema={onToggleSchema}
      role={role}
    />
  ));
}

const SchemaNode = memo(function SchemaNode({
  database,
  schema,
  expanded,
  onToggleSchema,
  role,
}: {
  database: string;
  schema: string;
  expanded: boolean;
  onToggleSchema: (key: string) => void;
  role?: string;
}) {
  return (
    <Branch
      depth={1}
      open={expanded}
      label={schema}
      icon={<SchemaIcon />}
      onClick={() => onToggleSchema(`${database}:${schema}`)}
    >
      <SchemaObjects database={database} schema={schema} role={role} />
    </Branch>
  );
});

/** An open schema's objects; queried only while the schema is open. */
function SchemaObjects({ database, schema, role }: { database: string; schema: string; role?: string }) {
  const { data, isError, refetch } = useQuery<SchemaTreeResponse>({
    queryKey: ["schema-tree", database, schema, role],
    queryFn: () =>
      api.get<SchemaTreeResponse>(
        `/objects/databases/${encodeURIComponent(database)}/schemas/${encodeURIComponent(schema)}/tree${roleQuery(role)}`,
      ),
  });
  if (!data)
    return isError ? (
      <RowsError depth={1} label={`${schema} could not load`} onRetry={() => void refetch()} />
    ) : (
      <RowsLoading depth={1} label={`Loading ${schema}`} />
    );
  const groups = [
    ...OBJECT_KINDS.map(([kind, title]) => ({ kind, title, items: data[kind] })),
    { kind: "stages" as const, title: "Stages", items: data.stages },
  ].filter((group) => group.items.length);
  if (!groups.length) return <RowsNote depth={1}>No objects yet</RowsNote>;
  return groups.map((group) => (
    <ObjectGroup key={group.kind} {...group} database={database} schema={schema} />
  ));
}

function ObjectGroup({
  kind,
  title,
  items,
  database,
  schema,
}: {
  kind: ObjectKind | "stages";
  title: string;
  items: Array<{ name: string }>;
  database: string;
  schema: string;
}) {
  // Tables start open, like the frame; the other groups open on demand.
  const [open, setOpen] = useState(kind === "tables");
  return (
    <Branch
      depth={2}
      open={open}
      label={title}
      trailing={<span className="type-caption text-muted-foreground tabular-nums">{items.length}</span>}
      onClick={() => setOpen((now) => !now)}
    >
      {items.map((item) => (
        <ObjectRow key={item.name} kind={kind} name={item.name} database={database} schema={schema} depth={3} />
      ))}
    </Branch>
  );
}

function ObjectRow({
  kind,
  name,
  database,
  schema,
  depth,
}: {
  kind: ObjectKind | "stages";
  name: string;
  database: string;
  schema: string;
  depth: number;
}) {
  return (
    <div
      role="none"
      draggable
      title="Drag into a notebook to add a preview query"
      onDragStart={(event) => {
        // A notebook turns this into a preview query; nothing is copied.
        event.dataTransfer.effectAllowed = "copy";
        event.dataTransfer.setData(LAKESPACE_TABLE_MIME, JSON.stringify({ database, schema, name }));
        event.dataTransfer.setData("text/plain", [database, schema, name].filter(Boolean).join("."));
      }}
    >
      {kind === "tables" ? (
        <TableItemWithPopover
          name={name}
          database={database}
          schema={schema}
          indent={indent(depth, true).paddingLeft}
          treeLevel={depth + 1}
        />
      ) : (
        <button type="button" role="treeitem" aria-level={depth + 1} className={rowClass} style={indent(depth, true)}>
          <Table2 aria-hidden className="size-4 shrink-0 text-muted-foreground" />
          <span className="truncate">{name}</span>
        </button>
      )}
    </div>
  );
}

/** What matches the search, by database and schema. Every match starts open. */
function SearchTree({ term, databases, role }: { term: string; databases: Array<{ name: string }>; role?: string }) {
  // What the person closed counts for the term they closed it under.
  const [folded, setFolded] = useState<{ term: string; keys: ReadonlySet<string> }>({ term, keys: new Set() });
  const closed = folded.term === term ? folded.keys : NOTHING;
  const toggle = (key: string) => {
    const keys = new Set(closed);
    if (!keys.delete(key)) keys.add(key);
    setFolded({ term, keys });
  };
  // One list per database, kept while the person types.
  const schemas = useQueries({
    queries: databases.map(({ name }) => ({
      queryKey: ["db-schemas", name, role],
      queryFn: () =>
        api.get<SchemaResponse>(`/objects/databases/${encodeURIComponent(name)}/schemas${roleQuery(role)}`),
      staleTime: 60_000,
    })),
  });
  const objects = useQueries({
    queries: databases.map(({ name }) => ({
      queryKey: ["db-objects", name, role],
      queryFn: () =>
        api.get<DatabaseObjects>(`/objects/databases/${encodeURIComponent(name)}/objects${roleQuery(role)}`),
      staleTime: 60_000,
    })),
  });
  const { matches, total, shown } = matchObjects(
    term,
    databases.map(({ name }, index) => ({
      name,
      schemas: schemas[index]?.data?.schemas,
      objects: objects[index]?.data,
    })),
  );
  const pending = [...schemas, ...objects].some((query) => query.isLoading);
  const failed = databases.filter((_, index) => objects[index]?.isError || schemas[index]?.isError);
  const retry = () =>
    [...schemas, ...objects].forEach((query) => {
      if (query.isError) void query.refetch();
    });
  return (
    <>
      {matches.length ? (
        <div role="tree" aria-label="Matching objects" onKeyDown={onTreeKeyDown} className="flex flex-col gap-px">
          {matches.map((match) => (
            <Branch
              key={match.database}
              depth={0}
              open={!closed.has(match.database)}
              label={match.database}
              icon={<DatabaseIcon database={match.database} />}
              onClick={() => toggle(match.database)}
            >
              {match.schemas.map((schema) => {
                const key = `${match.database}:${schema.name}`;
                return (
                  <Branch
                    key={key}
                    depth={1}
                    open={!closed.has(key)}
                    label={schema.name}
                    icon={<SchemaIcon />}
                    onClick={() => toggle(key)}
                  >
                    {schema.objects ? (
                      schema.objects.map((object) => (
                        <ObjectRow
                          key={`${object.kind}:${object.name}`}
                          {...object}
                          database={match.database}
                          schema={schema.name}
                          depth={2}
                        />
                      ))
                    ) : (
                      // The schema itself matched: browse it as usual.
                      <SchemaObjects database={match.database} schema={schema.name} role={role} />
                    )}
                  </Branch>
                );
              })}
            </Branch>
          ))}
        </div>
      ) : null}
      {failed.length ? (
        <RowsError
          depth={-1}
          label={`Could not search ${failed.length === 1 ? failed[0].name : `${failed.length} databases`}`}
          onRetry={retry}
        />
      ) : null}
      <p
        role="status"
        className={cn("px-2 py-1.5 type-caption text-muted-foreground", !pending && matches.length && total <= shown && "sr-only")}
      >
        {pending
          ? "Searching"
          : total > shown
            ? `Showing the first ${MATCH_LIMIT} of ${total.toLocaleString("en-US")}. Type more to narrow it down.`
            : matches.length
              ? `${total} ${plural(total)}`
              : failed.length
                ? "No matches in the other databases"
                : `Nothing matches "${term}"`}
      </p>
    </>
  );
}
