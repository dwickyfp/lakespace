import { useState } from "react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { userEvent } from "vitest/browser";
import { render } from "vitest-browser-react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import "@/styles/index.css";
import { DatabaseTree } from "./database-tree";

vi.mock("../hosted-catalogs", () => ({ useHostedCatalogs: () => new Set() }));

const respond = (body: unknown, status = 200) =>
  new Response(JSON.stringify(body), { status, headers: { "Content-Type": "application/json" } });

/** Two databases; `fail` names the URL parts that answer 500. */
function fakeBackend(fail: Set<string> = new Set()) {
  return vi.spyOn(globalThis, "fetch").mockImplementation(async (input) => {
    const url = String(input);
    if ([...fail].some((part) => url.includes(part))) return respond({ detail: "no" }, 500);
    if (url.endsWith("/tree"))
      return respond({ tables: [{ name: "orders" }, { name: "refunds" }], views: [], materialized_views: [], stages: [] });
    if (url.endsWith("/lake/schemas")) return respond({ schemas: [{ name: "sales" }] });
    if (url.endsWith("/hr/schemas")) return respond({ schemas: [] });
    if (url.endsWith("/lake/objects"))
      return respond({
        tables: [{ name: "orders", schema: "sales" }, { name: "refunds", schema: "sales" }],
        views: [],
        materialized_views: [],
      });
    return respond({ tables: [], views: [], materialized_views: [] });
  });
}

const flip = (key: string) => (now: Record<string, boolean>) => ({ ...now, [key]: !now[key] });

function Tree({
  search = "",
  databases = [{ name: "lake" }, { name: "hr" }],
  failed = false,
  loading = false,
  onRetry = () => {},
}: {
  search?: string;
  databases?: Array<{ name: string }> | null;
  failed?: boolean;
  loading?: boolean;
  onRetry?: () => void;
}) {
  const [openDatabases, setDatabases] = useState<Record<string, boolean>>({});
  const [openSchemas, setSchemas] = useState<Record<string, boolean>>({});
  const [, setSchemasByDatabase] = useState<Record<string, Array<{ name: string }>>>({});
  return (
    <DatabaseTree
      databases={databases ?? undefined}
      loading={loading}
      failed={failed}
      retrying={false}
      onRetry={onRetry}
      search={search}
      expandedDatabases={openDatabases}
      expandedSchemas={openSchemas}
      onToggleDatabase={(name) => setDatabases(flip(name))}
      onToggleSchema={(key) => setSchemas(flip(key))}
      setSchemasByDatabase={setSchemasByDatabase}
    />
  );
}

function show(props: Parameters<typeof Tree>[0] = {}) {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return render(<Tree {...props} />, {
    wrapper: ({ children }) => <QueryClientProvider client={client}>{children}</QueryClientProvider>,
  });
}

const focused = () => document.activeElement?.textContent;

afterEach(() => vi.restoreAllMocks());

describe("DatabaseTree", () => {
  it("moves, opens and closes rows with the arrow keys", async () => {
    fakeBackend();
    const screen = await show();
    const lake = screen.getByRole("treeitem", { name: "lake" });
    (lake.element() as HTMLElement).focus();
    await userEvent.keyboard("{ArrowRight}");
    await expect.element(lake).toHaveAttribute("aria-expanded", "true");
    await expect.element(screen.getByRole("treeitem", { name: "sales" })).toBeVisible();

    await userEvent.keyboard("{ArrowRight}");
    expect(focused()).toBe("sales");
    await userEvent.keyboard("{ArrowRight}");
    await expect.element(screen.getByRole("treeitem", { name: "refunds" })).toHaveAttribute("aria-level", "4");
    await userEvent.keyboard("{ArrowDown}{ArrowDown}{ArrowDown}");
    expect(focused()).toBe("refunds");
    await userEvent.keyboard("{ArrowLeft}");
    expect(focused()).toBe("Tables2");
    await userEvent.keyboard("{End}");
    expect(focused()).toBe("hr");
    await userEvent.keyboard("{Home}{ArrowLeft}");
    await expect.element(lake).toHaveAttribute("aria-expanded", "false");
    await expect.element(screen.getByRole("treeitem", { name: "sales" })).not.toBeInTheDocument();
  });

  it("draws 28 px rows with 16 px icons", async () => {
    fakeBackend();
    const screen = await show();
    const row = screen.getByRole("treeitem", { name: "lake" }).element();
    expect(row.getBoundingClientRect().height).toBe(28);
    for (const icon of row.querySelectorAll("svg")) expect(icon.getBoundingClientRect().width).toBe(16);
  });

  it("finds a table in a closed database and shows where it is", async () => {
    fakeBackend();
    const screen = await show({ search: "ORD" });
    await expect.element(screen.getByRole("treeitem", { name: "orders" })).toBeVisible();
    await expect.element(screen.getByRole("treeitem", { name: "sales" })).toBeVisible();
    await expect.element(screen.getByRole("treeitem", { name: "refunds" })).not.toBeInTheDocument();
    await expect.element(screen.getByRole("treeitem", { name: "hr" })).not.toBeInTheDocument();
    await expect.element(screen.getByRole("status")).toMatchTextContent("1 match");

    // A match folds away and comes back like any other row.
    await screen.getByRole("treeitem", { name: "lake" }).click();
    await expect.element(screen.getByRole("treeitem", { name: "orders" })).not.toBeInTheDocument();
  });

  it("says when nothing matches", async () => {
    fakeBackend();
    const screen = await show({ search: "zzz" });
    await expect.element(screen.getByText('Nothing matches "zzz"')).toBeVisible();
  });

  it("names a database it could not search and tries it again", async () => {
    const fail = new Set(["/hr/objects"]);
    fakeBackend(fail);
    const screen = await show({ search: "orders" });
    await expect.element(screen.getByRole("alert")).toMatchTextContent("Could not search hr");
    await expect.element(screen.getByRole("treeitem", { name: "orders" })).toBeVisible();
    fail.clear();
    await screen.getByRole("button", { name: "Try again" }).click();
    await expect.element(screen.getByRole("alert")).not.toBeInTheDocument();
  });

  it("says when the databases could not load, and tries again", async () => {
    const onRetry = vi.fn();
    const screen = await show({ databases: null, failed: true, onRetry });
    await expect.element(screen.getByRole("alert")).toMatchTextContent("Databases could not load");
    await screen.getByRole("button", { name: "Try again" }).click();
    expect(onRetry).toHaveBeenCalledOnce();
  });

  it("shows that the databases load, and that a role can read none", async () => {
    const screen = await show({ databases: null, loading: true });
    await expect.element(screen.getByRole("status", { name: "Loading databases" })).toBeInTheDocument();
    await screen.rerender(<Tree databases={[]} />);
    await expect.element(screen.getByText("No databases your role can read")).toBeVisible();
  });

  it("says so under a database or schema that failed or is empty", async () => {
    const fail = new Set(["/sales/tree"]);
    fakeBackend(fail);
    const screen = await show();
    await screen.getByRole("treeitem", { name: "hr" }).click();
    await expect.element(screen.getByText("Nothing your role can read")).toBeVisible();
    await screen.getByRole("treeitem", { name: "lake" }).click();
    await screen.getByRole("treeitem", { name: "sales" }).click();
    await expect.element(screen.getByRole("alert")).toMatchTextContent("sales could not load");
    fail.clear();
    await screen.getByRole("button", { name: "Try again" }).click();
    await expect.element(screen.getByRole("treeitem", { name: "orders" })).toBeVisible();
  });
});
