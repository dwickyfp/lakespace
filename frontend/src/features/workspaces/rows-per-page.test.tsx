import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { page } from "vitest/browser";
import { render } from "vitest-browser-react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { SidebarProvider } from "@/components/ui/sidebar";
import { AssistantProvider } from "@/features/assistant/assistant-provider";
import { useAuthStore } from "@/stores/auth-store";
import type { QueryResponse, WorkspaceEntry, WorkspaceTreeResponse } from "./types";
import { WorkspacesPage } from "./index";
import "@/styles/index.css";

// Stable search and navigate, as the router gives them.
const link = vi.hoisted(() => ({ search: {}, navigate: vi.fn() }));

vi.mock("@tanstack/react-router", async (importOriginal) => ({
  ...(await importOriginal<typeof import("@tanstack/react-router")>()),
  getRouteApi: () => ({ useSearch: () => link.search }),
  useNavigate: () => link.navigate,
}));

vi.mock("./monaco-setup", () => ({}));
vi.mock("@monaco-editor/react", () => ({
  loader: { config: vi.fn() },
  default: ({ value }: { value?: string }) => (
    <textarea aria-label="Editor content" value={value ?? ""} readOnly />
  ),
}));

const SQL = "SELECT order_id FROM lake.sales.orders";
const file: WorkspaceEntry = {
  id: "orders",
  name: "orders.sql",
  parent_path: "",
  path: "orders.sql",
  entry_type: "file",
  size_bytes: SQL.length,
};
// 300 rows: three pages at the default 100 per page.
const result = {
  success: true,
  columns: ["ORDER_ID"],
  column_types: ["BIGINT"],
  rows: Array.from({ length: 300 }, (_, n) => [n + 1]),
  row_count: 300,
  affected_rows: 0,
  elapsed_ms: 12,
  original_sql: SQL,
  executed_sql: SQL,
  warnings: [],
} as unknown as QueryResponse;

function json(body: unknown) {
  return new Response(JSON.stringify(body), {
    status: 200,
    headers: { "Content-Type": "application/json" },
  });
}

beforeEach(async () => {
  await page.viewport(1280, 800);
  // The results of the last run, which the page shows again after a reload.
  sessionStorage.setItem("lakespace:last-query-results", JSON.stringify([result]));
  useAuthStore.getState().auth.setUser({
    username: "alice",
    roles: ["marketing"],
    activeRole: "marketing",
  } as never);
  vi.spyOn(globalThis, "fetch").mockImplementation(async (input) => {
    const url = String(input);
    if (url.includes("/workspaces/tree")) {
      const tree: WorkspaceTreeResponse = {
        root_name: "workspace",
        entries: [file],
        open_tabs: ["orders"],
        active_tab: "orders",
        sidebar_collapsed: false,
        assistant_collapsed: true,
        defaults: { database: "analytics", schema: "public", role: "marketing" },
      };
      return json(tree);
    }
    if (url.includes("/workspaces/files/orders")) return json({ entry: file, content: SQL });
    if (url.includes("/query/context")) {
      return json({
        roles: ["marketing"],
        databases: ["analytics"],
        schemas: ["public"],
        defaults: { database: "analytics", schema: "public", role: "marketing" },
      });
    }
    if (url.includes("/schemas")) return json({ schemas: [{ name: "public" }] });
    if (url.includes("/assistant/threads")) return json({ threads: [], count: 0 });
    return json({});
  });
});

afterEach(() => {
  vi.restoreAllMocks();
  sessionStorage.removeItem("lakespace:last-query-results");
  useAuthStore.getState().auth.setUser(null);
});

it("pages the result by the size chosen in Rows per page and starts again at page 1", async () => {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  const screen = await render(
    <QueryClientProvider client={client}>
      <SidebarProvider>
        <AssistantProvider>
          <div className="min-w-0 flex-1">
            <WorkspacesPage />
          </div>
        </AssistantProvider>
      </SidebarProvider>
    </QueryClientProvider>,
  );

  const size = page.getByRole("combobox", { name: "Rows per page" });
  await expect.element(size).toMatchTextContent("100 per page");
  await expect.element(page.getByText("Page 1 of 3")).toBeVisible();
  await page.getByRole("button", { name: "Next page" }).click();
  await expect.element(page.getByText("Page 2 of 3")).toBeVisible();

  await size.click();
  await page.getByRole("option", { name: "25 per page" }).click();
  await expect.element(size).toMatchTextContent("25 per page");
  await expect.element(page.getByText("Page 1 of 12")).toBeVisible();
  await expect.element(page.getByText("1–25 of 300 rows")).toBeVisible();

  await screen.unmount();
  client.clear();
});
