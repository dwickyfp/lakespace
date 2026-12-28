import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { page, userEvent } from "vitest/browser";
import { render } from "vitest-browser-react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { Toaster } from "sonner";
import { SidebarProvider } from "@/components/ui/sidebar";
import { AssistantProvider } from "@/features/assistant/assistant-provider";
import { useAuthStore } from "@/stores/auth-store";
import type { WorkspaceEntry } from "./types";
import { WorkspacesPage } from "./index";
import "@/styles/index.css";

vi.mock("@tanstack/react-router", async (importOriginal) => ({
  ...(await importOriginal<typeof import("@tanstack/react-router")>()),
  getRouteApi: () => ({ useSearch: () => ({}) }),
  useNavigate: () => vi.fn(),
}));

// The real editor is heavy for a component test; a textarea keeps its contract.
vi.mock("./monaco-setup", () => ({}));
vi.mock("@monaco-editor/react", () => ({
  loader: { config: vi.fn() },
  default: ({ value, onChange }: { value?: string; onChange?: (value?: string) => void }) => (
    <textarea
      aria-label="Editor content"
      value={value ?? ""}
      onChange={(event) => onChange?.(event.target.value)}
    />
  ),
}));

const json = (body: unknown, status = 200) =>
  new Response(JSON.stringify(body), { status, headers: { "Content-Type": "application/json" } });

const wait = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

/** One SQL file, a query that runs until `finishQuery`, and saves that take `saveMs`. */
function fakeBackend(saveMs: number) {
  const file: WorkspaceEntry = {
    id: "file-1", name: "query.sql", parent_path: "", path: "query.sql", entry_type: "file", size_bytes: 0,
  };
  let finishQuery!: () => void;
  const queryDone = new Promise<void>((resolve) => {
    finishQuery = resolve;
  });
  const saves: string[] = [];
  let conflicts = 0;
  let saving = false;
  vi.spyOn(globalThis, "fetch").mockImplementation(async (input, init) => {
    const url = String(input);
    const body = init?.body ? JSON.parse(String(init.body)) : {};
    if (url.includes("/workspaces/tree"))
      return json({
        root_name: "workspace", entries: [file], open_tabs: [file.id], active_tab: file.id,
        sidebar_collapsed: false, assistant_collapsed: true,
        defaults: { database: "analytics", schema: "public", role: "marketing" },
      });
    if (url.endsWith(`/workspaces/files/${file.id}`)) {
      if (init?.method !== "PUT") return json({ entry: file, content: "" });
      saves.push(body.content);
      // Like the server: of two overlapping saves, the later one is refused.
      if (saving) {
        conflicts += 1;
        return json({ detail: "This file changed since you opened it." }, 409);
      }
      saving = true;
      await wait(saveMs);
      saving = false;
      return json({ entry: file, content: body.content });
    }
    if (url.endsWith("/query/execute")) {
      await queryDone;
      return json([{
        success: true, columns: ["v"], rows: [[1]], row_count: 1, affected_rows: 0, elapsed_ms: 5,
        original_sql: body.sql, executed_sql: body.sql, warnings: [], destructive: false, needs_confirmation: false,
      }]);
    }
    if (url.includes("/monitoring/queries/active")) return json([]);
    if (url.includes("/query/context"))
      return json({
        roles: ["marketing"], databases: ["analytics"], schemas: ["public"],
        defaults: { database: "analytics", schema: "public", role: "marketing" },
      });
    if (url.includes("/schemas")) return json({ schemas: [{ name: "public" }] });
    if (url.includes("/assistant/threads")) return json({ threads: [], count: 0 });
    return json({});
  });
  return { saves, conflicts: () => conflicts, finishQuery };
}

async function openPage() {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  const screen = await render(
    <QueryClientProvider client={client}>
      <SidebarProvider>
        <AssistantProvider>
          <div className="min-w-0 flex-1">
            <WorkspacesPage />
          </div>
          <Toaster />
        </AssistantProvider>
      </SidebarProvider>
    </QueryClientProvider>,
  );
  const editor = page.getByRole("textbox", { name: "Editor content" });
  await expect.element(editor).toBeVisible();
  return {
    editor,
    run: () => userEvent.click(page.getByRole("button", { name: "Run", exact: true })),
    close: async () => {
      await screen.unmount();
      client.clear();
    },
  };
}

describe("saving a SQL file around a run", () => {
  beforeEach(async () => {
    await page.viewport(1280, 800);
    useAuthStore.getState().auth.setUser({
      username: "alice", roles: ["marketing"], activeRole: "marketing",
    } as never);
  });

  afterEach(() => {
    vi.restoreAllMocks();
    useAuthStore.getState().auth.setUser(null);
  });

  it("saves once when the query finishes while the autosave is on its way", async () => {
    const backend = fakeBackend(400);
    const { editor, run, close } = await openPage();
    await editor.fill("SELECT 1");
    await run();
    await vi.waitFor(() => expect(backend.saves).toEqual(["SELECT 1"]), { timeout: 3000 });
    backend.finishQuery();
    await wait(1500);
    expect(backend.saves).toEqual(["SELECT 1"]);
    expect(backend.conflicts()).toBe(0);
    expect(page.getByText(/could not be saved/).elements()).toHaveLength(0);
    await close();
  });

  it("never saves the text a query started with over a newer edit", async () => {
    const backend = fakeBackend(10);
    const { editor, run, close } = await openPage();
    await editor.fill("SELECT 'old'");
    await run();
    await editor.fill("SELECT 'new'");
    await vi.waitFor(() => expect(backend.saves).toContain("SELECT 'new'"), { timeout: 3000 });
    await wait(200);
    backend.finishQuery();
    await wait(1200);
    expect(backend.saves.slice(backend.saves.indexOf("SELECT 'new'"))).toEqual(["SELECT 'new'"]);
    await close();
  });

  it("saves the newest text when an edit is still unsaved at the end of a query", async () => {
    const backend = fakeBackend(300);
    const { editor, run, close } = await openPage();
    await editor.fill("SELECT 'old'");
    await run();
    await vi.waitFor(() => expect(backend.saves).toEqual(["SELECT 'old'"]), { timeout: 3000 });
    await editor.fill("SELECT 'new'");
    backend.finishQuery();
    await wait(1800);
    expect(backend.saves).toEqual(["SELECT 'old'", "SELECT 'new'"]);
    expect(backend.conflicts()).toBe(0);
    await close();
  });
});
