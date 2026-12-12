import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { page } from "vitest/browser";
import { render } from "vitest-browser-react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { SidebarProvider } from "@/components/ui/sidebar";
import { AssistantProvider } from "@/features/assistant/assistant-provider";
import { useAuthStore } from "@/stores/auth-store";
import type { WorkspaceEntry, WorkspaceTreeResponse } from "./types";
import { WorkspacesPage } from "./index";
import "@/styles/index.css";

/** The page reads no link here. */
const link = vi.hoisted(() => ({ search: {} as Record<string, string>, navigate: vi.fn() }));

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

function json(body: unknown) {
  return new Response(JSON.stringify(body), {
    status: 200,
    headers: { "Content-Type": "application/json" },
  });
}

const existing: WorkspaceEntry = {
  id: "old",
  name: "Untitled.sql",
  parent_path: "",
  path: "Untitled.sql",
  entry_type: "file",
  size_bytes: 40,
};

/** A workspace whose last open file is an earlier Untitled.sql. Records what the page creates. */
function fakeBackend() {
  const created: { url: string; body: Record<string, unknown> }[] = [];
  const entries: WorkspaceEntry[] = [existing];
  vi.spyOn(globalThis, "fetch").mockImplementation(async (input, init) => {
    const url = String(input);
    const method = init?.method ?? "GET";
    if (url.includes("/workspaces/tree")) {
      const tree: WorkspaceTreeResponse = {
        root_name: "workspace",
        entries: [...entries],
        open_tabs: ["old"],
        active_tab: "old",
        sidebar_collapsed: false,
        assistant_collapsed: true,
        defaults: { database: "analytics", schema: "public", role: "marketing" },
      };
      return json(tree);
    }
    if (method === "POST" && (url.endsWith("/workspaces/files") || url.endsWith("/notebooks"))) {
      const body = JSON.parse(String(init?.body)) as { name: string };
      created.push({ url, body });
      const entry: WorkspaceEntry = {
        id: `new-${created.length}`,
        name: body.name,
        parent_path: "",
        path: body.name,
        entry_type: "file",
        size_bytes: 0,
      };
      entries.push(entry);
      return json({ entry, content: "", revision: 1 });
    }
    if (url.includes("/workspaces/files/old")) {
      return json({ entry: existing, content: "SELECT customer FROM lake.sales.orders" });
    }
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
  return created;
}

async function open() {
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
  return async () => {
    await screen.unmount();
    client.clear();
  };
}

/** RULES 5b and 6: a Medium window with a mouse keeps the desktop control sizes. */
describe("Workspaces at Medium width with a mouse", () => {
  beforeEach(async () => {
    await page.viewport(800, 900);
    useAuthStore.getState().auth.setUser({
      username: "alice",
      roles: ["marketing"],
      activeRole: "marketing",
    } as never);
  });

  afterEach(() => {
    vi.restoreAllMocks();
    useAuthStore.getState().auth.setUser(null);
  });

  it("draws the editor toolbar at the desktop 26 px size, not the 44 px touch size", async () => {
    expect(matchMedia("(pointer: coarse)").matches).toBe(false);
    fakeBackend();
    const close = await open();
    const toolbar = page.getByRole("toolbar", { name: "Editor toolbar" });
    await expect.element(toolbar.getByRole("button", { name: "Run", exact: true })).toBeVisible();
    const buttons = [...toolbar.element().querySelectorAll("button")].filter((b) => b.getBoundingClientRect().height > 0);
    expect(buttons.length).toBeGreaterThan(1);
    for (const button of buttons) {
      expect(button.getBoundingClientRect().height, button.getAttribute("aria-label") ?? button.textContent ?? "").toBeLessThanOrEqual(26);
    }
    const pill = toolbar.getByRole("button", { name: /^Database: / }).element().getBoundingClientRect();
    expect(pill.height).toBeLessThanOrEqual(26);
    await close();
  });

  it("keeps the desktop side panel: the files and the database tree, not the tablet drawer", async () => {
    fakeBackend();
    const close = await open();
    await expect.element(page.getByRole("region", { name: "Database explorer" })).toBeVisible();
    await expect.element(page.getByText("Untitled.sql").first()).toBeVisible();
    // The tablet layout opens the files from a drawer button instead.
    expect(document.querySelector('[data-editor-body]')?.className).not.toContain("h-[300px]");
    await close();
  });
});
