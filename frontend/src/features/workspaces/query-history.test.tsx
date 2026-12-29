import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { afterEach, describe, expect, it, vi } from "vitest";
import { render } from "vitest-browser-react";
import { page, userEvent } from "vitest/browser";
import { api } from "@/lib/api-client";
import { QueryHistory } from "./query-history";

const row = {
  query_id: "0193-abc-def-0001",
  event_time: new Date().toISOString(),
  duration_ms: 42,
  status: "SUCCESS",
  sql_text: "SELECT 1",
  file_id: "f1",
  error_message: null,
};

function show(fileId: string | null) {
  const props = { onLoadSql: vi.fn(), onReRun: vi.fn() };
  render(
    <QueryClientProvider client={new QueryClient({ defaultOptions: { queries: { retry: false } } })}>
      <QueryHistory fileId={fileId} fileName={fileId ? undefined : () => "orders.sql"} {...props} />
    </QueryClientProvider>,
  );
  return props;
}

afterEach(() => vi.restoreAllMocks());

describe("QueryHistory", () => {
  it("lists one file's runs and opens a run's SQL", async () => {
    const get = vi.spyOn(api, "get").mockResolvedValue({ items: [row], total: 1 });
    const props = show("f1");
    await userEvent.click(page.getByTitle("Open in the editor: SELECT 1"));
    expect(props.onLoadSql).toHaveBeenCalledWith("SELECT 1");
    expect(get.mock.calls[0][0]).toContain("file_id=f1");
  });

  it("names the file of each run when it lists every file", async () => {
    const get = vi.spyOn(api, "get").mockResolvedValue({ items: [row], total: 1 });
    show(null);
    await expect.element(page.getByText("orders.sql")).toBeVisible();
    expect(get.mock.calls[0][0]).toContain("files_only=true");
  });

  it("says when the list could not be read, and tries again", async () => {
    const get = vi.spyOn(api, "get").mockRejectedValueOnce(new Error("down")).mockResolvedValue({ items: [], total: 0 });
    show("f1");
    await expect.element(page.getByRole("alert")).toMatchTextContent("History could not be loaded");
    await page.getByRole("button", { name: "Try again" }).click();
    await expect.element(page.getByText("No queries run yet")).toBeVisible();
    expect(get).toHaveBeenCalledTimes(2);
  });
});
