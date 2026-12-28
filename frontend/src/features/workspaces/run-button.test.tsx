import { describe, expect, it, vi } from "vitest";
import { render } from "vitest-browser-react";
import { page, userEvent } from "vitest/browser";
import { RunButton } from "./run-button";
import "@/styles/index.css";

function show(width: number) {
  const onRun = vi.fn();
  render(
    <div className="@container/editor p-10" style={{ width }}>
      <RunButton disabled={false} hasSelection={() => true} rowLimit={1_000} onRun={onRun} onRunAll={vi.fn()} onExplain={vi.fn()} onRowLimit={vi.fn()} />
    </div>,
  );
  return onRun;
}

describe("RunButton", () => {
  it("says Run beside its icon and opens the run menu under its left edge", async () => {
    const onRun = show(700);
    const run = page.getByRole("button", { name: "Run", exact: true });
    await expect.element(run).toBeVisible();
    await expect.element(page.getByText("Run", { exact: true })).toBeVisible();
    expect(run.element().getBoundingClientRect().height).toBe(32);
    const left = run.element().getBoundingClientRect().left;
    await run.click();
    expect(onRun).toHaveBeenCalledOnce();

    await userEvent.click(page.getByRole("button", { name: "More ways to run" }));
    const menu = page.getByRole("menu");
    await expect.element(menu).toBeVisible();
    await vi.waitFor(() =>
      expect(Math.abs(menu.element().getBoundingClientRect().left - left)).toBeLessThanOrEqual(1),
    );
    await expect.element(page.getByRole("menuitem", { name: /Run selection/ })).not.toHaveAttribute("aria-disabled");
  });

  it("keeps its name with only the icon in a narrow editor group", async () => {
    show(380);
    await expect.element(page.getByRole("button", { name: "Run", exact: true })).toBeVisible();
    await expect.element(page.getByText("Run", { exact: true })).not.toBeVisible();
  });
});
