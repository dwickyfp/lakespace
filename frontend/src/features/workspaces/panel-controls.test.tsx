import { useState } from "react";
import { describe, expect, it, vi } from "vitest";
import { userEvent } from "vitest/browser";
import { render } from "vitest-browser-react";
import { QueryClient, QueryClientProvider, useQuery } from "@tanstack/react-query";
import "@/styles/index.css";
import { PanelTabs, RefreshDatabasesButton, ResultsResizeHandle, SegmentedControl } from "./panel-controls";

describe("SegmentedControl", () => {
  it("chooses with the arrow keys, keeps one segment on, and is 32 px high", async () => {
    const onChange = vi.fn();
    function Example() {
      const [value, setValue] = useState<"table" | "chart">("table");
      return (
        <SegmentedControl
          label="Show results as"
          value={value}
          options={[["table", "Table"], ["chart", "Chart"]]}
          onChange={(next) => {
            onChange(next);
            setValue(next);
          }}
        />
      );
    }
    const screen = await render(<Example />);
    const chart = screen.getByRole("radio", { name: "Chart" });
    (screen.getByRole("radio", { name: "Table" }).element() as HTMLElement).focus();
    await userEvent.keyboard("{ArrowRight}");
    await expect.element(chart).toHaveAttribute("aria-checked", "true");
    await chart.click();
    await expect.element(chart).toHaveAttribute("aria-checked", "true");
    expect(onChange.mock.calls).toEqual([["chart"]]);
    expect(screen.container.querySelector('[data-slot="toggle-group"]')!.getBoundingClientRect().height).toBe(32);
  });
});

describe("PanelTabs", () => {
  it("opens tabs with the arrow keys, and reports a click on the open one", async () => {
    const onSelect = vi.fn();
    function Example() {
      const [value, setValue] = useState("results");
      return (
        <PanelTabs
          label="Results panel"
          value={value}
          tabs={[["results", "Results"], ["details", "Query details"]]}
          onSelect={(tab) => {
            onSelect(tab);
            setValue(tab);
          }}
        />
      );
    }
    const screen = await render(<Example />);
    await screen.getByRole("tab", { name: "Results" }).click();
    expect(onSelect.mock.calls).toEqual([["results"]]);
    await userEvent.keyboard("{ArrowRight}");
    await expect.element(screen.getByRole("tab", { name: "Query details" })).toHaveAttribute("aria-selected", "true");
    expect(onSelect).toHaveBeenLastCalledWith("details");
  });
});

describe("ResultsResizeHandle", () => {
  it("resizes with the arrow keys within its limits", async () => {
    function Example() {
      const [height, setHeight] = useState(300);
      return <ResultsResizeHandle height={height} min={180} max={500} onDragStart={(event) => event.preventDefault()} onHeight={setHeight} />;
    }
    const screen = await render(<Example />);
    const handle = screen.getByRole("separator", { name: "Resize results panel" });
    // A click takes focus although the drag cancels the browser's default.
    await handle.click();
    for (const [keys, height] of [
      ["{ArrowUp}", 316],
      ["{Shift>}{ArrowDown}{/Shift}", 252],
      ["{Home}", 180],
      ["{ArrowDown}", 180],
      ["{End}", 500],
      ["{ArrowUp}", 500],
    ] as const) {
      await userEvent.keyboard(keys);
      await expect.element(handle).toHaveAttribute("aria-valuenow", String(height));
    }
  });
});

describe("RefreshDatabasesButton", () => {
  it("stays busy until the databases have answered", async () => {
    let answer = (_: string[]) => {};
    const load = vi.fn(() => new Promise<string[]>((resolve) => (answer = resolve)));
    function Databases() {
      useQuery({ queryKey: ["object-databases"], queryFn: load });
      return null;
    }
    const client = new QueryClient();
    const screen = await render(
      <QueryClientProvider client={client}>
        <Databases />
        <RefreshDatabasesButton />
      </QueryClientProvider>,
    );
    const refresh = screen.getByRole("button", { name: "Refresh database explorer" });
    await expect.element(refresh).toHaveAttribute("aria-busy", "true");
    answer([]);
    await expect.element(refresh).toHaveAttribute("aria-busy", "false");
    await refresh.click();
    await expect.element(refresh).toHaveAttribute("aria-busy", "true");
    expect(load).toHaveBeenCalledTimes(2);
    answer([]);
    await expect.element(refresh).toHaveAttribute("aria-busy", "false");
  });
});
