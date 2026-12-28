import { describe, expect, it, vi } from "vitest";
import { render } from "vitest-browser-react";
import { page, userEvent } from "vitest/browser";
import { DropdownMenu, DropdownMenuContent, DropdownMenuTrigger } from "@/components/ui/dropdown-menu";
import { fileMenuItems, MenuItems } from "./file-menu";
import "@/styles/index.css";

function options(overrides: Partial<Parameters<typeof fileMenuItems>[0]> = {}) {
  return {
    name: "orders.sql",
    writable: true,
    moveTargets: [{ id: "s1", name: "Sales analytics" }],
    onRename: vi.fn(),
    onDuplicate: vi.fn(),
    onMove: vi.fn(),
    onMoveToSpace: vi.fn(),
    onCopyLink: vi.fn(),
    onCopyPath: vi.fn(),
    onDownload: vi.fn(),
    onSaveAsTask: vi.fn(),
    onShowHistory: vi.fn(),
    onDelete: vi.fn(),
    ...overrides,
  };
}

const list = (overrides: Parameters<typeof options>[0] = {}) => fileMenuItems(options(overrides));
const labels = (items: ReturnType<typeof list>) => items.flatMap((item) => ("label" in item ? [item.label] : []));
const disabled = (items: ReturnType<typeof list>) =>
  items.flatMap((item) => (item.kind === "item" && item.disabled ? [item.label] : []));

describe("the shared file menu", () => {
  it("lists what a person can do with a SQL file", () => {
    expect(labels(list())).toEqual([
      "Rename", "Duplicate", "Move to folder…", "Move to workspace",
      "Copy link", "Copy path", "Download",
      "Save as task", "Version history",
      "Delete",
    ]);
    expect(disabled(list())).toEqual([]);
  });

  it("leaves out what a notebook or uploaded data does not have", () => {
    expect(labels(list({ name: "churn.ipynb" }))).not.toContain("Save as task");
    expect(labels(list({ name: "churn.ipynb" }))).toContain("Duplicate");
    expect(labels(list({ name: "sales.csv" }))).toEqual([
      "Rename", "Move to folder…", "Move to workspace", "Copy path", "Download", "Delete",
    ]);
  });

  it("disables, and keeps in place, what a viewer may not do", () => {
    const viewer = list({ writable: false, moveTargets: [] });
    expect(labels(viewer)).toEqual(labels(list()));
    expect(disabled(viewer)).toEqual(["Rename", "Duplicate", "Move to folder…", "Save as task", "Delete"]);
  });

  it("moves the file to another workspace by keyboard", async () => {
    const props = options();
    render(
      <DropdownMenu>
        <DropdownMenuTrigger>File menu</DropdownMenuTrigger>
        <DropdownMenuContent>
          <MenuItems items={fileMenuItems(props)} menu="dropdown" />
        </DropdownMenuContent>
      </DropdownMenu>,
    );
    await userEvent.click(page.getByText("File menu"));
    const move = page.getByRole("menuitem", { name: "Move to workspace" });
    await expect.element(move).toHaveAttribute("aria-haspopup", "menu");
    (move.element() as HTMLElement).focus();
    await userEvent.keyboard("{ArrowRight}");
    await expect.element(page.getByRole("menuitem", { name: "Sales analytics" })).toHaveFocus();
    await userEvent.keyboard("{Enter}");
    expect(props.onMoveToSpace).toHaveBeenCalledWith("s1");
  });
});
