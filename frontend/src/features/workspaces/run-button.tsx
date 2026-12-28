import { useRef, useState } from "react";
import { shortcutLabel } from "@/lib/shortcut";
import { DropdownMenu, DropdownMenuTrigger } from "@/components/ui/dropdown-menu";
import { ChevronDown, Play } from "./icons";
import { RunOptionsMenuContent } from "./run-options-menu";

/** **Run** and, after a divider, the arrow with **More ways to run**. */
export function RunButton({
  disabled,
  hasSelection,
  onRun,
  ...menu
}: {
  disabled: boolean;
  /** Read when the menu opens: whether the editor has text selected. */
  hasSelection: () => boolean;
  onRun: () => void;
  rowLimit: number | null;
  onRunAll: () => void;
  onExplain: () => void;
  onRowLimit: (limit: number | null) => void;
}) {
  const run = useRef<HTMLButtonElement>(null);
  const [opened, setOpened] = useState({ selection: false, width: 0 });
  return (
    <div className="flex h-8 shrink-0 rounded-md bg-primary text-primary-foreground">
      <button
        ref={run}
        type="button"
        aria-label="Run"
        title={`Run the selection, or the statement at the cursor (${shortcutLabel("⌘↵")})`}
        disabled={disabled}
        className="flex items-center justify-center gap-1.5 rounded-l-md px-2.5 type-body-medium outline-none hover:bg-primary-hover focus-visible:ring-2 focus-visible:ring-ring focus-visible:ring-inset"
        onClick={onRun}
      >
        <Play className="size-4" />
        {/* Two groups side by side leave no room for the word. */}
        <span className="@max-[420px]/editor:hidden">Run</span>
      </button>
      <span aria-hidden className="w-px bg-primary-foreground/30" />
      <DropdownMenu
        onOpenChange={(open) => {
          if (open)
            setOpened({
              selection: hasSelection(),
              // The menu starts under Run's left edge, past the 1 px divider.
              width: Math.round(run.current?.getBoundingClientRect().width ?? 0) + 1,
            });
        }}
      >
        <DropdownMenuTrigger asChild>
          <button
            type="button"
            aria-label="More ways to run"
            disabled={disabled}
            className="flex w-7 items-center justify-center rounded-r-md outline-none hover:bg-primary-hover focus-visible:ring-2 focus-visible:ring-ring focus-visible:ring-inset"
          >
            <ChevronDown className="size-4" />
          </button>
        </DropdownMenuTrigger>
        <RunOptionsMenuContent hasSelection={opened.selection} runButtonWidth={opened.width} onRun={onRun} {...menu} />
      </DropdownMenu>
    </div>
  );
}
