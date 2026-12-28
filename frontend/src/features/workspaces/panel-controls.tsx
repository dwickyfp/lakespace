import type { KeyboardEvent, MouseEvent, ReactNode } from "react";
import { useIsFetching, useQueryClient, type Query } from "@tanstack/react-query";
import { RefreshCw } from "./icons";
import { cn } from "@/lib/utils";
import { Button } from "@/components/ui/button";
import { Tabs, TabsList, TabsTrigger } from "@/components/ui/tabs";
import { ToggleGroup, ToggleGroupItem } from "@/components/ui/toggle-group";

/** A choice between two or more views in a 32 px track; the arrow keys move and choose. */
export function SegmentedControl<Value extends string>({
  label,
  value,
  options,
  onChange,
  className,
}: {
  label: string;
  value: Value;
  /** Value and text; an icon-only option also gives its name. */
  options: ReadonlyArray<readonly [Value, ReactNode, string?]>;
  onChange: (value: Value) => void;
  className?: string;
}) {
  return (
    <ToggleGroup
      type="single"
      size="control"
      spacing={0.5}
      aria-label={label}
      value={value}
      // Pressing the chosen segment again gives an empty value: one always stays on.
      onValueChange={(next) => {
        if (next) onChange(next as Value);
      }}
      className={cn("shrink-0", className)}
    >
      {options.map(([option, text, name]) => (
        <ToggleGroupItem
          key={option}
          value={option}
          aria-label={name}
          title={name}
          // The arrow keys only move the focus here; a radio also chooses.
          onFocus={() => {
            if (option !== value) onChange(option);
          }}
        >
          {text}
        </ToggleGroupItem>
      ))}
    </ToggleGroup>
  );
}

/**
 * The underlined tabs over a panel. `onSelect` also runs for the open tab, so
 * a click on it opens a collapsed panel again.
 */
export function PanelTabs({
  label,
  value,
  tabs,
  onSelect,
}: {
  label: string;
  value: string;
  tabs: ReadonlyArray<readonly [string, string]>;
  onSelect: (value: string) => void;
}) {
  return (
    <Tabs value={value} onValueChange={onSelect} className="-mb-px shrink-0 gap-0">
      <TabsList aria-label={label} className="h-9 border-b-0">
        {tabs.map(([tab, text]) => (
          <TabsTrigger
            key={tab}
            value={tab}
            // The panel under the tabs is not a Radix TabsContent.
            aria-controls={undefined}
            onClick={() => {
              if (tab === value) onSelect(tab);
            }}
            className="focus-visible:ring-inset focus-visible:ring-offset-0 group-data-[variant=underline]/tabs:h-9"
          >
            {text}
          </TabsTrigger>
        ))}
      </TabsList>
    </Tabs>
  );
}

const DATABASE_KEYS = new Set(["object-databases", "db-schemas", "db-objects", "schema-tree"]);
const isDatabaseQuery = (query: Query) => DATABASE_KEYS.has(String(query.queryKey[0]));

/** Reads the open databases again; the icon turns until the last answer is in. */
export function RefreshDatabasesButton() {
  const queryClient = useQueryClient();
  const busy = useIsFetching({ predicate: isDatabaseQuery }) > 0;
  return (
    <Button
      size="icon-row"
      variant="ghost"
      aria-label="Refresh database explorer"
      title="Refresh"
      aria-busy={busy}
      onClick={() => {
        if (!busy) void queryClient.invalidateQueries({ predicate: isDatabaseQuery });
      }}
    >
      <RefreshCw className={cn(busy && "animate-spin motion-reduce:animate-none")} />
    </Button>
  );
}

const RESIZE_STEP = 16;

/**
 * The line over the results. Drag it, or focus it and press the up or down
 * arrow (Shift for larger steps, Home and End for either end).
 */
export function ResultsResizeHandle({
  height,
  min,
  max,
  onDragStart,
  onHeight,
}: {
  height: number;
  min: number;
  max: number;
  onDragStart: (event: MouseEvent<HTMLDivElement>) => void;
  onHeight: (height: number) => void;
}) {
  const top = Math.max(min, max);
  const onKeyDown = (event: KeyboardEvent<HTMLDivElement>) => {
    const step = event.shiftKey ? RESIZE_STEP * 4 : RESIZE_STEP;
    const next =
      event.key === "ArrowUp"
        ? height + step
        : event.key === "ArrowDown"
          ? height - step
          : event.key === "Home"
            ? min
            : event.key === "End"
              ? top
              : null;
    if (next === null) return;
    event.preventDefault();
    onHeight(Math.min(top, Math.max(min, next)));
  };
  return (
    <div
      role="separator"
      aria-orientation="horizontal"
      aria-label="Resize results panel"
      aria-valuemin={min}
      aria-valuemax={top}
      aria-valuenow={Math.min(top, Math.max(min, Math.round(height)))}
      aria-valuetext={`Results ${Math.round(height)} px`}
      tabIndex={0}
      title="Drag to resize"
      className="absolute inset-x-0 -top-px z-20 h-1.5 cursor-row-resize outline-none hover:bg-lake/30 focus-visible:bg-lake"
      onMouseDown={(event) => {
        // The drag cancels the browser's own focus; the arrow keys need it.
        event.currentTarget.focus();
        onDragStart(event);
      }}
      onKeyDown={onKeyDown}
    />
  );
}
