import {
  type PointerEvent as ReactPointerEvent,
  type ReactNode,
  useEffect,
  useLayoutEffect,
  useRef,
  useState,
} from "react";
import {
  ArrowRight,
  Columns2,
  Ellipsis,
  FileCode,
  FolderOpen,
  MoreVertical,
  NotebookPen,
  Pin,
  PinOff,
  Minimize2,
  Plus,
  Rows2,
  X,
} from "./icons";
import { Button } from "@/components/ui/button";
import {
  ContextMenu,
  ContextMenuContent,
  ContextMenuTrigger,
} from "@/components/ui/context-menu";
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuLabel,
  DropdownMenuSeparator,
  DropdownMenuShortcut,
  DropdownMenuTrigger,
} from "@/components/ui/dropdown-menu";
import { Input } from "@/components/ui/input";
import { Popover, PopoverAnchor, PopoverContent } from "@/components/ui/popover";
import { shortcutLabel } from "@/lib/shortcut";
import { cn } from "@/lib/utils";
import type { GroupDirection } from "./editor-groups";
import { MenuItems, type MenuItem } from "./file-menu";
import type { WorkspaceTabState } from "./types";

/** Split and group commands of one editor group (frames 02s–02v). */
export type EditorGroupCommands = {
  /** Two groups are open. */
  split: boolean;
  /** How the groups sit: side by side (row) or one over the other (column). */
  direction: GroupDirection;
  /** Opens the file in a new group beside (row) or under (column) this one. */
  onSplit: (direction: GroupDirection, id: string) => void;
  onMoveToOtherGroup: (id: string) => void;
  onJoinGroups: () => void;
  onCloseGroup: () => void;
};

type TabGeometry = { id: string; left: number; right: number; width: number };
type PendingDrag = {
  id: string;
  pointerId: number;
  startX: number;
  startY: number;
  /** Below this line the tab has left the strip, over the editor (02u). */
  outBelow: number;
  /** Where the tab was held, from its top-left corner. */
  grab: { x: number; y: number };
  fromIndex: number;
  geometry: TabGeometry[];
  moved: boolean;
  out: boolean;
};

/** A tab dragged out of the strip, over the editor (frame 02u). */
export type TabDragOut = { id: string; x: number; y: number; grab: { x: number; y: number } };
type DragPreview = {
  id: string;
  fromIndex: number;
  targetIndex: number;
  width: number;
  offsetX: number;
  settling: boolean;
  /** The tab is over the editor: its place shows an empty slot. */
  out?: boolean;
};

function getTabTargetIndex(
  geometry: TabGeometry[],
  draggedId: string,
  draggedCenterX: number,
) {
  return geometry.filter(
    (tab) =>
      tab.id !== draggedId && draggedCenterX > (tab.left + tab.right) / 2,
  ).length;
}

export function WorkspaceTabStrip({
  tabs,
  openTabIds,
  activeTabId,
  onActivate,
  onClose,
  onCloseMany,
  onReorder,
  onRename,
  onNewFile,
  fileItems,
  onReveal,
  pinnedIds,
  onTogglePin,
  tabWidth = 180,
  focused = false,
  groupCommands,
  onDragOut,
  onDropOut,
}: {
  tabs: Record<string, WorkspaceTabState>;
  openTabIds: string[];
  activeTabId: string | null;
  onActivate: (id: string) => void;
  onClose: (id: string) => void;
  /** Closes several tabs at once; falls back to closing them one by one. */
  onCloseMany?: (ids: string[]) => void;
  onReorder: (fromId: string, toId: string) => void;
  onRename: (id: string, name: string) => Promise<boolean>;
  onNewFile: () => void;
  /** Shows the file in the workspace panel. */
  onReveal?: (id: string) => void;
  /** Pinned tabs sit first, show a pin instead of ×, and stay open on Close others or Close all. */
  pinnedIds?: ReadonlySet<string>;
  /** Each tab's width: 150, or 128 beside Astro's review (02b). */
  tabWidth?: number;
  onTogglePin?: (id: string) => void;
  /** What the person can do with the file; `rename` opens the name field on the tab. */
  fileItems: (id: string, rename: () => void) => MenuItem[];
  /** The focused group marks its active tab with a lake line. */
  focused?: boolean;
  /** Split and group commands: the trailing split button and editor menu. */
  groupCommands?: EditorGroupCommands;
  /** A tab pulled down out of the strip moves with the pointer; null when it comes back. */
  onDragOut?: (drag: TabDragOut | null) => void;
  /** A tab let go over the editor. */
  onDropOut?: (drag: TabDragOut) => void;
}) {
  const tabElements = useRef(new Map<string, HTMLDivElement>());
  const pendingDrag = useRef<PendingDrag | null>(null);
  const frame = useRef<number | null>(null);
  const settleTimer = useRef<number | null>(null);
  const suppressClick = useRef(false);
  const renamePicked = useRef(false);
  const [preview, setPreview] = useState<DragPreview | null>(null);
  const [renamingId, setRenamingId] = useState<string | null>(null);
  const visibleTabIds = openTabIds.filter((id) => tabs[id]);
  const closeMany = (ids: string[]) => {
    const closable = ids.filter((id) => !pinnedIds?.has(id));
    if (onCloseMany) onCloseMany(closable);
    else closable.forEach(onClose);
  };
  const scroller = useRef<HTMLDivElement>(null);

  // Bring the active tab into view inside the strip, also when the strip
  // narrows (a smaller window or the file panel opening).
  useEffect(() => {
    const strip = scroller.current;
    if (!strip) return;
    const reveal = () => {
      const tab = activeTabId ? tabElements.current.get(activeTabId) : null;
      if (!tab) return;
      const left = tab.offsetLeft;
      if (left < strip.scrollLeft) strip.scrollLeft = left;
      else if (left + tab.offsetWidth > strip.scrollLeft + strip.clientWidth)
        strip.scrollLeft = left + tab.offsetWidth - strip.clientWidth;
    };
    reveal();
    if (typeof ResizeObserver === "undefined") return;
    const observer = new ResizeObserver(reveal);
    observer.observe(strip);
    return () => observer.disconnect();
  }, [activeTabId, visibleTabIds.length]);

  useEffect(
    () => () => {
      if (frame.current !== null) cancelAnimationFrame(frame.current);
      if (settleTimer.current !== null)
        window.clearTimeout(settleTimer.current);
    },
    [],
  );

  function previewAt(drag: PendingDrag, clientX: number): DragPreview {
    const source = drag.geometry[drag.fromIndex];
    const offsetX = clientX - drag.startX;
    return {
      id: drag.id,
      fromIndex: drag.fromIndex,
      targetIndex: getTabTargetIndex(
        drag.geometry,
        drag.id,
        source.left + source.width / 2 + offsetX,
      ),
      width: source.width,
      offsetX,
      settling: false,
    };
  }

  function startDrag(event: ReactPointerEvent<HTMLButtonElement>, id: string) {
    if (!event.isPrimary || event.button !== 0 || preview?.settling)
      return;
    const geometry = visibleTabIds.flatMap((tabId) => {
      const element = tabElements.current.get(tabId);
      if (!element) return [];
      const { left, right, width } = element.getBoundingClientRect();
      return [{ id: tabId, left, right, width }];
    });
    const fromIndex = geometry.findIndex((tab) => tab.id === id);
    if (fromIndex < 0) return;
    const tabBox = tabElements.current.get(id)?.getBoundingClientRect();
    const stripBox = scroller.current?.getBoundingClientRect();
    pendingDrag.current = {
      id,
      pointerId: event.pointerId,
      startX: event.clientX,
      startY: event.clientY,
      outBelow: (stripBox?.bottom ?? event.clientY) + 12,
      grab: { x: event.clientX - (tabBox?.left ?? event.clientX), y: event.clientY - (tabBox?.top ?? event.clientY) },
      fromIndex,
      geometry,
      moved: false,
      out: false,
    };
    event.currentTarget.setPointerCapture(event.pointerId);
  }

  function moveDrag(event: ReactPointerEvent<HTMLButtonElement>) {
    const drag = pendingDrag.current;
    if (!drag || drag.pointerId !== event.pointerId) return;
    if (
      !drag.moved &&
      Math.abs(event.clientX - drag.startX) < 5 &&
      Math.abs(event.clientY - drag.startY) < 5
    )
      return;
    drag.moved = true;
    const clientX = event.clientX;
    const clientY = event.clientY;
    const out = Boolean(onDragOut) && clientY > drag.outBelow;
    if (out !== drag.out) {
      drag.out = out;
      if (!out) onDragOut?.(null);
    }
    if (frame.current !== null) cancelAnimationFrame(frame.current);
    frame.current = requestAnimationFrame(() => {
      frame.current = null;
      // Once a frame: the page draws the drop targets under the pointer.
      if (out && pendingDrag.current === drag) onDragOut?.({ id: drag.id, x: clientX, y: clientY, grab: drag.grab });
      const next = previewAt(drag, clientX);
      setPreview(
        out
          ? { ...next, targetIndex: next.fromIndex, offsetX: 0, out: true }
          : next,
      );
    });
  }

  function finishDrag(event: ReactPointerEvent<HTMLButtonElement>) {
    const drag = pendingDrag.current;
    if (!drag || drag.pointerId !== event.pointerId) return;
    pendingDrag.current = null;
    if (frame.current !== null) {
      cancelAnimationFrame(frame.current);
      frame.current = null;
    }
    if (!drag.moved) return;
    suppressClick.current = true;
    window.setTimeout(() => {
      suppressClick.current = false;
    }, 0);
    if (drag.out) {
      onDragOut?.(null);
      setPreview(null);
      onDropOut?.({ id: drag.id, x: event.clientX, y: event.clientY, grab: drag.grab });
      return;
    }
    const next = previewAt(drag, event.clientX);
    const target = drag.geometry[next.targetIndex];
    const source = drag.geometry[drag.fromIndex];
    const destinationLeft =
      next.targetIndex > drag.fromIndex
        ? target.right - source.width
        : target.left;
    setPreview({
      ...next,
      offsetX: destinationLeft - source.left,
      settling: true,
    });
    settleTimer.current = window.setTimeout(() => {
      if (next.targetIndex !== drag.fromIndex) onReorder(drag.id, target.id);
      setPreview(null);
      settleTimer.current = null;
    }, 150);
  }

  function cancelDrag(event: ReactPointerEvent<HTMLButtonElement>) {
    if (pendingDrag.current?.pointerId !== event.pointerId) return;
    if (pendingDrag.current.out) onDragOut?.(null);
    pendingDrag.current = null;
    if (frame.current !== null) cancelAnimationFrame(frame.current);
    frame.current = null;
    setPreview(null);
  }

  function startRename(id: string) {
    setRenamingId(id);
  }

  // Rename opens its own field: the closing menu must not take the focus back.
  function renameFromMenu(id: string) {
    renamePicked.current = true;
    window.setTimeout(() => startRename(id), 0);
  }
  function keepRenameFocus(event: Event) {
    if (renamePicked.current) event.preventDefault();
    renamePicked.current = false;
  }

  /** The tab's own commands, then the list every file menu shares. */
  function tabMenuItems(id: string, index: number): MenuItem[] {
    const pinned = pinnedIds?.has(id);
    return [
      { kind: "item", label: "Close", icon: X, shortcut: "⌘W", onSelect: () => onClose(id) },
      {
        kind: "item",
        label: "Close other tabs",
        disabled: visibleTabIds.length < 2,
        onSelect: () => closeMany(visibleTabIds.filter((other) => other !== id)),
      },
      {
        kind: "item",
        label: "Close tabs to the right",
        disabled: index === visibleTabIds.length - 1,
        onSelect: () => closeMany(visibleTabIds.slice(index + 1)),
      },
      {
        kind: "item",
        label: "Close saved tabs",
        onSelect: () => closeMany(visibleTabIds.filter((other) => tabs[other].content === tabs[other].savedContent)),
      },
      { kind: "item", label: "Close all tabs", shortcut: "⇧⌘W", onSelect: () => closeMany(visibleTabIds) },
      { kind: "separator" },
      ...(onTogglePin
        ? [{ kind: "item", label: pinned ? "Unpin tab" : "Pin tab", icon: pinned ? PinOff : Pin, onSelect: () => onTogglePin(id) } as MenuItem]
        : []),
      ...(onReveal
        ? [{ kind: "item", label: "Reveal in workspace", icon: FolderOpen, onSelect: () => onReveal(id) } as MenuItem]
        : []),
      ...(groupCommands?.split
        ? [{ kind: "item", label: "Move to other group", icon: ArrowRight, shortcut: "⌃⌘→", onSelect: () => groupCommands.onMoveToOtherGroup(id) } as MenuItem]
        : []),
      ...(onTogglePin || onReveal || groupCommands?.split ? [{ kind: "separator" } as MenuItem] : []),
      ...fileItems(id, () => renameFromMenu(id)),
    ];
  }

  return (
    <div className="flex min-w-0 flex-1 items-center gap-0.5">
      {/* Tabs scroll here, not the workspace: an overflowing strip would push
          the whole layout sideways when a tab is focused. */}
      <div
        ref={scroller}
        className="relative flex min-w-0 items-center gap-0.5 overflow-x-auto overflow-y-hidden py-1 [scrollbar-width:none] [&::-webkit-scrollbar]:hidden"
      >
        {visibleTabIds.map((id, index) => {
          const tab = tabs[id];
          if (!tab) return null;
          const isActive = activeTabId === id;
          const isDragging = preview?.id === id;
          const unsaved = tab.content !== tab.savedContent;
          const shifted =
            preview &&
            !isDragging &&
            (preview.targetIndex > preview.fromIndex &&
            index > preview.fromIndex &&
            index <= preview.targetIndex
              ? -preview.width
              : preview.targetIndex < preview.fromIndex &&
                  index >= preview.targetIndex &&
                  index < preview.fromIndex
                ? preview.width
                : 0);
          const offsetX = isDragging ? preview.offsetX : shifted || 0;
          const notebook = tab.title.toLowerCase().endsWith(".ipynb");
          const Icon = notebook ? NotebookPen : FileCode;
          const showMenu = isActive || renamingId === id;
          const menuItems = tabMenuItems(id, index);
          return (
            <ContextMenu key={id}>
              <ContextMenuTrigger asChild>
                <div
                  ref={(element) => {
                    if (element) tabElements.current.set(id, element);
                    else tabElements.current.delete(id);
                  }}
                  data-active={isActive ? "true" : undefined}
                  style={{
                    ...(offsetX ? { transform: `translate3d(${offsetX}px, 0, 0)` } : {}),
                    ...(tabWidth !== 180 ? { width: tabWidth } : {}),
                  }}
                  className={cn(
                    // 180 x 32, radius 8, padding 0 4 0 10, gap 6 and 24 px
                    // buttons (shadcn sizes, DESIGN.md 2.8); the active tab is raised (white, border, 1 px shadow).
                    "group relative flex h-8 w-[180px] shrink-0 items-center rounded-md border",
                    isActive
                      ? "z-10 border-border bg-surface shadow-[0_1px_2px_rgb(24_24_27/0.05)]"
                      : "border-transparent hover:bg-muted",
                    preview && "will-change-transform",
                    preview &&
                      (!isDragging || preview.settling) &&
                      "transition-transform duration-150 ease-out",
                    isDragging && !preview.out && "z-30 shadow-md",
                    isDragging &&
                      preview.out &&
                      "border-transparent bg-transparent shadow-none [&>*:not([data-tab-slot])]:invisible",
                  )}
                >
                  {isDragging && preview.out ? (
                    <span
                      aria-hidden
                      data-tab-slot
                      className="pointer-events-none absolute -top-px left-0 z-10 h-8 w-[calc(100%-2px)] rounded-[6px] border border-dashed border-input bg-muted"
                    />
                  ) : null}
                  {isActive && focused && !(isDragging && preview.out) ? (
                    <span aria-hidden data-focused-line className="pointer-events-none absolute -top-[5px] inset-x-1.5 h-0.5 rounded-[1px] bg-lake" />
                  ) : null}
                  <button
                    type="button"
                    onPointerDown={(event) => startDrag(event, id)}
                    onPointerMove={moveDrag}
                    onPointerUp={finishDrag}
                    onPointerCancel={cancelDrag}
                    onClick={() => {
                      if (!suppressClick.current) onActivate(id);
                    }}
                    onKeyDown={(event) => {
                      if (event.key === "F2") {
                        event.preventDefault();
                        startRename(id);
                        return;
                      }
                      if (
                        !event.altKey ||
                        !["ArrowLeft", "ArrowRight"].includes(event.key)
                      )
                        return;
                      const neighbor =
                        visibleTabIds[
                          index + (event.key === "ArrowLeft" ? -1 : 1)
                        ];
                      if (!neighbor) return;
                      event.preventDefault();
                      onReorder(id, neighbor);
                    }}
                    title={tab.title}
                    className={cn(
                      "flex h-full min-w-0 flex-1 cursor-grab touch-none select-none items-center gap-1.5 rounded-md pl-2.5 outline-none focus-visible:ring-2 focus-visible:ring-ring active:cursor-grabbing",
                      isActive
                        ? "type-body-medium text-foreground"
                        : "type-body text-ink-secondary",
                    )}
                  >
                    <Icon
                      aria-hidden
                      className={cn(
                        "size-4 shrink-0",
                        isActive ? "text-foreground" : "text-muted-foreground",
                      )}
                    />
                    <span className="truncate">{tab.title}</span>
                  </button>
                  <div className="flex shrink-0 items-center pr-1 pl-0.5">
                    <RenamePopover
                      title={tab.title}
                      open={renamingId === id}
                      onOpenChange={(open) => setRenamingId(open ? id : null)}
                      onRename={(name) => onRename(id, name)}
                      menu={
                        <DropdownMenuContent align="start" className="w-[236px]" onCloseAutoFocus={keepRenameFocus}>
                          <MenuItems items={menuItems} menu="dropdown" />
                        </DropdownMenuContent>
                      }
                      triggerClassName={cn(
                        showMenu
                          ? "flex"
                          : "hidden group-hover:flex group-focus-within:flex",
                      )}
                    />
                    {unsaved ? (
                      <span
                        role="img"
                        aria-label="Unsaved changes"
                        className="mx-[9px] size-1.5 rounded-full bg-muted-foreground group-hover:hidden"
                      />
                    ) : null}
                    {pinnedIds?.has(id) ? (
                      <button
                        type="button"
                        aria-label={`Unpin ${tab.title}`}
                        className="flex size-6 items-center justify-center rounded-sm text-muted-foreground outline-none hover:bg-emphasis hover:text-foreground focus-visible:ring-2 focus-visible:ring-ring"
                        onClick={() => onTogglePin?.(id)}
                      >
                        <Pin className="size-4" />
                      </button>
                    ) : (
                    <button
                      type="button"
                      aria-label={`Close ${tab.title}`}
                      className={cn(
                        "relative tap-area size-6 items-center justify-center rounded-sm text-muted-foreground outline-none hover:bg-emphasis hover:text-foreground focus-visible:ring-2 focus-visible:ring-ring",
                        unsaved ? "hidden group-hover:flex" : "flex",
                      )}
                      onClick={() => onClose(id)}
                    >
                      <X className="size-4" />
                    </button>
                    )}
                  </div>
                </div>
              </ContextMenuTrigger>
              <ContextMenuContent
                className="max-h-(--radix-context-menu-content-available-height) w-[236px] overflow-y-auto"
                onCloseAutoFocus={keepRenameFocus}
              >
                <MenuItems items={menuItems} menu="context" />
              </ContextMenuContent>
            </ContextMenu>
          );
        })}
      </div>
      <Button
        type="button"
        size="icon-control"
        variant="ghost"
        title="New file"
        aria-label="New file"
        onClick={onNewFile}
      >
        <Plus />
      </Button>
      {groupCommands ? (
        <>
          <span className="flex-1" />
          <Button
            type="button"
            size="icon-control"
            variant="ghost"
            title={groupCommands.split && groupCommands.direction === "column" ? "Split down" : "Split right"}
            aria-label={groupCommands.split && groupCommands.direction === "column" ? "Split down" : "Split right"}
            disabled={!activeTabId}
            onClick={() => {
              if (activeTabId)
                groupCommands.onSplit(groupCommands.split ? groupCommands.direction : "row", activeTabId);
            }}
          >
            {groupCommands.split && groupCommands.direction === "column" ? <Rows2 /> : <Columns2 />}
          </Button>
          <DropdownMenu>
            <DropdownMenuTrigger asChild>
              <Button type="button" size="icon-control" variant="ghost" aria-label="Editor menu" title="Editor menu" disabled={!activeTabId}>
                <Ellipsis />
              </Button>
            </DropdownMenuTrigger>
            {activeTabId ? (
              <EditorMenuItems
                commands={groupCommands}
                id={activeTabId}
              />
            ) : null}
          </DropdownMenu>
        </>
      ) : null}
    </div>
  );
}

/**
 * The editor menu (frame 02v), from the ⋯ at the end of the tab row: split
 * and group commands only. What acts on the file is in the tab's own menu.
 */
function EditorMenuItems({ commands, id }: { commands: EditorGroupCommands; id: string }) {
  return (
    <DropdownMenuContent align="end" className="w-[260px]">
      <DropdownMenuLabel>Split editor</DropdownMenuLabel>
      <DropdownMenuItem onSelect={() => commands.onSplit("row", id)}>
        <Columns2 className="size-3.5" />
        Split right
        <DropdownMenuShortcut>{shortcutLabel("⌘\\")}</DropdownMenuShortcut>
      </DropdownMenuItem>
      <DropdownMenuItem onSelect={() => commands.onSplit("column", id)}>
        <Rows2 className="size-3.5" />
        Split down
        <DropdownMenuShortcut>{shortcutLabel("⌘K ⌘\\")}</DropdownMenuShortcut>
      </DropdownMenuItem>
      <DropdownMenuSeparator />
      <DropdownMenuLabel>Group</DropdownMenuLabel>
      <DropdownMenuItem onSelect={() => commands.onMoveToOtherGroup(id)}>
        <ArrowRight className="size-3.5" />
        Move to other group
        <DropdownMenuShortcut>{shortcutLabel("⌃⌘→")}</DropdownMenuShortcut>
      </DropdownMenuItem>
      <DropdownMenuItem disabled={!commands.split} onSelect={commands.onJoinGroups}>
        <Minimize2 className="size-3.5" />
        Join groups
      </DropdownMenuItem>
      <DropdownMenuItem disabled={!commands.split} onSelect={commands.onCloseGroup}>
        <X className="size-3.5" />
        Close group
        <DropdownMenuShortcut>{shortcutLabel("⌘K W")}</DropdownMenuShortcut>
      </DropdownMenuItem>
    </DropdownMenuContent>
  );
}

const triggerButtonClass =
  "relative tap-area size-6 items-center justify-center rounded-sm text-muted-foreground outline-none hover:bg-emphasis hover:text-foreground focus-visible:ring-2 focus-visible:ring-ring";

/**
 * The tab's ⋮ opens the file's menu. Its Rename, or F2, opens a small name
 * field on the tab (frame 02e): it edits the name without its extension, which
 * is kept; the file keeps its id, so links to it still work.
 */
function RenamePopover({
  title,
  open,
  onOpenChange,
  onRename,
  triggerClassName,
  menu,
}: {
  title: string;
  open: boolean;
  onOpenChange: (open: boolean) => void;
  onRename: (name: string) => Promise<boolean>;
  triggerClassName?: string;
  menu: ReactNode;
}) {
  const dot = title.lastIndexOf(".");
  const stem = dot > 0 ? title.slice(0, dot) : title;
  const extension = dot > 0 ? title.slice(dot) : "";
  const [value, setValue] = useState(stem);
  const [busy, setBusy] = useState(false);
  // Frame 02e: the popover lines up with the tab's left edge, not the ⋮.
  const triggerRef = useRef<HTMLButtonElement>(null);
  const [alignOffset, setAlignOffset] = useState(0);
  useEffect(() => {
    if (open) setValue(stem);
  }, [open, stem]);
  useLayoutEffect(() => {
    const trigger = triggerRef.current;
    const tab = trigger?.parentElement?.parentElement;
    if (!open || !trigger || !tab) return;
    setAlignOffset(Math.round(tab.getBoundingClientRect().left - trigger.getBoundingClientRect().left) - 1);
  }, [open]);

  async function submit() {
    const next = value.trim();
    if (!next || busy) return;
    const name = `${next}${extension}`;
    if (name === title) {
      onOpenChange(false);
      return;
    }
    setBusy(true);
    const saved = await onRename(name);
    setBusy(false);
    if (saved) onOpenChange(false);
  }

  return (
    <Popover open={open} onOpenChange={onOpenChange}>
      <DropdownMenu>
        <PopoverAnchor asChild>
          <DropdownMenuTrigger asChild>
            <button
              ref={triggerRef}
              type="button"
              aria-label={`Options for ${title}`}
              title="File menu"
              className={cn(triggerButtonClass, triggerClassName)}
            >
              <MoreVertical className="size-4" />
            </button>
          </DropdownMenuTrigger>
        </PopoverAnchor>
        {menu}
      </DropdownMenu>
      <PopoverContent
        align="start"
        alignOffset={alignOffset}
        sideOffset={7}
        className="flex w-[280px] flex-col gap-2 p-3"
        onOpenAutoFocus={(event) => {
          event.preventDefault();
          const input = (event.currentTarget as HTMLElement).querySelector("input");
          input?.focus();
          input?.select();
        }}
      >
        <h3 className="type-title-section text-foreground">Rename file</h3>
        {/* The kit's standalone Input (26 px, 8 px sides), not the 28 px dialog field. */}
        <Input
          className="h-[26px] px-2"
          aria-label={`Rename ${title}`}
          value={value}
          onChange={(event) => setValue(event.target.value)}
          onKeyDown={(event) => {
            if (event.key === "Enter") {
              if (event.nativeEvent.isComposing) return;
              event.preventDefault();
              void submit();
            }
          }}
        />
        <p className="type-caption text-muted-foreground">
          {extension
            ? `Keeps the ${extension} extension. Links to this file still work.`
            : "Links to this file still work."}
        </p>
        <div className="flex justify-end gap-1.5">
          <Button size="sm" variant="ghost" onClick={() => onOpenChange(false)}>
            Cancel
          </Button>
          <Button size="sm" disabled={busy || !value.trim()} onClick={() => void submit()}>
            Rename
          </Button>
        </div>
      </PopoverContent>
    </Popover>
  );
}
