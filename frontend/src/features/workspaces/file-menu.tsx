import type { ComponentType } from "react";
import { shortcutLabel } from "@/lib/shortcut";
import {
  ContextMenuItem,
  ContextMenuLabel,
  ContextMenuSeparator,
  ContextMenuShortcut,
  ContextMenuSub,
  ContextMenuSubContent,
  ContextMenuSubTrigger,
} from "@/components/ui/context-menu";
import {
  DropdownMenuItem,
  DropdownMenuLabel,
  DropdownMenuSeparator,
  DropdownMenuShortcut,
  DropdownMenuSub,
  DropdownMenuSubContent,
  DropdownMenuSubTrigger,
} from "@/components/ui/dropdown-menu";
import { Copy, Download, FolderClosed, History, Link, Pencil, Trash2, Users, Workflow } from "./icons";
import { isEditableName, isNotebookName } from "./notebook/names";

type Icon = ComponentType<{ className?: string }>;

export type MenuItem =
  | { kind: "separator" }
  | { kind: "label"; text: string }
  | { kind: "submenu"; label: string; icon: Icon; items: { id: string; label: string; onSelect: () => void }[] }
  | {
      kind: "item";
      label: string;
      /** Without one the label keeps the place of an icon, so the names line up. */
      icon?: Icon;
      onSelect: () => void;
      disabled?: boolean;
      destructive?: boolean;
      shortcut?: string;
    };

const PARTS = {
  context: {
    Item: ContextMenuItem,
    Label: ContextMenuLabel,
    Separator: ContextMenuSeparator,
    Shortcut: ContextMenuShortcut,
    Sub: ContextMenuSub,
    SubContent: ContextMenuSubContent,
    SubTrigger: ContextMenuSubTrigger,
  },
  dropdown: {
    Item: DropdownMenuItem,
    Label: DropdownMenuLabel,
    Separator: DropdownMenuSeparator,
    Shortcut: DropdownMenuShortcut,
    Sub: DropdownMenuSub,
    SubContent: DropdownMenuSubContent,
    SubTrigger: DropdownMenuSubTrigger,
  },
};

/** A list of menu items, the same on right-click and from a button. */
export function MenuItems({ items, menu }: { items: MenuItem[]; menu: keyof typeof PARTS }) {
  const { Item, Label, Separator, Shortcut, Sub, SubContent, SubTrigger } = PARTS[menu];
  return items.map((item, index) => {
    if (item.kind === "separator") return <Separator key={index} />;
    if (item.kind === "label") return <Label key={index}>{item.text}</Label>;
    if (item.kind === "submenu")
      return (
        <Sub key={index}>
          <SubTrigger
            disabled={!item.items.length}
            className="data-[disabled]:pointer-events-none data-[disabled]:opacity-50"
          >
            <item.icon className="size-3.5" />
            {item.label}
          </SubTrigger>
          <SubContent className="w-52">
            {item.items.map((choice) => (
              <Item key={choice.id} onSelect={choice.onSelect}>
                <span className="truncate">{choice.label}</span>
              </Item>
            ))}
          </SubContent>
        </Sub>
      );
    return (
      <Item
        key={index}
        // `false` would still set the attribute the inset style looks for.
        inset={item.icon ? undefined : true}
        disabled={item.disabled}
        variant={item.destructive ? "destructive" : "default"}
        onSelect={item.onSelect}
      >
        {item.icon ? <item.icon className="size-3.5" /> : null}
        {item.label}
        {item.shortcut ? <Shortcut>{shortcutLabel(item.shortcut)}</Shortcut> : null}
      </Item>
    );
  });
}

/**
 * What a person can do with one file. Every menu that acts on a file ends with
 * this list, in this order: the row in the file panel, the tab's ⋮ and
 * right-click, the editor's File menu and the Notebook menu. Each menu puts
 * only its own commands before it. What the person may not do is disabled, so
 * an item never changes its place.
 */
export function fileMenuItems({
  name,
  writable,
  located = true,
  keys,
  moveTargets,
  onRename,
  onDuplicate,
  onMove,
  onMoveToSpace,
  onCopyLink,
  onCopyPath,
  onDownload,
  onSaveAsTask,
  onShowHistory,
  onDelete,
}: {
  name: string;
  writable: boolean;
  /** The file's row is known: without it a folder move, its path, history and deletion wait. */
  located?: boolean;
  /** The keys that do the same where this menu opens from. */
  keys?: { rename?: string; remove?: string };
  /** Other workspaces the person can edit. */
  moveTargets: { id: string; name: string }[];
  onRename: () => void;
  onDuplicate: () => void;
  onMove: () => void;
  onMoveToSpace: (spaceId: string) => void;
  onCopyLink: () => void;
  onCopyPath: () => void;
  onDownload: () => void;
  onSaveAsTask: () => void;
  onShowHistory: () => void;
  onDelete: () => void;
}): MenuItem[] {
  // Uploaded data (CSV, Excel, images) has no tab, no text to copy and no versions.
  const editable = isEditableName(name);
  const sql = editable && !isNotebookName(name) && !/\.(py|md|txt|json)$/i.test(name);
  const items: MenuItem[] = [
    { kind: "item", label: "Rename", icon: Pencil, disabled: !writable, shortcut: keys?.rename, onSelect: onRename },
  ];
  if (editable) items.push({ kind: "item", label: "Duplicate", icon: Copy, disabled: !writable, onSelect: onDuplicate });
  items.push(
    { kind: "item", label: "Move to folder…", icon: FolderClosed, disabled: !writable || !located, onSelect: onMove },
    {
      kind: "submenu",
      label: "Move to workspace",
      icon: Users,
      items: moveTargets.map((space) => ({ id: space.id, label: space.name, onSelect: () => onMoveToSpace(space.id) })),
    },
    { kind: "separator" },
  );
  if (editable) items.push({ kind: "item", label: "Copy link", icon: Link, onSelect: onCopyLink });
  items.push(
    { kind: "item", label: "Copy path", icon: Copy, disabled: !located, onSelect: onCopyPath },
    { kind: "item", label: "Download", icon: Download, onSelect: onDownload },
  );
  if (sql)
    items.push(
      { kind: "separator" },
      { kind: "item", label: "Save as task", icon: Workflow, disabled: !writable, onSelect: onSaveAsTask },
      { kind: "item", label: "Version history", icon: History, disabled: !located, onSelect: onShowHistory },
    );
  items.push(
    { kind: "separator" },
    {
      kind: "item",
      label: "Delete",
      icon: Trash2,
      destructive: true,
      disabled: !writable || !located,
      shortcut: keys?.remove,
      onSelect: onDelete,
    },
  );
  return items;
}
