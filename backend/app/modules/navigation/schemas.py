"""Sidebar API models (RULES §10c, frames S4 and S5)."""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, Field, field_validator, model_validator

SectionId = Literal["develop", "ai", "monitor", "admin"]

#: The four sections in their designed order, with the pages each holds.
SECTIONS: dict[SectionId, tuple[str, ...]] = {
    "develop": ("/workspaces", "/database-explorer", "/tasks", "/connections"),
    "ai": (
        "/agents",
        "/agents/skills",
        "/agents/tools",
        "/ai-search",
        "/semantic-views",
        "/business-ontology",
        "/ml-models",
        "/feature-store",
        "/entities",
    ),
    "monitor": (
        "/monitoring/queries",
        "/monitoring/loads",
        "/monitoring/ai",
        "/monitoring/cluster",
        "/monitoring/health",
    ),
    "admin": (
        "/users",
        "/roles",
        "/access-control",
        "/monitoring/audit",
        "/ai-providers",
        "/settings",
        "/migration",
    ),
}
#: The seven sections saved layouts name from before they were grouped: the
#: section each is part of now, and the pages it held.
_MERGED: dict[str, tuple[SectionId, tuple[str, ...]]] = {
    "ai": ("ai", ("/agents", "/agents/skills", "/agents/tools", "/ai-search")),
    "semantics": ("ai", ("/semantic-views", "/business-ontology")),
    "ml": ("ai", ("/entities", "/feature-store", "/ml-models")),
    "governance": ("admin", ("/users", "/roles", "/access-control", "/monitoring/audit")),
    "admin": ("admin", ("/ai-providers", "/settings", "/migration")),
}
PAGES = frozenset(page for pages in SECTIONS.values() for page in pages)
#: Pages a person cannot hide on their own; their section can still be switched
#: off (frame S5, coordinator decision 2026-12-05).
REQUIRED_PAGES = frozenset({"/monitoring/cluster", "/monitoring/health"})


class SidebarLayout(BaseModel):
    """What the person chose in Customize sidebar: section order and what they hid."""

    order: list[SectionId] = Field(default_factory=lambda: list(SECTIONS))
    hidden: list[SectionId] = Field(default_factory=list)
    hidden_pages: list[str] = Field(default_factory=list, max_length=len(PAGES))

    @model_validator(mode="before")
    @classmethod
    def regroup(cls, data: Any) -> Any:
        """Read a layout saved with the earlier seven sections as the four of today.

        A joined section takes the place of its first part. A part the person had
        hidden keeps its pages hidden, or the whole section when every part was.
        """
        order = data.get("order") if isinstance(data, dict) else None
        if not isinstance(order, list) or not {"semantics", "ml", "governance"} & set(
            key for key in order if isinstance(key, str)
        ):
            return data
        hidden = [key for key in data.get("hidden") or [] if isinstance(key, str)]
        pages = list(data.get("hidden_pages") or [])
        now_hidden: list[str] = []
        for key in hidden:
            section, held = _MERGED.get(key, (key, ()))
            parts = [part for part, (into, _) in _MERGED.items() if into == section]
            if all(part in hidden for part in parts):
                now_hidden.append(section)
            else:
                pages.extend(held)
        moved = [_MERGED[key][0] if key in _MERGED else key for key in order]
        return {
            "order": list(dict.fromkeys(moved)),
            "hidden": now_hidden,
            "hidden_pages": list(dict.fromkeys(pages)),
        }

    @field_validator("order")
    @classmethod
    def complete(cls, order: list[SectionId]) -> list[SectionId]:
        if sorted(order) != sorted(SECTIONS):
            raise ValueError("Order must name every sidebar section once")
        return order

    @field_validator("hidden")
    @classmethod
    def unique(cls, hidden: list[SectionId]) -> list[SectionId]:
        return list(dict.fromkeys(hidden))

    @field_validator("hidden_pages")
    @classmethod
    def known(cls, pages: list[str]) -> list[str]:
        unknown = [page for page in pages if page not in PAGES]
        if unknown:
            raise ValueError("Unknown sidebar page")
        if any(page in REQUIRED_PAGES for page in pages):
            raise ValueError("Cluster Monitor and Production Health cannot be hidden")
        return list(dict.fromkeys(pages))


class Sidebar(BaseModel):
    """The caller's layout and the sections their active role may use."""

    layout: SidebarLayout
    available: list[SectionId]
    role: str | None = None
