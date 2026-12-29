import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { page } from "vitest/browser";
import { render } from "vitest-browser-react";
import { useAuthStore } from "@/stores/auth-store";
import { NewTask } from "./new-task";

vi.mock("./api", () => ({
  fetchSchedulePreview: async () => ["2026-11-30T23:00:00Z"],
}));

const actor = {
  username: "rina",
  roles: ["ANALYST", "FINANCE_ETL"],
  activeRole: "ANALYST",
  securityContextVersion: 4,
};

beforeEach(() => useAuthStore.getState().auth.setUser(actor));
afterEach(() => {
  useAuthStore.getState().auth.reset();
  vi.restoreAllMocks();
});

async function preview() {
  await render(
    <QueryClientProvider client={new QueryClient()}>
      <NewTask
        close={() => {}}
        seed={{ name: "daily_margin_refresh", sql: ["SELECT 1"] }}
      />
    </QueryClientProvider>,
  );
  const roles = page.getByRole("combobox", { name: "Runs as" });
  await expect.element(roles).toMatchTextContent("ANALYST");
  await roles.click();
  await expect.element(page.getByRole("listbox")).toBeVisible();
  expect(
    page.getByRole("option").elements().map((option) => option.textContent),
  ).toEqual(actor.roles);
  await page.getByRole("option", { name: "FINANCE_ETL" }).click();
  await page.getByRole("button", { name: "Next" }).click();
  await page.getByRole("button", { name: "Next" }).click();
  await expect
    .element(page.getByText("daily_margin_refresh · runs as FINANCE_ETL"))
    .toBeVisible();
  await expect
    .element(page.getByRole("radio", { name: /When a file arrives/ }))
    .toBeDisabled();
  await expect
    .element(page.getByText(/Unavailable until pipes support stream triggers/))
    .toBeVisible();
  expect(useAuthStore.getState().auth.user?.activeRole).toBe("ANALYST");
  await page.getByRole("button", { name: "Create task", exact: true }).click();
}

it("keeps the draft and the active role when the user declines the switch", async () => {
  const fetch = vi.spyOn(globalThis, "fetch");
  await preview();
  await page.getByRole("button", { name: "Cancel" }).click();
  await expect
    .element(page.getByRole("button", { name: "Create task" }))
    .toBeVisible();
  expect(fetch).not.toHaveBeenCalled();
  expect(useAuthStore.getState().auth.user).toEqual(actor);
});

it("stops creation when the server refuses the confirmed role switch", async () => {
  const fetch = vi
    .spyOn(globalThis, "fetch")
    .mockResolvedValue(
      Response.json({ detail: "Role revoked" }, { status: 403 }),
    );
  await preview();
  await page.getByRole("button", { name: "Switch and create" }).click();
  await expect
    .element(page.getByRole("alert"))
    .toMatchTextContent("Role revoked");
  expect(fetch.mock.calls.map(([url]) => String(url))).toEqual([
    expect.stringMatching(/\/auth\/switch-role$/),
  ]);
  expect(useAuthStore.getState().auth.user).toEqual(actor);
});

it("submits the task with the confirmed session version and shows a governed refusal", async () => {
  const fetch = vi
    .spyOn(globalThis, "fetch")
    .mockResolvedValueOnce(
      Response.json({
        username: "rina",
        roles: actor.roles,
        active_role: "FINANCE_ETL",
        security_context_version: 5,
      }),
    )
    .mockResolvedValueOnce(
      Response.json({ detail: "Creation refused" }, { status: 403 }),
    );
  await preview();
  await page.getByRole("button", { name: "Switch and create" }).click();
  await expect
    .element(page.getByRole("alert"))
    .toMatchTextContent("Creation refused");
  expect(fetch.mock.calls.map(([url]) => String(url))).toEqual([
    expect.stringMatching(/\/auth\/switch-role$/),
    expect.stringMatching(/\/task-orchestration\/definitions$/),
  ]);
  expect(JSON.parse(String(fetch.mock.calls[1][1]?.body))).toEqual({
    role: "FINANCE_ETL",
    security_context_version: 5,
    sql: expect.stringContaining("CREATE TASK"),
  });
  expect(useAuthStore.getState().auth.user?.activeRole).toBe("FINANCE_ETL");
});

it("switches the schedule to a custom cron pattern from the Repeat menu", async () => {
  await render(
    <QueryClientProvider client={new QueryClient()}>
      <NewTask
        close={() => {}}
        seed={{ name: "daily_margin_refresh", sql: ["SELECT 1"] }}
      />
    </QueryClientProvider>,
  );
  await page.getByRole("button", { name: "Next" }).click();
  await page.getByRole("button", { name: "Next" }).click();
  const repeat = page.getByRole("combobox", { name: "Repeat" });
  await expect.element(repeat).toMatchTextContent("Every day");
  await expect.element(page.getByRole("textbox", { name: "Cron pattern" })).not.toBeInTheDocument();
  await expect.element(page.getByRole("button", { name: "Mon" })).toBeVisible();
  await repeat.click();
  await page.getByRole("option", { name: "Custom pattern" }).click();
  await expect.element(repeat).toMatchTextContent("Custom pattern");
  await expect.element(page.getByRole("textbox", { name: "Cron pattern" })).toBeVisible();
  await expect.element(page.getByRole("button", { name: "Mon" })).not.toBeInTheDocument();
});
