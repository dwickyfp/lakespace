import { afterEach, expect, it, vi } from "vitest";
import { render } from "vitest-browser-react";
import { page } from "vitest/browser";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { previewRule, saveRule } from "./api";
import { RuleDialog } from "./rule-dialog";
import "@/styles/index.css";

vi.mock("./api", async (original) => ({
  ...(await original<typeof import("./api")>()),
  saveRule: vi.fn(),
  deleteRule: vi.fn(),
  previewRule: vi.fn(),
}));

afterEach(() => {
  vi.clearAllMocks();
});

it("saves the signal, direction and duration chosen from the menus", async () => {
  vi.mocked(previewRule).mockResolvedValue({
    samples: 0,
    warnings: 0,
    longest_minutes: 0,
    value: null,
  });
  vi.mocked(saveRule).mockResolvedValue({
    rule_id: "r1",
    revision: 1,
    definition: null,
    previous_definition: null,
  });
  const saved = vi.fn();
  await render(
    <QueryClientProvider client={new QueryClient()}>
      <RuleDialog close={() => {}} saved={saved} />
    </QueryClientProvider>,
  );

  await page.getByRole("textbox", { name: "Name" }).fill("Slow errors");
  await page.getByRole("combobox", { name: "Signal" }).click();
  await page
    .getByRole("option", { name: "query.error_ratio · Query error ratio" })
    .click();
  await page.getByRole("combobox", { name: "Threshold direction" }).click();
  await page.getByRole("option", { name: "Below" }).click();
  await page.getByRole("spinbutton", { name: "Threshold" }).fill("0.2");
  const duration = page.getByRole("combobox", { name: "Minimum duration" });
  await expect.element(duration).toMatchTextContent("10 minutes");
  await duration.click();
  await page.getByRole("option", { name: "Immediately" }).click();
  const channel = page.getByRole("combobox", { name: "Notify" });
  await expect.element(channel).toBeDisabled();
  await expect.element(channel).toMatchTextContent("OPS_ADMIN role · email");
  await expect
    .element(channel)
    .toHaveAccessibleDescription(
      "Email unavailable. Alerts appear in the OPS_ADMIN in-app feed.",
    );
  await page.getByRole("button", { name: "Save rule" }).click();

  await expect.poll(() => saved.mock.calls.length).toBe(1);
  expect(vi.mocked(saveRule).mock.calls[0][2]).toEqual({
    name: "Slow errors",
    signal: "query.error_ratio",
    direction: "below",
    threshold: 0.2,
    duration_minutes: 0,
    severity: "warning",
  });
});
