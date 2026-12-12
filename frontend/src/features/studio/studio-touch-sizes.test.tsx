import { useRef, useState } from "react";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { render } from "vitest-browser-react";
import { page } from "vitest/browser";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import "@/styles/index.css";
import { semanticViewsApi } from "@/features/intelligence/semantic-views-api";
import { listModelOptions } from "@/features/assistant/model-client";
import { Composer } from "./studio-composer";
import { capabilitiesApi } from "./capabilities-api";
import { myFilesApi } from "./files/api";
import { stageAttachApi } from "./stage-attach";

vi.mock("@/features/assistant/model-client", () => ({ listModelOptions: vi.fn() }));

/**
 * RULES §5b/§6: controls are 26 px (fields 28). The 44 px target belongs to a
 * touch screen; a Medium window (640–1023 px) driven by a mouse keeps the
 * desktop control sizes. The test browser has a fine pointer.
 */
function Harness() {
  const ref = useRef<HTMLTextAreaElement>(null);
  const [value, setValue] = useState("Hello");
  return (
    <Composer
      ref={ref}
      value={value}
      onChange={setValue}
      onKeyDown={() => {}}
      onSend={() => {}}
      onStop={() => {}}
      readingFiles={false}
      attachments={[]}
      onAddFiles={() => {}}
      onRemoveAttachment={() => {}}
      streaming={false}
      disabled={false}
      agent={{ agent_id: "a1", name: "Analyst" } as never}
      agents={[]}
      onSelectAgent={() => {}}
      agentPicker
      model={null}
      onModel={() => {}}
      threadId="t1"
      role="ANALYST"
    />
  );
}

beforeEach(() => {
  vi.mocked(listModelOptions).mockResolvedValue([]);
  vi.spyOn(capabilitiesApi, "skills").mockResolvedValue({ skills: [], count: 0, usage_days: 30 });
  vi.spyOn(capabilitiesApi, "memorySummary").mockResolvedValue({ count: 0, enabled: true });
  vi.spyOn(semanticViewsApi, "list").mockResolvedValue([]);
  vi.spyOn(myFilesApi, "list").mockResolvedValue({ files: [], total_bytes: 0 });
  vi.spyOn(stageAttachApi, "availability").mockResolvedValue({ available: true, max_bytes: 2_097_152, reason: null });
  vi.spyOn(stageAttachApi, "stages").mockResolvedValue({ stages: [] });
});

afterEach(() => {
  vi.restoreAllMocks();
});

it("keeps the desktop control sizes at Medium with a mouse", async () => {
  await page.viewport(800, 900);
  expect(window.matchMedia("(pointer: coarse)").matches).toBe(false);
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  render(
    <QueryClientProvider client={client}>
      <Harness />
    </QueryClientProvider>,
  );
  for (const name of ["Send", "Attach", "Model: Default model", "Agent: Analyst"]) {
    const control = page.getByRole("button", { name });
    await expect.element(control).toBeVisible();
    const { height } = control.element().getBoundingClientRect();
    expect(height, name).toBeGreaterThan(0);
    expect(height, name).toBeLessThanOrEqual(28);
  }
  // The model pill keeps its label at Medium with a mouse; it collapses to an icon only on touch.
  await expect.element(page.getByText("Default model", { exact: true })).toBeVisible();
});
