import { afterEach, expect, it, vi } from "vitest";
import { cleanup, render } from "vitest-browser-react";
import { useNotebookEvents, type NotebookEvent } from "./stream";

afterEach(async () => {
  await cleanup();
  vi.restoreAllMocks();
});

function Follow({ onEvent }: { onEvent: (event: NotebookEvent) => void }) {
  useNotebookEvents("n1", onEvent);
  return null;
}

const wait = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

it("waits before reconnecting to a stream that ends at once with nothing in it", async () => {
  let calls = 0;
  vi.spyOn(globalThis, "fetch").mockImplementation(async () => {
    // Without the pause this loop never yields; stop it so the test fails instead of hanging.
    if (++calls > 20) return new Promise<Response>(() => {});
    return new Response("");
  });
  await render(<Follow onEvent={() => {}} />);
  await wait(400);
  expect(calls).toBe(1);
});

it("reconnects at once after a stream that delivered events, from the last one", async () => {
  const seen: (string | null)[] = [];
  vi.spyOn(globalThis, "fetch").mockImplementation(async (_input, init) => {
    seen.push(new Headers(init?.headers).get("Last-Event-ID"));
    if (seen.length > 1) return new Promise<Response>(() => {});
    return new Response('id: 7\nevent: cell\ndata: {"cell_id":"c1"}\n\n');
  });
  const onEvent = vi.fn();
  await render(<Follow onEvent={onEvent} />);
  await expect.poll(() => seen, { timeout: 500 }).toEqual([null, "7"]);
  expect(onEvent).toHaveBeenCalledTimes(1);
});
