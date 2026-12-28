import { describe, expect, it, vi } from "vitest";
import { createSaveQueue } from "./save-queue";

const settle = () => new Promise((resolve) => setTimeout(resolve, 0));

function deferred<T>() {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>((done) => {
    resolve = done;
  });
  return { promise, resolve };
}

describe("save queue", () => {
  it("starts a save only after the file's earlier save has finished", async () => {
    const queue = createSaveQueue();
    const first = deferred<string>();
    const second = vi.fn(async () => "second");
    const a = queue.save("file", "one", () => first.promise);
    const b = queue.save("file", "two", second);
    await settle();
    expect(second).not.toHaveBeenCalled();
    first.resolve("first");
    expect(await a).toBe("first");
    expect(await b).toBe("second");
  });

  it("joins the unfinished save that holds the same text", async () => {
    const queue = createSaveQueue();
    const gate = deferred<string>();
    const again = vi.fn(async () => "again");
    const a = queue.save("file", "one", () => gate.promise);
    expect(queue.isSaving("file", "one")).toBe(true);
    const b = queue.save("file", "one", again);
    gate.resolve("saved");
    expect(await Promise.all([a, b])).toEqual(["saved", "saved"]);
    expect(again).not.toHaveBeenCalled();
  });

  it("writes text again once its earlier save is finished or superseded", async () => {
    const queue = createSaveQueue();
    const write = vi.fn(async () => true);
    await queue.save("file", "one", write);
    await settle();
    expect(queue.isSaving("file", "one")).toBe(false);
    await Promise.all([
      queue.save("file", "one", write),
      queue.save("file", "two", write),
      queue.save("file", "one", write),
    ]);
    expect(write).toHaveBeenCalledTimes(4);
  });

  it("goes on after a failed save and reports the failure to its caller", async () => {
    const queue = createSaveQueue();
    const a = queue.save("file", "one", async () => {
      throw new Error("offline");
    });
    const b = queue.save("file", "two", async () => "saved");
    await expect(a).rejects.toThrow("offline");
    expect(await b).toBe("saved");
  });

  it("does not hold up other files", async () => {
    const queue = createSaveQueue();
    const gate = deferred<string>();
    const slow = queue.save("a", "one", () => gate.promise);
    expect(await queue.save("b", "one", async () => "saved")).toBe("saved");
    gate.resolve("saved");
    await slow;
  });
});
