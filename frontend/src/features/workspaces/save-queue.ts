interface PendingSave {
  content: string;
  done: Promise<unknown>;
}

/**
 * Saves each file one at a time. The server refuses the slower of two
 * overlapping saves of a file with a 409, even when both hold the same text.
 */
export function createSaveQueue() {
  const last = new Map<string, PendingSave>();

  return {
    /** Whether the newest unfinished save of this file already holds `content`. */
    isSaving(id: string, content: string): boolean {
      return last.get(id)?.content === content;
    },

    /** Runs `write` after the file's earlier saves, or joins the newest one when it holds the same text. */
    save<T>(id: string, content: string, write: () => Promise<T>): Promise<T> {
      const previous = last.get(id);
      if (previous?.content === content) return previous.done as Promise<T>;
      const done = previous ? previous.done.then(write, write) : write();
      const entry: PendingSave = { content, done };
      last.set(id, entry);
      const forget = () => {
        if (last.get(id) === entry) last.delete(id);
      };
      done.then(forget, forget);
      return done;
    },
  };
}
