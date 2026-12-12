import { useEffect, useState, type FormEvent } from "react";
import { useMutation, useQuery } from "@tanstack/react-query";
import { Gauge, Trash2 } from "lucide-react";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog";
import {
  deleteRule,
  saveRule,
  previewRule,
  type RuleDefinition,
  type RuleRevision,
} from "./api";

const initial: RuleDefinition = {
  name: "",
  signal: "query.latency_p95_ms",
  direction: "above",
  threshold: 5000,
  duration_minutes: 10,
  severity: "warning",
};
const signals: Record<RuleDefinition["signal"], string> = {
  "query.latency_p95_ms": "Query latency (p95, ms)",
  "query.error_ratio": "Query error ratio",
};
export function RuleDialog({
  rule,
  close,
  saved,
}: {
  rule?: RuleRevision;
  close: () => void;
  saved: () => void;
}) {
  const [id] = useState(() => rule?.rule_id ?? crypto.randomUUID());
  const [definition, setDefinition] = useState(rule?.definition ?? initial);
  const [deleting, setDeleting] = useState(false);
  const [previewInput, setPreviewInput] = useState(definition);
  useEffect(() => {
    const timer = setTimeout(() => setPreviewInput(definition), 250);
    return () => clearTimeout(timer);
  }, [definition]);
  const preview = useQuery({
    queryKey: ["operational-rule-preview", id, previewInput],
    queryFn: () => previewRule(previewInput),
    enabled:
      !deleting &&
      Boolean(previewInput.name.trim()) &&
      Number.isFinite(previewInput.threshold),
    retry: false,
  });
  const update = useMutation({
    mutationFn: () =>
      deleting && rule
        ? deleteRule(rule)
        : saveRule(id, rule?.revision ?? 0, definition),
    onSuccess: () => {
      saved();
      close();
    },
  });
  function submit(event: FormEvent) {
    event.preventDefault();
    if (!update.isPending) update.mutate();
  }
  return (
    <Dialog
      open
      onOpenChange={(open) => {
        if (!open && !update.isPending) close();
      }}
    >
      <DialogContent placement="anchored" className="sm:top-[100px] sm:max-w-[520px]">
        <DialogHeader className="grid grid-cols-[32px_1fr] items-center gap-x-2 gap-y-0 text-left">
          <span className="bg-status-warning-bg text-status-warning row-span-2 grid size-8 place-items-center rounded-lg"><Gauge size={16} /></span>
          <DialogTitle>
            {deleting
              ? "Delete alert rule"
              : rule
                ? "Edit alert rule"
                : "Create alert rule"}
          </DialogTitle>
          <DialogDescription>
            {rule?.definition?.name ??
              "Monitor a resource, query or job health signal."}
          </DialogDescription>
        </DialogHeader>
        <form onSubmit={submit} className="grid gap-4">
          {deleting ? (
            <p>
              Delete this rule? An administrator can restore its previous
              definition.
            </p>
          ) : (
            <>
              <label className="grid gap-1">
                Name
                <Input
                  required
                  maxLength={128}
                  value={definition.name}
                  onChange={(e) =>
                    setDefinition({ ...definition, name: e.target.value })
                  }
                />
              </label>
              <div className="grid gap-1">
                <label htmlFor="alert-rule-signal">Signal</label>
                <Select
                  value={definition.signal}
                  onValueChange={(value) =>
                    setDefinition({
                      ...definition,
                      signal: value as RuleDefinition["signal"],
                    })
                  }
                >
                  <SelectTrigger id="alert-rule-signal" className="w-full">
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    {Object.entries(signals).map(([value, label]) => (
                      <SelectItem key={value} value={value}>
                        {value} · {label}
                      </SelectItem>
                    ))}
                  </SelectContent>
                </Select>
              </div>
              <fieldset>
                <legend>Warn when</legend>
                <div className="flex items-center gap-2">
                  <Select
                    value={definition.direction}
                    onValueChange={(value) =>
                      setDefinition({
                        ...definition,
                        direction: value as RuleDefinition["direction"],
                      })
                    }
                  >
                    <SelectTrigger
                      aria-label="Threshold direction"
                      className="w-full"
                    >
                      <SelectValue />
                    </SelectTrigger>
                    <SelectContent>
                      <SelectItem value="above">Above</SelectItem>
                      <SelectItem value="below">Below</SelectItem>
                    </SelectContent>
                  </Select>
                  <Input
                    aria-label="Threshold"
                    type="number"
                    required
                    min="0"
                    max={definition.signal === "query.error_ratio" ? 1 : 1e9}
                    step="any"
                    value={
                      Number.isNaN(definition.threshold)
                        ? ""
                        : definition.threshold
                    }
                    onChange={(e) =>
                      setDefinition({
                        ...definition,
                        threshold: e.target.valueAsNumber,
                      })
                    }
                  />
                  <span className="shrink-0 text-sm">for at least</span>
                  <Select
                    value={String(definition.duration_minutes ?? 0)}
                    onValueChange={(value) =>
                      setDefinition({
                        ...definition,
                        duration_minutes: Number(value),
                      })
                    }
                  >
                    <SelectTrigger
                      aria-label="Minimum duration"
                      className="w-full"
                    >
                      <SelectValue />
                    </SelectTrigger>
                    <SelectContent>
                      {[0, 5, 10, 15, 30, 60].map((n) => (
                        <SelectItem key={n} value={String(n)}>
                          {n ? `${n} minutes` : "Immediately"}
                        </SelectItem>
                      ))}
                    </SelectContent>
                  </Select>
                </div>
              </fieldset>
              <div className="grid grid-cols-[auto_1fr] items-start gap-3">
                <fieldset>
                  <legend>Severity</legend>
                  <div className="flex gap-1">
                    {(["warning", "critical"] as const).map((value) => (
                      <Button
                        key={value}
                        type="button"
                        size="sm"
                        aria-pressed={definition.severity === value}
                        variant={
                          definition.severity === value ? "secondary" : "ghost"
                        }
                        onClick={() =>
                          setDefinition({ ...definition, severity: value })
                        }
                      >
                        {value === "warning" ? "Warning" : "Critical"}
                      </Button>
                    ))}
                  </div>
                </fieldset>
                <div>
                  <div className="grid gap-1">
                    <label htmlFor="alert-rule-channel">Notify</label>
                    <Select disabled defaultValue="email">
                      <SelectTrigger
                        id="alert-rule-channel"
                        aria-describedby="alert-channel-note"
                        className="w-full"
                      >
                        <SelectValue />
                      </SelectTrigger>
                      <SelectContent>
                        <SelectItem value="email">
                          OPS_ADMIN role · email
                        </SelectItem>
                      </SelectContent>
                    </Select>
                  </div>
                  <p
                    id="alert-channel-note"
                    className="type-caption text-muted-foreground"
                  >
                    Email unavailable. Alerts appear in the OPS_ADMIN in-app
                    feed.
                  </p>
                </div>
              </div>
              <div className="bg-muted rounded-lg border p-3">
                <div className="flex justify-between gap-2 text-sm">
                  <strong>Preview on the last 7 days</strong>
                  {preview.data?.value != null && (
                    <span>
                      Now {preview.data.value}
                      {definition.signal === "query.latency_p95_ms" ? " ms" : ""}
                    </span>
                  )}
                </div>
                <p className="type-caption text-muted-foreground">
                  {preview.isError
                    ? "Preview unavailable."
                    : preview.data?.samples
                      ? `This rule would have warned ${preview.data.warnings} times. The longest observed stretch was ${preview.data.longest_minutes} minutes.`
                      : preview.isFetching
                        ? "Loading observations…"
                        : "No observations available."}
                </p>
              </div>
            </>
          )}
          {update.error && (
            <p role="alert" className="text-destructive">
              {update.error.message}
            </p>
          )}
          <DialogFooter>
            {rule && !deleting && (
              <Button
                className="mr-auto"
                type="button"
                variant="ghost"
                onClick={() => setDeleting(true)}
              >
                <Trash2 />
                Delete rule
              </Button>
            )}
            <Button
              type="button"
              variant="ghost"
              onClick={close}
              disabled={update.isPending}
            >
              Cancel
            </Button>
            <Button
              variant={deleting ? "destructive" : "default"}
              disabled={update.isPending}
            >
              {deleting ? "Delete rule" : "Save rule"}
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  );
}
