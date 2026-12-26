import { useState } from "react";
import { ArrowRight, Check, Copy, X } from "lucide-react";
import type { CdcEvent } from "../types";

interface EventInspectorProps {
  event: CdcEvent | null;
  onClose: () => void;
}

function formatUsd(cents: number): string {
  return `$${(cents / 100).toFixed(2)}`;
}

function HighlightedJson({ value }: { value: unknown }) {
  const lines = JSON.stringify(value, null, 2).split("\n");
  return (
    <pre className="overflow-x-auto rounded-2xl border border-neutral-800 bg-[#0d0f12] p-4 font-mono text-[11px] leading-relaxed text-neutral-300">
      {lines.map((line, idx) => {
        const match = line.match(/^(\s*)"([^"]+)":\s*(.*)$/);
        if (!match) {
          return (
            <div key={idx} className="text-neutral-500">
              {line}
            </div>
          );
        }
        const [, indent, key, rest] = match;
        const valColor = rest.startsWith('"')
          ? "text-emerald-300"
          : rest.startsWith("null")
            ? "text-neutral-500"
            : /^-?\d/.test(rest)
              ? "text-amber-300"
              : "text-neutral-200";
        return (
          <div key={idx}>
            <span>{indent}</span>
            <span className="text-neutral-400">&quot;{key}&quot;</span>
            <span className="text-neutral-600">: </span>
            <span className={valColor}>{rest}</span>
          </div>
        );
      })}
    </pre>
  );
}

export function EventInspector({ event, onClose }: EventInspectorProps) {
  const [tab, setTab] = useState<"diff" | "json">("diff");
  const [copied, setCopied] = useState(false);

  if (!event) {
    return (
      <aside className="flex h-full flex-col items-center justify-center rounded-3xl border border-neutral-200/90 bg-white px-7 text-center">
        <p className="font-display text-base font-bold text-[#14161a]">Event Inspector</p>
        <p className="mt-1.5 max-w-[230px] text-xs leading-relaxed text-neutral-500">
          Select any CDC row to inspect its before/after diff, LSN watermark, and raw Debezium JSON payload.
        </p>
      </aside>
    );
  }

  const fields = ["order_id", "customer", "status", "amount_cents"] as const;
  const rawJson = JSON.stringify(event, null, 2);

  const handleCopy = async () => {
    try {
      await navigator.clipboard.writeText(rawJson);
      setCopied(true);
      setTimeout(() => setCopied(false), 1600);
    } catch {
      const ta = document.createElement("textarea");
      ta.value = rawJson;
      document.body.appendChild(ta);
      ta.select();
      document.execCommand("copy");
      document.body.removeChild(ta);
      setCopied(true);
      setTimeout(() => setCopied(false), 1600);
    }
  };

  const opPill =
    event.op === "c"
      ? "bg-emerald-500/15 text-emerald-300"
      : event.op === "u"
        ? "bg-neutral-700 text-neutral-100"
        : "bg-rose-500/20 text-rose-300";

  return (
    <aside className="flex h-full flex-col overflow-hidden rounded-3xl bg-[#14161a] text-neutral-100">
      <div className="flex items-center justify-between border-b border-neutral-800 px-5 py-4">
        <div className="flex items-center gap-2.5">
          <span className={`rounded-full px-2.5 py-0.5 font-mono text-[10px] font-semibold ${opPill}`}>
            {event.op === "c" ? "INSERT" : event.op === "u" ? "UPDATE" : "DELETE"}
          </span>
          <span className="font-mono text-xs font-semibold text-white">LSN #{event.source.lsn}</span>
          <span className="font-mono text-[11px] text-neutral-500">tx {event.source.txId}</span>
        </div>
        <div className="flex items-center gap-1.5">
          <button
            type="button"
            onClick={handleCopy}
            className="inline-flex h-7 items-center gap-1 rounded-full border border-neutral-700 px-2.5 text-[11px] font-medium text-neutral-300 transition-colors hover:border-neutral-500 hover:text-white"
          >
            {copied ? <Check className="h-3 w-3 text-emerald-400" /> : <Copy className="h-3 w-3" />}
            {copied ? "Copied" : "Copy"}
          </button>
          <button
            type="button"
            onClick={onClose}
            aria-label="Close inspector"
            className="inline-flex h-7 w-7 items-center justify-center rounded-full text-neutral-400 transition-colors hover:bg-neutral-800 hover:text-white"
          >
            <X className="h-4 w-4" />
          </button>
        </div>
      </div>

      <div className="flex gap-2 border-b border-neutral-800 px-5 py-2.5">
        <button
          type="button"
          onClick={() => setTab("diff")}
          className={`rounded-full px-3.5 py-1 text-xs font-semibold transition-colors ${
            tab === "diff" ? "bg-white text-[#14161a]" : "text-neutral-400 hover:text-white"
          }`}
        >
          Row Diff
        </button>
        <button
          type="button"
          onClick={() => setTab("json")}
          className={`rounded-full px-3.5 py-1 text-xs font-semibold transition-colors ${
            tab === "json" ? "bg-white text-[#14161a]" : "text-neutral-400 hover:text-white"
          }`}
        >
          Debezium JSON
        </button>
      </div>

      <div className="flex-1 overflow-y-auto p-5">
        {tab === "diff" ? (
          <div className="space-y-4">
            <div className="grid grid-cols-2 gap-2.5">
              <div className="rounded-2xl border border-neutral-800 bg-neutral-900/70 p-3">
                <div className="font-mono text-[10px] uppercase tracking-wider text-neutral-500">Partition</div>
                <div className="mt-1 font-mono text-sm font-semibold text-white">P{event.partition ?? 0}</div>
              </div>
              <div className="rounded-2xl border border-neutral-800 bg-neutral-900/70 p-3">
                <div className="font-mono text-[10px] uppercase tracking-wider text-neutral-500">E2E Lag</div>
                <div className="mt-1 font-mono text-sm font-semibold tabular-nums text-neutral-100">
                  {event.lag_ms ?? 0} ms
                </div>
              </div>
            </div>

            <div className="space-y-2.5">
              {fields.map((f) => {
                const bVal = event.before ? event.before[f] : null;
                const aVal = event.after ? event.after[f] : null;
                const changed = bVal !== aVal;
                const fmt = (v: string | number | null) =>
                  v === null ? "null" : f === "amount_cents" ? formatUsd(Number(v)) : String(v);
                return (
                  <div
                    key={f}
                    className={`rounded-2xl border px-3.5 py-2.5 ${
                      changed ? "border-neutral-700 bg-neutral-900" : "border-neutral-800/70 bg-neutral-950/60"
                    }`}
                  >
                    <div className="mb-1.5 flex items-center justify-between">
                      <span className="font-mono text-[11px] font-medium text-neutral-400">{f}</span>
                      {changed && (
                        <span className="rounded-full bg-neutral-800 px-2 py-0.5 font-mono text-[9px] font-semibold text-neutral-200">
                          MODIFIED
                        </span>
                      )}
                    </div>
                    <div className="flex items-center gap-2 font-mono text-[11px]">
                      <span className="truncate rounded-md bg-neutral-800/90 px-2 py-0.5 text-neutral-400">
                        {fmt(bVal)}
                      </span>
                      <ArrowRight className="h-3 w-3 shrink-0 text-neutral-600" />
                      <span className="truncate rounded-md bg-emerald-500/15 px-2 py-0.5 font-medium text-emerald-300">
                        {fmt(aVal)}
                      </span>
                    </div>
                  </div>
                );
              })}
            </div>
          </div>
        ) : (
          <HighlightedJson value={event} />
        )}
      </div>
    </aside>
  );
}
