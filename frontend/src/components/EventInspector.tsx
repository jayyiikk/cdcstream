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
    <pre className="overflow-x-auto rounded-lg border border-slate-800 bg-slate-950 p-3.5 font-mono text-[11px] leading-relaxed text-slate-200 shadow-inner">
      {lines.map((line, idx) => {
        const match = line.match(/^(\s*)"([^"]+)":\s*(.*)$/);
        if (!match) {
          return (
            <div key={idx} className="text-slate-400">
              {line}
            </div>
          );
        }
        const [, indent, key, rest] = match;
        const valColor = rest.startsWith('"')
          ? "text-emerald-400"
          : rest.startsWith("null")
            ? "text-slate-500"
            : /^-?\d/.test(rest)
              ? "text-amber-300"
              : "text-slate-300";
        return (
          <div key={idx}>
            <span>{indent}</span>
            <span className="text-indigo-300">&quot;{key}&quot;</span>
            <span className="text-slate-500">: </span>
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
      <aside className="surface-card flex h-full flex-col items-center justify-center rounded-xl px-6 text-center">
        <p className="text-sm font-semibold text-slate-800">Event Inspector</p>
        <p className="mt-1.5 max-w-[230px] text-xs leading-relaxed text-slate-500">
          Select any CDC row to inspect its before/after field diff, LSN watermark, and syntax-highlighted Debezium JSON.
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

  const opBadge =
    event.op === "c"
      ? "bg-emerald-500/15 text-emerald-700 ring-emerald-500/30"
      : event.op === "u"
        ? "bg-amber-500/15 text-amber-700 ring-amber-500/30"
        : "bg-rose-500/15 text-rose-700 ring-rose-500/30";

  return (
    <aside className="surface-card flex h-full flex-col overflow-hidden rounded-xl">
      <div className="flex h-12 shrink-0 items-center justify-between border-b border-slate-100 bg-slate-50/70 px-4">
        <div className="flex items-center gap-2">
          <span className={`rounded-md px-1.5 py-0.5 font-mono text-[10px] font-bold ring-1 ring-inset ${opBadge}`}>
            {event.op === "c" ? "INSERT" : event.op === "u" ? "UPDATE" : "DELETE"}
          </span>
          <span className="font-mono text-xs font-semibold text-slate-900">LSN #{event.source.lsn}</span>
          <span className="font-mono text-[11px] text-slate-400">tx {event.source.txId}</span>
        </div>
        <div className="flex items-center gap-1">
          <button
            type="button"
            onClick={handleCopy}
            className="inline-flex h-7 items-center gap-1 rounded-md border border-slate-200 bg-white px-2 text-xs font-medium text-slate-700 shadow-2xs transition-colors hover:bg-slate-50"
            title="Copy Debezium JSON"
          >
            {copied ? <Check className="h-3.5 w-3.5 text-emerald-600" /> : <Copy className="h-3.5 w-3.5" />}
            {copied ? "Copied" : "Copy"}
          </button>
          <button
            type="button"
            onClick={onClose}
            aria-label="Close inspector"
            className="inline-flex h-7 w-7 items-center justify-center rounded-md text-slate-400 transition-colors hover:bg-slate-200/70 hover:text-slate-900"
          >
            <X className="h-4 w-4" />
          </button>
        </div>
      </div>

      <div className="flex shrink-0 gap-1 border-b border-slate-100 bg-white px-3 pt-2">
        <button
          type="button"
          onClick={() => setTab("diff")}
          className={`rounded-t-md border-b-2 px-3 py-1.5 text-xs font-semibold transition-colors ${
            tab === "diff"
              ? "border-indigo-600 text-indigo-700"
              : "border-transparent text-slate-500 hover:text-slate-800"
          }`}
        >
          Row Diff &amp; Metadata
        </button>
        <button
          type="button"
          onClick={() => setTab("json")}
          className={`rounded-t-md border-b-2 px-3 py-1.5 text-xs font-semibold transition-colors ${
            tab === "json"
              ? "border-indigo-600 text-indigo-700"
              : "border-transparent text-slate-500 hover:text-slate-800"
          }`}
        >
          Debezium JSON
        </button>
      </div>

      <div className="flex-1 overflow-y-auto p-4">
        {tab === "diff" ? (
          <div className="space-y-4">
            <div className="grid grid-cols-2 gap-2">
              <div className="rounded-lg border border-slate-200/80 bg-slate-50/80 p-2.5">
                <div className="text-[10px] font-medium text-slate-500">Kafka Partition</div>
                <div className="mt-0.5 font-mono text-xs font-semibold text-slate-900">
                  Partition {event.partition ?? 0}
                </div>
              </div>
              <div className="rounded-lg border border-slate-200/80 bg-slate-50/80 p-2.5">
                <div className="text-[10px] font-medium text-slate-500">End-to-End Lag</div>
                <div className="mt-0.5 font-mono text-xs font-semibold tabular-nums text-indigo-700">
                  {event.lag_ms ?? 0} ms
                </div>
              </div>
              <div className="col-span-2 rounded-lg border border-slate-200/80 bg-slate-50/80 p-2.5">
                <div className="text-[10px] font-medium text-slate-500">Idempotency Watermark Key</div>
                <div className="mt-0.5 truncate font-mono text-xs font-medium text-slate-800">
                  {event.idempotency_key ?? `${event.source.table}:${event.source.lsn}:${event.source.txId}`}
                </div>
              </div>
            </div>

            <div>
              <h3 className="mb-2 text-xs font-semibold text-slate-700">Before / After Field Diff</h3>
              <div className="space-y-2">
                {fields.map((f) => {
                  const bVal = event.before ? event.before[f] : null;
                  const aVal = event.after ? event.after[f] : null;
                  const changed = bVal !== aVal;
                  const fmt = (v: string | number | null) =>
                    v === null ? "null" : f === "amount_cents" ? formatUsd(Number(v)) : String(v);
                  return (
                    <div
                      key={f}
                      className={`rounded-lg border px-3 py-2 text-xs ${
                        changed ? "border-indigo-200/80 bg-indigo-50/30" : "border-slate-200/70 bg-white"
                      }`}
                    >
                      <div className="mb-1 flex items-center justify-between">
                        <span className="font-mono text-[11px] font-semibold text-slate-600">{f}</span>
                        {changed && (
                          <span className="rounded bg-indigo-100 px-1.5 py-0.5 text-[9px] font-bold text-indigo-700">
                            CHANGED
                          </span>
                        )}
                      </div>
                      <div className="flex items-center gap-2 font-mono text-[11px]">
                        <span className="truncate rounded bg-rose-50 px-1.5 py-0.5 text-rose-700 ring-1 ring-inset ring-rose-200/70">
                          {fmt(bVal)}
                        </span>
                        <ArrowRight className="h-3 w-3 shrink-0 text-slate-400" />
                        <span className="truncate rounded bg-emerald-50 px-1.5 py-0.5 font-medium text-emerald-700 ring-1 ring-inset ring-emerald-200/70">
                          {fmt(aVal)}
                        </span>
                      </div>
                    </div>
                  );
                })}
              </div>
            </div>
          </div>
        ) : (
          <HighlightedJson value={event} />
        )}
      </div>
    </aside>
  );
}
