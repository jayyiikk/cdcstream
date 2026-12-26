import { useState } from "react";
import { Check, Copy, X } from "lucide-react";
import type { CdcEvent } from "../types";

interface EventInspectorProps {
  event: CdcEvent | null;
  onClose: () => void;
}

function formatUsd(cents: number): string {
  return `$${(cents / 100).toFixed(2)}`;
}

export function EventInspector({ event, onClose }: EventInspectorProps) {
  const [tab, setTab] = useState<"diff" | "json">("diff");
  const [copied, setCopied] = useState(false);

  if (!event) {
    return (
      <aside className="flex h-full flex-col items-center justify-center border-l border-slate-200 bg-slate-50/70 px-6 text-center">
        <p className="text-sm font-medium text-slate-700">No event selected</p>
        <p className="mt-1 max-w-[240px] text-xs leading-relaxed text-slate-500">
          Select any CDC row from the stream to inspect its before/after diff, LSN watermark, and raw Debezium JSON envelope.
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
      // Fallback for non-HTTPS contexts where clipboard API is restricted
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

  return (
    <aside className="flex h-full flex-col border-l border-slate-200 bg-white">
      <div className="flex h-11 shrink-0 items-center justify-between border-b border-slate-200 px-4">
        <div className="flex items-center gap-2">
          <span className="font-mono text-xs font-semibold text-slate-900">
            LSN #{event.source.lsn}
          </span>
          <span className="text-xs text-slate-400">·</span>
          <span className="font-mono text-xs text-slate-600">
            tx {event.source.txId}
          </span>
        </div>
        <div className="flex items-center gap-1">
          <button
            type="button"
            onClick={handleCopy}
            className="inline-flex h-7 items-center gap-1 rounded-md border border-slate-200 px-2 text-xs font-medium text-slate-700 transition-colors hover:bg-slate-50"
            title="Copy Debezium JSON"
          >
            {copied ? <Check className="h-3.5 w-3.5 text-emerald-600" /> : <Copy className="h-3.5 w-3.5" />}
            {copied ? "Copied" : "Copy"}
          </button>
          <button
            type="button"
            onClick={onClose}
            aria-label="Close inspector"
            className="inline-flex h-7 w-7 items-center justify-center rounded-md text-slate-500 transition-colors hover:bg-slate-100 hover:text-slate-900"
          >
            <X className="h-4 w-4" />
          </button>
        </div>
      </div>

      <div className="flex shrink-0 border-b border-slate-200 bg-slate-50 px-4">
        <button
          type="button"
          onClick={() => setTab("diff")}
          className={`border-b-2 px-3 py-2 text-xs font-medium transition-colors ${
            tab === "diff"
              ? "border-blue-600 text-blue-700"
              : "border-transparent text-slate-600 hover:text-slate-900"
          }`}
        >
          Row Diff &amp; Metadata
        </button>
        <button
          type="button"
          onClick={() => setTab("json")}
          className={`border-b-2 px-3 py-2 text-xs font-medium transition-colors ${
            tab === "json"
              ? "border-blue-600 text-blue-700"
              : "border-transparent text-slate-600 hover:text-slate-900"
          }`}
        >
          Debezium JSON
        </button>
      </div>

      <div className="flex-1 overflow-y-auto p-4">
        {tab === "diff" ? (
          <div className="space-y-5">
            <div>
              <h3 className="mb-2 text-xs font-semibold text-slate-500">Envelope Metadata</h3>
              <dl className="divide-y divide-slate-100 rounded-md border border-slate-200 text-xs">
                <div className="flex justify-between px-3 py-2">
                  <dt className="text-slate-500">Operation</dt>
                  <dd className="font-mono font-medium text-slate-900">
                    {event.op === "c" ? "INSERT (c)" : event.op === "u" ? "UPDATE (u)" : "DELETE (d)"}
                  </dd>
                </div>
                <div className="flex justify-between px-3 py-2">
                  <dt className="text-slate-500">Table</dt>
                  <dd className="font-mono text-slate-900">
                    {event.source.schema}.{event.source.table}
                  </dd>
                </div>
                <div className="flex justify-between px-3 py-2">
                  <dt className="text-slate-500">Kafka Partition</dt>
                  <dd className="font-mono tabular-nums text-slate-900">P{event.partition ?? 0}</dd>
                </div>
                <div className="flex justify-between px-3 py-2">
                  <dt className="text-slate-500">Idempotency Key</dt>
                  <dd className="font-mono text-slate-900">
                    {event.idempotency_key ?? `${event.source.table}:${event.source.lsn}:${event.source.txId}`}
                  </dd>
                </div>
                <div className="flex justify-between px-3 py-2">
                  <dt className="text-slate-500">End-to-End Lag</dt>
                  <dd className="font-mono tabular-nums text-slate-900">{event.lag_ms ?? 0} ms</dd>
                </div>
              </dl>
            </div>

            <div>
              <h3 className="mb-2 text-xs font-semibold text-slate-500">Field-Level Diff</h3>
              <div className="overflow-hidden rounded-md border border-slate-200">
                <table className="w-full text-left text-xs">
                  <thead className="bg-slate-50 text-slate-500">
                    <tr>
                      <th className="px-3 py-2 font-medium">Column</th>
                      <th className="px-3 py-2 font-medium">Before</th>
                      <th className="px-3 py-2 font-medium">After</th>
                    </tr>
                  </thead>
                  <tbody className="divide-y divide-slate-100 font-mono">
                    {fields.map((f) => {
                      const bVal = event.before ? event.before[f] : null;
                      const aVal = event.after ? event.after[f] : null;
                      const changed = bVal !== aVal;
                      const fmt = (v: string | number | null) =>
                        v === null ? "—" : f === "amount_cents" ? formatUsd(Number(v)) : String(v);
                      return (
                        <tr key={f} className={changed ? "bg-amber-50/50" : ""}>
                          <td className="px-3 py-2 font-sans font-medium text-slate-700">{f}</td>
                          <td className="px-3 py-2 text-rose-700">{fmt(bVal)}</td>
                          <td className="px-3 py-2 text-emerald-700">{fmt(aVal)}</td>
                        </tr>
                      );
                    })}
                  </tbody>
                </table>
              </div>
            </div>
          </div>
        ) : (
          <pre className="overflow-x-auto rounded-md border border-slate-200 bg-slate-50 p-3 font-mono text-[11px] leading-relaxed text-slate-800">
            {rawJson}
          </pre>
        )}
      </div>
    </aside>
  );
}
