import { AlertTriangle, Bug } from "lucide-react";
import type { DltRecord } from "../types";

interface DltViewProps {
  records: DltRecord[];
  onInjectMalformed: () => void;
  busy: boolean;
}

export function DltView({ records, onInjectMalformed, busy }: DltViewProps) {
  return (
    <div className="mx-auto max-w-4xl space-y-5 p-6">
      <div className="flex items-start justify-between gap-4">
        <div>
          <h2 className="text-base font-semibold text-slate-900">Dead-Letter Topic (cdc.orders.dlt)</h2>
          <p className="mt-1 text-xs text-slate-600">
            Malformed or schema-violating Debezium envelopes are quarantined here without halting partition consumption.
          </p>
        </div>
        <button
          type="button"
          onClick={onInjectMalformed}
          disabled={busy}
          className="inline-flex shrink-0 items-center gap-1.5 rounded-md border border-rose-200 bg-rose-50 px-3 py-1.5 text-xs font-medium text-rose-700 transition-colors hover:bg-rose-100 disabled:opacity-50"
        >
          <Bug className="h-3.5 w-3.5" />
          Inject Malformed Envelope
        </button>
      </div>

      {records.length === 0 ? (
        <div className="rounded-lg border border-dashed border-slate-300 bg-slate-50/70 p-10 text-center">
          <AlertTriangle className="mx-auto h-6 w-6 text-slate-400" />
          <p className="mt-2 text-sm font-medium text-slate-700">Dead-Letter Topic is clean</p>
          <p className="mt-1 text-xs text-slate-500">
            Zero malformed envelopes quarantined. Use <strong>Inject Malformed Envelope</strong> to verify fault isolation live.
          </p>
        </div>
      ) : (
        <div className="overflow-hidden rounded-lg border border-slate-200 bg-white">
          <table className="w-full text-left text-xs">
            <thead className="border-b border-slate-200 bg-slate-50 text-slate-500">
              <tr>
                <th className="px-4 py-2.5 font-medium">Key</th>
                <th className="px-4 py-2.5 font-medium">Partition / Offset</th>
                <th className="px-4 py-2.5 font-medium">Validation Error</th>
                <th className="px-4 py-2.5 text-right font-medium">Payload Size</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-100">
              {records.map((rec, i) => (
                <tr key={`${rec.key}-${rec.offset}-${i}`} className="hover:bg-slate-50/70">
                  <td className="px-4 py-2.5 font-mono font-medium text-rose-700">{rec.key}</td>
                  <td className="px-4 py-2.5 font-mono tabular-nums text-slate-600">
                    P{rec.partition} · #{rec.offset}
                  </td>
                  <td className="max-w-md truncate px-4 py-2.5 font-mono text-[11px] text-slate-700" title={rec.error}>
                    {rec.error}
                  </td>
                  <td className="px-4 py-2.5 text-right font-mono tabular-nums text-slate-600">
                    {rec.raw_bytes} B
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </div>
  );
}
