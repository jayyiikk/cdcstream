import { CheckCircle2, RefreshCw, ShieldAlert } from "lucide-react";
import type { ConsistencyReport } from "../types";

interface ConsistencyViewProps {
  report: ConsistencyReport | null;
  verifying: boolean;
  onVerify: () => void;
}

export function ConsistencyView({ report, verifying, onVerify }: ConsistencyViewProps) {
  return (
    <div className="mx-auto max-w-3xl space-y-6 p-6">
      <div className="flex items-start justify-between gap-4">
        <div>
          <h2 className="text-base font-semibold text-slate-900">SHA-256 Source-to-Replica Consistency Audit</h2>
          <p className="mt-1 text-xs text-slate-600">
            Computes deterministic SHA-256 row checksums across <code className="rounded bg-slate-100 px-1 py-0.5">source_orders</code> and{" "}
            <code className="rounded bg-slate-100 px-1 py-0.5">replica_orders</code> to prove zero silent drift or missed deletes.
          </p>
        </div>
        <button
          type="button"
          onClick={onVerify}
          disabled={verifying}
          className="inline-flex shrink-0 items-center gap-1.5 rounded-md bg-blue-600 px-3 py-1.5 text-xs font-medium text-white transition-colors hover:bg-blue-700 disabled:opacity-50"
        >
          <RefreshCw className={`h-3.5 w-3.5 ${verifying ? "animate-spin" : ""}`} />
          {verifying ? "Verifying..." : "Run SHA-256 Audit"}
        </button>
      </div>

      {report ? (
        <div className="space-y-4">
          <div
            className={`flex items-center gap-3 rounded-lg border px-4 py-3 text-sm ${
              report.consistent
                ? "border-emerald-200 bg-emerald-50 text-emerald-900"
                : "border-rose-200 bg-rose-50 text-rose-900"
            }`}
          >
            {report.consistent ? (
              <CheckCircle2 className="h-5 w-5 shrink-0 text-emerald-600" />
            ) : (
              <ShieldAlert className="h-5 w-5 shrink-0 text-rose-600" />
            )}
            <div>
              <div className="font-semibold">
                {report.consistent
                  ? "100% Row-Level SHA-256 Match Verified"
                  : "Consistency Drift Detected Between Source and Replica"}
              </div>
              <div className="text-xs opacity-80">
                Compared {report.source_rows.toLocaleString()} source rows against {report.replica_rows.toLocaleString()} materialized replica rows.
              </div>
            </div>
          </div>

          <div className="overflow-hidden rounded-lg border border-slate-200 bg-white">
            <table className="w-full text-left text-xs">
              <tbody className="divide-y divide-slate-100">
                <tr>
                  <td className="px-4 py-3 text-slate-600">Source Table Rows</td>
                  <td className="px-4 py-3 text-right font-mono font-semibold tabular-nums text-slate-900">
                    {report.source_rows.toLocaleString()}
                  </td>
                </tr>
                <tr>
                  <td className="px-4 py-3 text-slate-600">Materialized Replica Rows</td>
                  <td className="px-4 py-3 text-right font-mono font-semibold tabular-nums text-slate-900">
                    {report.replica_rows.toLocaleString()}
                  </td>
                </tr>
                <tr>
                  <td className="px-4 py-3 text-slate-600">Missing in Replica</td>
                  <td className="px-4 py-3 text-right font-mono font-semibold tabular-nums text-slate-900">
                    {report.missing_in_replica}
                  </td>
                </tr>
                <tr>
                  <td className="px-4 py-3 text-slate-600">Extra / Ghost Rows in Replica</td>
                  <td className="px-4 py-3 text-right font-mono font-semibold tabular-nums text-slate-900">
                    {report.extra_in_replica}
                  </td>
                </tr>
                <tr>
                  <td className="px-4 py-3 text-slate-600">SHA-256 Hash Mismatches</td>
                  <td className="px-4 py-3 text-right font-mono font-semibold tabular-nums text-slate-900">
                    {report.hash_mismatches}
                  </td>
                </tr>
              </tbody>
            </table>
          </div>
        </div>
      ) : (
        <div className="rounded-lg border border-dashed border-slate-300 bg-slate-50/70 p-8 text-center">
          <p className="text-sm font-medium text-slate-700">No consistency audit run yet</p>
          <p className="mt-1 text-xs text-slate-500">
            Click <strong>Run SHA-256 Audit</strong> to compare every row hash between source and replica.
          </p>
        </div>
      )}
    </div>
  );
}
