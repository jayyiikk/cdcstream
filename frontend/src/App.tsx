import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import {
  Activity,
  AlertOctagon,
  CheckCircle2,
  Database,
  Layers,
  Pause,
  Play,
  Plus,
  Repeat,
  Search,
  ShieldCheck,
  Wifi,
  WifiOff,
  Zap,
} from "lucide-react";
import type { CdcEvent, ConsistencyReport, DebeziumOp, DltRecord, OrderRecord, PipelineStatus } from "./types";
import { EventInspector } from "./components/EventInspector";
import { PartitionsView } from "./components/PartitionsView";
import { ConsistencyView } from "./components/ConsistencyView";
import { DltView } from "./components/DltView";

type NavTab = "stream" | "partitions" | "consistency" | "dlt";

const OP_STYLES: Record<DebeziumOp, { label: string; cls: string }> = {
  c: { label: "INSERT", cls: "bg-emerald-50 text-emerald-700 ring-emerald-200" },
  u: { label: "UPDATE", cls: "bg-amber-50 text-amber-700 ring-amber-200" },
  d: { label: "DELETE", cls: "bg-rose-50 text-rose-700 ring-rose-200" },
  r: { label: "SNAPSHOT", cls: "bg-slate-100 text-slate-700 ring-slate-200" },
};

function formatUsd(cents: number | undefined): string {
  if (cents === undefined) return "—";
  return `$${(cents / 100).toFixed(2)}`;
}

export default function App() {
  const [nav, setNav] = useState<NavTab>("stream");
  const [wsState, setWsState] = useState<"connecting" | "connected" | "disconnected">("connecting");
  const [paused, setPaused] = useState(false);
  const [queuedWhilePaused, setQueuedWhilePaused] = useState(0);
  const [events, setEvents] = useState<CdcEvent[]>([]);
  const [selectedEvent, setSelectedEvent] = useState<CdcEvent | null>(null);
  const [status, setStatus] = useState<PipelineStatus | null>(null);
  const [consistency, setConsistency] = useState<ConsistencyReport | null>(null);
  const [dltRecords, setDltRecords] = useState<DltRecord[]>([]);
  const [orders, setOrders] = useState<OrderRecord[]>([]);

  const [opFilter, setOpFilter] = useState<"" | "c" | "u" | "d">("");
  const [search, setSearch] = useState("");
  const [busy, setBusy] = useState(false);
  const [verifying, setVerifying] = useState(false);
  const [toast, setToast] = useState<{ kind: "ok" | "err"; text: string } | null>(null);

  // Inline SQL Mutation Composer state
  const [mutOp, setMutOp] = useState<"c" | "u" | "d">("c");
  const [mutOrderId, setMutOrderId] = useState(() => `ORD-${Math.floor(2000 + Math.random() * 7000)}`);
  const [mutCustomer, setMutCustomer] = useState("Northwind Logistics");
  const [mutStatus, setMutStatus] = useState("paid");
  const [mutAmount, setMutAmount] = useState("149.00");

  const pausedRef = useRef(paused);
  pausedRef.current = paused;
  const refreshTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const toastTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);

  const notify = useCallback((kind: "ok" | "err", text: string) => {
    if (toastTimerRef.current) clearTimeout(toastTimerRef.current);
    setToast({ kind, text });
    toastTimerRef.current = setTimeout(() => setToast(null), 3200);
  }, []);

  const refreshState = useCallback(async (forceEvents = false) => {
    try {
      const [sRes, eRes, dRes, oRes] = await Promise.all([
        fetch("/api/status"),
        fetch("/api/events?limit=150"),
        fetch("/api/dlt"),
        fetch("/api/orders"),
      ]);
      if (sRes.ok) setStatus(await sRes.json());
      if (eRes.ok && (forceEvents || !pausedRef.current)) {
        const data = await eRes.json();
        const nextEvents: CdcEvent[] = data.events ?? [];
        setEvents(nextEvents);
        setSelectedEvent((cur) => cur ?? (nextEvents.length > 0 ? nextEvents[0] : null));
      }
      if (dRes.ok) {
        const dData = await dRes.json();
        setDltRecords(dData.records ?? []);
      }
      if (oRes.ok) {
        const oData = await oRes.json();
        setOrders(oData.orders ?? []);
      }
    } catch {
      // ignore transient network errors during poll
    }
  }, []);

  const scheduleRefresh = useCallback(() => {
    if (refreshTimerRef.current) clearTimeout(refreshTimerRef.current);
    refreshTimerRef.current = setTimeout(() => {
      refreshState(false);
    }, 220);
  }, [refreshState]);

  // Initial load + WebSocket subscription with exponential reconnect
  useEffect(() => {
    refreshState();
    let ws: WebSocket | null = null;
    let timer: ReturnType<typeof setTimeout> | null = null;
    let closed = false;
    let attempt = 0;

    const connect = () => {
      if (closed) return;
      setWsState("connecting");
      const proto = window.location.protocol === "https:" ? "wss" : "ws";
      ws = new WebSocket(`${proto}://${window.location.host}/ws/cdc?table=orders`);
      ws.onopen = () => {
        attempt = 0;
        setWsState("connected");
        scheduleRefresh();
      };
      ws.onmessage = (msg) => {
        try {
          const ev: CdcEvent = JSON.parse(msg.data);
          if (!pausedRef.current) {
            setEvents((prev) => [ev, ...prev].slice(0, 300));
          } else {
            setQueuedWhilePaused((n) => n + 1);
          }
          scheduleRefresh();
        } catch {
          // ignore malformed ws message
        }
      };
      ws.onclose = () => {
        setWsState("disconnected");
        if (!closed) {
          const delay = Math.min(10000, 1000 * Math.pow(2, attempt));
          attempt += 1;
          timer = setTimeout(connect, delay);
        }
      };
    };

    connect();
    return () => {
      closed = true;
      if (timer) clearTimeout(timer);
      if (refreshTimerRef.current) clearTimeout(refreshTimerRef.current);
      if (ws) ws.close();
    };
  }, [refreshState, scheduleRefresh]);

  const filteredEvents = useMemo(() => {
    const q = search.trim().toLowerCase();
    return events.filter((ev) => {
      if (opFilter && ev.op !== opFilter) return false;
      if (!q) return true;
      const row = ev.after ?? ev.before;
      return (
        String(ev.source.lsn).includes(q) ||
        (row?.order_id ?? "").toLowerCase().includes(q) ||
        (row?.customer ?? "").toLowerCase().includes(q) ||
        (row?.status ?? "").toLowerCase().includes(q)
      );
    });
  }, [events, opFilter, search]);

  // Keyboard navigation: Escape closes inspector; ArrowDown/ArrowUp step through events
  useEffect(() => {
    const onKeyDown = (e: KeyboardEvent) => {
      const tag = (e.target as HTMLElement | null)?.tagName;
      if (tag === "INPUT" || tag === "SELECT" || tag === "TEXTAREA") return;
      if (e.key === "Escape" && selectedEvent) {
        setSelectedEvent(null);
        return;
      }
      if (nav !== "stream" || filteredEvents.length === 0) return;
      if (e.key === "ArrowDown" || e.key === "ArrowUp") {
        e.preventDefault();
        const curIdx = selectedEvent
          ? filteredEvents.findIndex((ev) => ev.source.lsn === selectedEvent.source.lsn)
          : -1;
        const nextIdx =
          e.key === "ArrowDown"
            ? Math.min(filteredEvents.length - 1, curIdx + 1)
            : Math.max(0, curIdx <= 0 ? 0 : curIdx - 1);
        setSelectedEvent(filteredEvents[nextIdx]);
      }
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [filteredEvents, nav, selectedEvent]);

  const handleMutate = async (e: React.FormEvent) => {
    e.preventDefault();
    setBusy(true);
    try {
      const amountCents = Math.round(parseFloat(mutAmount || "0") * 100);
      const res = await fetch("/api/mutate", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          op: mutOp,
          order_id: mutOrderId.trim(),
          customer: mutCustomer.trim(),
          status: mutStatus,
          amount_cents: Number.isFinite(amountCents) ? amountCents : 1000,
        }),
      });
      const data = await res.json();
      if (!res.ok) {
        notify("err", data.error || "Mutation failed");
      } else {
        notify("ok", `${OP_STYLES[mutOp].label} ${data.order_id} committed at LSN #${data.lsn}`);
        if (mutOp === "c") {
          setMutOrderId(`ORD-${Math.floor(2000 + Math.random() * 7999)}`);
        }
        await refreshState();
      }
    } finally {
      setBusy(false);
    }
  };

  const handleBurst = async () => {
    setBusy(true);
    try {
      const res = await fetch("/api/burst", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ count: 25, include_replay: true, include_malformed: true }),
      });
      const data = await res.json();
      notify("ok", `Streamed ${data.burst_applied} events (+1 replay deduped, +1 DLT quarantined)`);
      await refreshState();
    } finally {
      setBusy(false);
    }
  };

  const handleReplayLast = async () => {
    setBusy(true);
    try {
      const res = await fetch("/api/replay-last", { method: "POST" });
      const data = await res.json();
      if (!res.ok) {
        notify("err", data.error || "Replay failed");
      } else {
        notify("ok", `Replayed ${data.replayed_key} -> deduplicated by LSN watermark (total: ${data.deduplicated_total})`);
        await refreshState();
      }
    } finally {
      setBusy(false);
    }
  };

  const handleInjectMalformed = async () => {
    setBusy(true);
    try {
      const res = await fetch("/api/inject-malformed", { method: "POST" });
      const data = await res.json();
      notify("ok", `Malformed envelope quarantined to cdc.orders.dlt (total: ${data.dlt_total})`);
      await refreshState();
    } finally {
      setBusy(false);
    }
  };

  const handleVerify = async () => {
    setVerifying(true);
    try {
      const res = await fetch("/api/verify", { method: "POST" });
      const data: ConsistencyReport = await res.json();
      setConsistency(data);
      notify(
        data.consistent ? "ok" : "err",
        data.consistent
          ? `SHA-256 verified: ${data.replica_rows} rows 100% consistent`
          : `Drift detected: ${data.hash_mismatches} mismatches`
      );
    } finally {
      setVerifying(false);
    }
  };

  return (
    <div className="flex h-screen flex-col overflow-hidden bg-white text-slate-900">
      {/* Top Command Bar */}
      <header className="flex h-12 shrink-0 items-center justify-between border-b border-slate-200 bg-slate-50/90 px-4">
        <div className="flex items-center gap-3">
          <div className="flex items-center gap-2">
            <div className="flex h-6 w-6 items-center justify-center rounded-md bg-blue-600 text-white">
              <Database className="h-3.5 w-3.5" />
            </div>
            <span className="text-sm font-semibold tracking-tight text-slate-900">CDCStream</span>
          </div>
          <span className="h-4 w-px bg-slate-200" />
          <div className="flex items-center gap-1.5 text-xs">
            {wsState === "connected" ? (
              <>
                <Wifi className="h-3.5 w-3.5 text-emerald-600" />
                <span className="font-medium text-emerald-700">Live · /ws/cdc</span>
              </>
            ) : (
              <>
                <WifiOff className="h-3.5 w-3.5 text-amber-600" />
                <span className="font-medium text-amber-700">
                  {wsState === "connecting" ? "Connecting..." : "Reconnecting..."}
                </span>
              </>
            )}
          </div>
        </div>

        {/* Inline Hairline Telemetry Strip (no chunky 4-card slop) */}
        <div className="hidden items-center divide-x divide-slate-200 text-xs lg:flex">
          <div className="px-3">
            <span className="text-slate-500">Processed </span>
            <span className="font-mono font-semibold tabular-nums text-slate-900">
              {(status?.processed_count ?? 0).toLocaleString()}
            </span>
          </div>
          <div className="px-3">
            <span className="text-slate-500">Deduped </span>
            <span className="font-mono font-semibold tabular-nums text-amber-700">
              {(status?.deduplicated_count ?? 0).toLocaleString()}
            </span>
          </div>
          <div className="px-3">
            <span className="text-slate-500">DLT </span>
            <span className="font-mono font-semibold tabular-nums text-rose-700">
              {(status?.dlt_count ?? 0).toLocaleString()}
            </span>
          </div>
          <div className="px-3">
            <span className="text-slate-500">Replica </span>
            <span className="font-mono font-semibold tabular-nums text-slate-900">
              {(status?.replica_rows ?? 0).toLocaleString()} rows
            </span>
          </div>
        </div>

        <div className="flex items-center gap-2">
          <button
            type="button"
            onClick={handleBurst}
            disabled={busy}
            className="inline-flex h-8 items-center gap-1.5 rounded-md border border-slate-200 bg-white px-2.5 text-xs font-medium text-slate-700 transition-colors hover:bg-slate-50 disabled:opacity-50"
          >
            <Zap className="h-3.5 w-3.5 text-blue-600" />
            Burst 25
          </button>
          <button
            type="button"
            onClick={handleReplayLast}
            disabled={busy}
            className="inline-flex h-8 items-center gap-1.5 rounded-md border border-slate-200 bg-white px-2.5 text-xs font-medium text-slate-700 transition-colors hover:bg-slate-50 disabled:opacity-50"
            title="Replay last Debezium envelope to test LSN idempotency"
          >
            <Repeat className="h-3.5 w-3.5 text-amber-600" />
            Replay Last
          </button>
          <button
            type="button"
            onClick={handleVerify}
            disabled={verifying}
            className="inline-flex h-8 items-center gap-1.5 rounded-md bg-blue-600 px-3 text-xs font-medium text-white transition-colors hover:bg-blue-700 disabled:opacity-50"
          >
            <ShieldCheck className="h-3.5 w-3.5" />
            {verifying ? "Checking..." : "Verify SHA-256"}
          </button>
        </div>
      </header>

      {/* Main 3-Pane Workbench */}
      <div className="flex min-h-0 flex-1">
        {/* Left Navigation & Topology Rail */}
        <nav className="flex w-56 shrink-0 flex-col justify-between border-r border-slate-200 bg-slate-50/60 p-3">
          <div className="space-y-5">
            <div className="space-y-0.5">
              <button
                type="button"
                onClick={() => setNav("stream")}
                className={`flex w-full items-center justify-between rounded-md px-2.5 py-2 text-xs font-medium transition-colors ${
                  nav === "stream" ? "bg-blue-50 text-blue-700" : "text-slate-700 hover:bg-slate-100"
                }`}
              >
                <span className="flex items-center gap-2">
                  <Activity className="h-4 w-4" />
                  Live CDC Stream
                </span>
                <span className="font-mono text-[11px] tabular-nums opacity-75">{events.length}</span>
              </button>
              <button
                type="button"
                onClick={() => setNav("partitions")}
                className={`flex w-full items-center justify-between rounded-md px-2.5 py-2 text-xs font-medium transition-colors ${
                  nav === "partitions" ? "bg-blue-50 text-blue-700" : "text-slate-700 hover:bg-slate-100"
                }`}
              >
                <span className="flex items-center gap-2">
                  <Layers className="h-4 w-4" />
                  Partitions &amp; Lag
                </span>
                <span className="font-mono text-[11px] tabular-nums opacity-75">4</span>
              </button>
              <button
                type="button"
                onClick={() => setNav("consistency")}
                className={`flex w-full items-center justify-between rounded-md px-2.5 py-2 text-xs font-medium transition-colors ${
                  nav === "consistency" ? "bg-blue-50 text-blue-700" : "text-slate-700 hover:bg-slate-100"
                }`}
              >
                <span className="flex items-center gap-2">
                  <CheckCircle2 className="h-4 w-4" />
                  SHA-256 Audit
                </span>
                {consistency && (
                  <span
                    className={`h-2 w-2 rounded-full ${consistency.consistent ? "bg-emerald-500" : "bg-rose-500"}`}
                  />
                )}
              </button>
              <button
                type="button"
                onClick={() => setNav("dlt")}
                className={`flex w-full items-center justify-between rounded-md px-2.5 py-2 text-xs font-medium transition-colors ${
                  nav === "dlt" ? "bg-blue-50 text-blue-700" : "text-slate-700 hover:bg-slate-100"
                }`}
              >
                <span className="flex items-center gap-2">
                  <AlertOctagon className="h-4 w-4" />
                  Dead-Letter Topic
                </span>
                <span className="font-mono text-[11px] tabular-nums text-rose-600">{status?.dlt_count ?? 0}</span>
              </button>
            </div>

            <div className="border-t border-slate-200 pt-4">
              <div className="px-2 text-[11px] font-semibold text-slate-500">Pipeline Topology</div>
              <ol className="mt-2.5 space-y-2 px-2 text-xs text-slate-600">
                <li className="flex items-center justify-between">
                  <span>1. WAL Source DB</span>
                  <span className="font-mono text-[11px] text-emerald-700">WAL</span>
                </li>
                <li className="flex items-center justify-between">
                  <span>2. Debezium JSON</span>
                  <span className="font-mono text-[11px] text-slate-500">c/u/d</span>
                </li>
                <li className="flex items-center justify-between">
                  <span>3. Broker (4 Parts)</span>
                  <span className="font-mono text-[11px] text-slate-500">orders</span>
                </li>
                <li className="flex items-center justify-between">
                  <span>4. Idempotent Sink</span>
                  <span className="font-mono text-[11px] text-emerald-700">LSN</span>
                </li>
                <li className="flex items-center justify-between">
                  <span>5. WS Fan-Out</span>
                  <span className="font-mono text-[11px] tabular-nums text-blue-700">
                    {status?.active_ws_clients ?? 0} live
                  </span>
                </li>
              </ol>
            </div>
          </div>

          <div className="border-t border-slate-200 pt-3 text-[11px] text-slate-500">
            <a
              href="/metrics"
              target="_blank"
              rel="noreferrer"
              className="block rounded px-2 py-1 font-mono text-slate-600 transition-colors hover:bg-slate-100 hover:text-slate-900"
            >
              GET /metrics (Prometheus)
            </a>
          </div>
        </nav>

        {/* Center Content Area */}
        <main className="flex min-w-0 flex-1 flex-col overflow-hidden bg-white">
          {nav === "stream" ? (
            <>
              {/* Inline SQL Mutation Composer */}
              <form
                onSubmit={handleMutate}
                className="flex flex-wrap items-center gap-2 border-b border-slate-200 bg-slate-50/50 px-4 py-2.5"
              >
                <select
                  aria-label="SQL Operation"
                  value={mutOp}
                  onChange={(e) => {
                    const nextOp = e.target.value as "c" | "u" | "d";
                    setMutOp(nextOp);
                    if (nextOp !== "c" && orders.length > 0) {
                      setMutOrderId(orders[0].order_id);
                    }
                  }}
                  className="h-8 rounded-md border border-slate-200 bg-white px-2 text-xs font-medium text-slate-800"
                >
                  <option value="c">INSERT (c)</option>
                  <option value="u">UPDATE (u)</option>
                  <option value="d">DELETE (d)</option>
                </select>

                {mutOp === "c" ? (
                  <input
                    aria-label="Order ID"
                    value={mutOrderId}
                    onChange={(e) => setMutOrderId(e.target.value)}
                    placeholder="ORD-2001"
                    className="h-8 w-28 rounded-md border border-slate-200 bg-white px-2.5 font-mono text-xs text-slate-900"
                    required
                  />
                ) : (
                  <select
                    aria-label="Existing Order ID"
                    value={mutOrderId}
                    onChange={(e) => setMutOrderId(e.target.value)}
                    className="h-8 w-32 rounded-md border border-slate-200 bg-white px-2 font-mono text-xs text-slate-900"
                  >
                    {orders.map((o) => (
                      <option key={o.order_id} value={o.order_id}>
                        {o.order_id}
                      </option>
                    ))}
                  </select>
                )}

                {mutOp === "c" && (
                  <input
                    aria-label="Customer"
                    value={mutCustomer}
                    onChange={(e) => setMutCustomer(e.target.value)}
                    placeholder="Customer"
                    className="h-8 w-40 rounded-md border border-slate-200 bg-white px-2.5 text-xs text-slate-900"
                  />
                )}

                {mutOp !== "d" && (
                  <>
                    <select
                      aria-label="Order Status"
                      value={mutStatus}
                      onChange={(e) => setMutStatus(e.target.value)}
                      className="h-8 rounded-md border border-slate-200 bg-white px-2 text-xs text-slate-800"
                    >
                      <option value="created">created</option>
                      <option value="paid">paid</option>
                      <option value="packed">packed</option>
                      <option value="shipped">shipped</option>
                      <option value="delivered">delivered</option>
                    </select>
                    <input
                      aria-label="Amount USD"
                      type="number"
                      step="0.01"
                      min="0"
                      value={mutAmount}
                      onChange={(e) => setMutAmount(e.target.value)}
                      className="h-8 w-24 rounded-md border border-slate-200 bg-white px-2.5 font-mono text-xs tabular-nums text-slate-900"
                    />
                  </>
                )}

                <button
                  type="submit"
                  disabled={busy || (mutOp !== "c" && orders.length === 0)}
                  className="inline-flex h-8 items-center gap-1 rounded-md bg-slate-900 px-3 text-xs font-medium text-white transition-colors hover:bg-slate-800 disabled:opacity-50"
                >
                  <Plus className="h-3.5 w-3.5" />
                  Commit SQL
                </button>
              </form>

              {/* Filter & Stream Control Toolbar */}
              <div className="flex items-center justify-between gap-3 border-b border-slate-200 px-4 py-2">
                <div className="flex items-center gap-2">
                  <div className="relative">
                    <Search className="pointer-events-none absolute top-2 left-2.5 h-3.5 w-3.5 text-slate-400" />
                    <input
                      type="search"
                      value={search}
                      onChange={(e) => setSearch(e.target.value)}
                      placeholder="Filter by order_id, customer, LSN..."
                      className="h-7.5 w-60 rounded-md border border-slate-200 bg-white pr-2.5 pl-8 text-xs text-slate-900 placeholder:text-slate-400"
                    />
                  </div>
                  <div className="flex rounded-md border border-slate-200 bg-slate-50 p-0.5 text-xs">
                    {(["", "c", "u", "d"] as const).map((op) => (
                      <button
                        key={op || "all"}
                        type="button"
                        onClick={() => setOpFilter(op)}
                        className={`rounded px-2 py-0.5 font-medium transition-colors ${
                          opFilter === op
                            ? "bg-white text-slate-900 shadow-xs"
                            : "text-slate-600 hover:text-slate-900"
                        }`}
                      >
                        {op === "" ? "All" : OP_STYLES[op].label}
                      </button>
                    ))}
                  </div>
                </div>

                <button
                  type="button"
                  onClick={() => {
                    setPaused((prev) => {
                      if (prev) {
                        setQueuedWhilePaused(0);
                        refreshState(true);
                      }
                      return !prev;
                    });
                  }}
                  className="inline-flex h-7.5 items-center gap-1.5 rounded-md border border-slate-200 px-2.5 text-xs font-medium text-slate-700 transition-colors hover:bg-slate-50"
                >
                  {paused ? <Play className="h-3.5 w-3.5 text-emerald-600" /> : <Pause className="h-3.5 w-3.5" />}
                  {paused
                    ? queuedWhilePaused > 0
                      ? `Resume (${queuedWhilePaused} queued)`
                      : "Resume Stream"
                    : "Pause Stream"}
                </button>
              </div>

              {/* High-Density Event Table */}
              <div className="flex-1 overflow-auto">
                {filteredEvents.length === 0 ? (
                  <div className="flex h-full flex-col items-center justify-center px-6 text-center">
                    <p className="text-sm font-medium text-slate-700">No matching CDC events</p>
                    <p className="mt-1 max-w-xs text-xs text-slate-500">
                      Commit a SQL mutation above or click <strong>Burst 25</strong> to stream real-time WAL events.
                    </p>
                  </div>
                ) : (
                  <table className="w-full border-collapse text-left text-xs">
                    <thead className="sticky top-0 z-10 border-b border-slate-200 bg-slate-50 text-slate-500">
                      <tr>
                        <th className="px-4 py-2 font-medium">LSN</th>
                        <th className="px-3 py-2 font-medium">Op</th>
                        <th className="px-3 py-2 font-medium">Part</th>
                        <th className="px-3 py-2 font-medium">Order ID</th>
                        <th className="px-3 py-2 font-medium">Customer</th>
                        <th className="px-3 py-2 font-medium">Status</th>
                        <th className="px-3 py-2 text-right font-medium">Amount</th>
                        <th className="px-4 py-2 text-right font-medium">Lag</th>
                      </tr>
                    </thead>
                    <tbody className="divide-y divide-slate-100">
                      {filteredEvents.map((ev) => {
                        const row = ev.after ?? ev.before;
                        const isSelected = selectedEvent?.source.lsn === ev.source.lsn;
                        const opMeta = OP_STYLES[ev.op];
                        return (
                          <tr
                            key={`${ev.source.lsn}-${ev.source.txId}`}
                            tabIndex={0}
                            aria-selected={isSelected}
                            onClick={() => setSelectedEvent(ev)}
                            onKeyDown={(e) => {
                              if (e.key === "Enter" || e.key === " ") {
                                e.preventDefault();
                                setSelectedEvent(ev);
                              }
                            }}
                            className={`cursor-pointer transition-colors ${
                              isSelected ? "bg-blue-50/70" : "hover:bg-slate-50"
                            }`}
                          >
                            <td className="px-4 py-2 font-mono font-medium tabular-nums text-slate-700">
                              #{ev.source.lsn}
                            </td>
                            <td className="px-3 py-2">
                              <span
                                className={`inline-flex rounded px-1.5 py-0.5 font-mono text-[10px] font-semibold ring-1 ring-inset ${opMeta.cls}`}
                              >
                                {opMeta.label}
                              </span>
                            </td>
                            <td className="px-3 py-2 font-mono tabular-nums text-slate-500">
                              P{ev.partition ?? 0}
                            </td>
                            <td className="px-3 py-2 font-mono font-medium text-slate-900">
                              {row?.order_id ?? "—"}
                            </td>
                            <td className="max-w-[160px] truncate px-3 py-2 text-slate-700">
                              {row?.customer ?? "—"}
                            </td>
                            <td className="px-3 py-2 font-mono text-slate-600">{row?.status ?? "—"}</td>
                            <td className="px-3 py-2 text-right font-mono tabular-nums text-slate-800">
                              {formatUsd(row?.amount_cents)}
                            </td>
                            <td className="px-4 py-2 text-right font-mono tabular-nums text-slate-500">
                              {ev.lag_ms ?? 0} ms
                            </td>
                          </tr>
                        );
                      })}
                    </tbody>
                  </table>
                )}
              </div>
            </>
          ) : nav === "partitions" ? (
            <div className="flex-1 overflow-y-auto">
              <PartitionsView status={status} />
            </div>
          ) : nav === "consistency" ? (
            <div className="flex-1 overflow-y-auto">
              <ConsistencyView report={consistency} verifying={verifying} onVerify={handleVerify} />
            </div>
          ) : (
            <div className="flex-1 overflow-y-auto">
              <DltView records={dltRecords} onInjectMalformed={handleInjectMalformed} busy={busy} />
            </div>
          )}
        </main>

        {/* Right Detail Inspector Drawer (side-by-side at lg+, slide-over only on narrow screens) */}
        {nav === "stream" && (
          <div
            className={`${
              selectedEvent
                ? "fixed inset-y-12 right-0 z-30 w-[340px] shadow-xl lg:static lg:inset-auto lg:z-auto lg:w-[320px] lg:shadow-none xl:w-[360px]"
                : "hidden lg:block lg:w-[320px] xl:w-[360px]"
            } shrink-0`}
          >
            <EventInspector event={selectedEvent} onClose={() => setSelectedEvent(null)} />
          </div>
        )}
      </div>

      {/* Transient Status Toast */}
      {toast && (
        <div
          role="status"
          aria-live="polite"
          className={`fixed right-5 bottom-5 z-50 rounded-md border px-3.5 py-2 text-xs font-medium shadow-md ${
            toast.kind === "ok"
              ? "border-slate-200 bg-slate-900 text-white"
              : "border-rose-200 bg-rose-600 text-white"
          }`}
        >
          {toast.text}
        </div>
      )}
    </div>
  );
}
