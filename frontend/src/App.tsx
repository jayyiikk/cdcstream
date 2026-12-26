import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import {
  Activity,
  AlertOctagon,
  CheckCircle2,
  Database,
  ExternalLink,
  Layers,
  Pause,
  Play,
  Plus,
  Repeat,
  Search,
  ShieldCheck,
  Zap,
} from "lucide-react";
import type { CdcEvent, ConsistencyReport, DebeziumOp, DltRecord, OrderRecord, PipelineStatus } from "./types";
import { EventInspector } from "./components/EventInspector";
import { PipelineFlowStrip } from "./components/PipelineFlowStrip";
import { PartitionsView } from "./components/PartitionsView";
import { ConsistencyView } from "./components/ConsistencyView";
import { DltView } from "./components/DltView";

type NavTab = "stream" | "partitions" | "consistency" | "dlt";

const OP_STYLES: Record<DebeziumOp, { label: string; cls: string }> = {
  c: { label: "INSERT", cls: "bg-emerald-500/12 text-emerald-700 ring-emerald-500/30" },
  u: { label: "UPDATE", cls: "bg-amber-500/12 text-amber-700 ring-amber-500/30" },
  d: { label: "DELETE", cls: "bg-rose-500/12 text-rose-700 ring-rose-500/30" },
  r: { label: "SNAPSHOT", cls: "bg-slate-500/12 text-slate-700 ring-slate-500/30" },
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
  const [pulseActive, setPulseActive] = useState(false);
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

  const [mutOp, setMutOp] = useState<"c" | "u" | "d">("c");
  const [mutOrderId, setMutOrderId] = useState(() => `ORD-${Math.floor(2000 + Math.random() * 7000)}`);
  const [mutCustomer, setMutCustomer] = useState("Northwind Logistics");
  const [mutStatus, setMutStatus] = useState("paid");
  const [mutAmount, setMutAmount] = useState("149.00");

  const pausedRef = useRef(paused);
  pausedRef.current = paused;
  const refreshTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const toastTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const pulseTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);

  const triggerPulse = useCallback(() => {
    setPulseActive(true);
    if (pulseTimerRef.current) clearTimeout(pulseTimerRef.current);
    pulseTimerRef.current = setTimeout(() => setPulseActive(false), 1800);
  }, []);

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
      // ignore transient network errors
    }
  }, []);

  const scheduleRefresh = useCallback(() => {
    if (refreshTimerRef.current) clearTimeout(refreshTimerRef.current);
    refreshTimerRef.current = setTimeout(() => {
      refreshState(false);
    }, 220);
  }, [refreshState]);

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
          triggerPulse();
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
      if (pulseTimerRef.current) clearTimeout(pulseTimerRef.current);
      if (ws) ws.close();
    };
  }, [refreshState, scheduleRefresh, triggerPulse]);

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
        triggerPulse();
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
      triggerPulse();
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
        triggerPulse();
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
    <div className="flex h-screen overflow-hidden bg-slate-100 text-slate-900">
      {/* Midnight-Slate Left Command Rail (High-Contrast Dual-Tone Hierarchy) */}
      <nav className="flex w-60 shrink-0 flex-col justify-between bg-slate-950 p-3.5 text-slate-300">
        <div className="space-y-6">
          {/* Brand Header */}
          <div className="flex items-center justify-between px-1.5 pt-0.5">
            <div className="flex items-center gap-2.5">
              <div className="flex h-8 w-8 items-center justify-center rounded-lg bg-indigo-600 text-white shadow-md shadow-indigo-950/50">
                <Database className="h-4 w-4" />
              </div>
              <div>
                <div className="text-sm font-semibold tracking-tight text-white">CDCStream</div>
                <div className="font-mono text-[10px] text-slate-400">WAL · Kafka · WS</div>
              </div>
            </div>
          </div>

          {/* Live WebSocket Status Pill */}
          <div className="flex items-center justify-between rounded-lg border border-slate-800 bg-slate-900/90 px-3 py-2 text-xs">
            <span className="flex items-center gap-2 font-medium text-slate-200">
              <span className="relative flex h-2 w-2">
                {wsState === "connected" && (
                  <span className="live-dot-ring absolute inline-flex h-full w-full rounded-full bg-emerald-400" />
                )}
                <span
                  className={`relative inline-flex h-2 w-2 rounded-full ${
                    wsState === "connected" ? "bg-emerald-400" : "bg-amber-400"
                  }`}
                />
              </span>
              {wsState === "connected" ? "Live Stream" : "Reconnecting"}
            </span>
            <span className="font-mono text-[10px] text-slate-400">/ws/cdc</span>
          </div>

          {/* Primary Navigation */}
          <div className="space-y-1">
            <button
              type="button"
              onClick={() => setNav("stream")}
              className={`flex w-full items-center justify-between rounded-lg px-3 py-2 text-xs font-medium transition-all ${
                nav === "stream"
                  ? "bg-indigo-600 text-white shadow-sm shadow-indigo-950/40"
                  : "text-slate-300 hover:bg-slate-900 hover:text-white"
              }`}
            >
              <span className="flex items-center gap-2.5">
                <Activity className="h-4 w-4" />
                Live CDC Stream
              </span>
              <span className="rounded bg-black/20 px-1.5 py-0.5 font-mono text-[10px] tabular-nums">
                {events.length}
              </span>
            </button>
            <button
              type="button"
              onClick={() => setNav("partitions")}
              className={`flex w-full items-center justify-between rounded-lg px-3 py-2 text-xs font-medium transition-all ${
                nav === "partitions"
                  ? "bg-indigo-600 text-white shadow-sm shadow-indigo-950/40"
                  : "text-slate-300 hover:bg-slate-900 hover:text-white"
              }`}
            >
              <span className="flex items-center gap-2.5">
                <Layers className="h-4 w-4" />
                Partitions &amp; Lag
              </span>
              <span className="rounded bg-black/20 px-1.5 py-0.5 font-mono text-[10px] tabular-nums">4</span>
            </button>
            <button
              type="button"
              onClick={() => setNav("consistency")}
              className={`flex w-full items-center justify-between rounded-lg px-3 py-2 text-xs font-medium transition-all ${
                nav === "consistency"
                  ? "bg-indigo-600 text-white shadow-sm shadow-indigo-950/40"
                  : "text-slate-300 hover:bg-slate-900 hover:text-white"
              }`}
            >
              <span className="flex items-center gap-2.5">
                <CheckCircle2 className="h-4 w-4" />
                SHA-256 Audit
              </span>
              {consistency && (
                <span
                  className={`h-2 w-2 rounded-full ${consistency.consistent ? "bg-emerald-400" : "bg-rose-400"}`}
                />
              )}
            </button>
            <button
              type="button"
              onClick={() => setNav("dlt")}
              className={`flex w-full items-center justify-between rounded-lg px-3 py-2 text-xs font-medium transition-all ${
                nav === "dlt"
                  ? "bg-indigo-600 text-white shadow-sm shadow-indigo-950/40"
                  : "text-slate-300 hover:bg-slate-900 hover:text-white"
              }`}
            >
              <span className="flex items-center gap-2.5">
                <AlertOctagon className="h-4 w-4" />
                Dead-Letter Topic
              </span>
              <span className="rounded bg-rose-500/20 px-1.5 py-0.5 font-mono text-[10px] font-semibold tabular-nums text-rose-300">
                {status?.dlt_count ?? 0}
              </span>
            </button>
          </div>
        </div>

        {/* Bottom Telemetry Summary & Prometheus Link */}
        <div className="space-y-3 border-t border-slate-800/90 pt-3.5">
          <div className="grid grid-cols-2 gap-2 text-center">
            <div className="rounded-lg bg-slate-900/90 p-2">
              <div className="font-mono text-sm font-semibold tabular-nums text-white">
                {(status?.processed_count ?? 0).toLocaleString()}
              </div>
              <div className="text-[10px] text-slate-400">Applied</div>
            </div>
            <div className="rounded-lg bg-slate-900/90 p-2">
              <div className="font-mono text-sm font-semibold tabular-nums text-amber-400">
                {(status?.deduplicated_count ?? 0).toLocaleString()}
              </div>
              <div className="text-[10px] text-slate-400">Deduped</div>
            </div>
          </div>
          <a
            href="/metrics"
            target="_blank"
            rel="noreferrer"
            className="flex items-center justify-between rounded-lg border border-slate-800 bg-slate-900/60 px-3 py-2 font-mono text-[11px] text-slate-300 transition-colors hover:border-slate-700 hover:text-white"
          >
            <span>GET /metrics</span>
            <ExternalLink className="h-3 w-3 text-slate-400" />
          </a>
        </div>
      </nav>

      {/* Elevated Pearl-Canvas Workspace */}
      <div className="flex min-w-0 flex-1 flex-col overflow-hidden">
        {/* Elevated Action Header */}
        <header className="flex h-14 shrink-0 items-center justify-between border-b border-slate-200/80 bg-white/90 px-5 backdrop-blur-xs">
          <div>
            <h1 className="text-sm font-semibold text-slate-900">
              {nav === "stream"
                ? "Live Change Data Capture Stream"
                : nav === "partitions"
                  ? "Kafka Partitions & Consumer Lag"
                  : nav === "consistency"
                    ? "SHA-256 Source-to-Replica Consistency"
                    : "Dead-Letter Topic Quarantine"}
            </h1>
            <p className="text-[11px] text-slate-500">
              public.orders → Debezium JSON → 4-Partition Broker → Idempotent Replica
            </p>
          </div>

          <div className="flex items-center gap-2">
            <button
              type="button"
              onClick={handleBurst}
              disabled={busy}
              className="inline-flex h-8.5 items-center gap-1.5 rounded-lg border border-slate-200 bg-white px-3 text-xs font-medium text-slate-700 shadow-2xs transition-all hover:border-indigo-300 hover:bg-indigo-50/40 hover:text-indigo-700 disabled:opacity-50"
            >
              <Zap className="h-3.5 w-3.5 text-indigo-600" />
              Burst 25
            </button>
            <button
              type="button"
              onClick={handleReplayLast}
              disabled={busy}
              className="inline-flex h-8.5 items-center gap-1.5 rounded-lg border border-slate-200 bg-white px-3 text-xs font-medium text-slate-700 shadow-2xs transition-all hover:border-amber-300 hover:bg-amber-50/50 hover:text-amber-800 disabled:opacity-50"
            >
              <Repeat className="h-3.5 w-3.5 text-amber-600" />
              Replay Last
            </button>
            <button
              type="button"
              onClick={handleVerify}
              disabled={verifying}
              className="inline-flex h-8.5 items-center gap-1.5 rounded-lg bg-indigo-600 px-3.5 text-xs font-semibold text-white shadow-sm shadow-indigo-600/25 transition-all hover:bg-indigo-700 disabled:opacity-50"
            >
              <ShieldCheck className="h-3.5 w-3.5" />
              {verifying ? "Verifying..." : "Verify SHA-256"}
            </button>
          </div>
        </header>

        {/* Padded Floating Card Canvas */}
        <div className="flex min-h-0 flex-1 flex-col gap-3.5 overflow-hidden p-4">
          {/* Interactive Live SVG Pipeline Topology Strip */}
          <PipelineFlowStrip
            status={status}
            consistency={consistency}
            pulseActive={pulseActive}
            onNavigate={setNav}
          />

          {/* Main Elevated Split Workspace */}
          {nav === "stream" ? (
            <div className="flex min-h-0 flex-1 gap-3.5">
              {/* Elevated Live Stream Table Card */}
              <main className="surface-card flex min-w-0 flex-1 flex-col overflow-hidden rounded-xl">
                {/* Inline SQL Mutation Composer */}
                <form
                  onSubmit={handleMutate}
                  className="flex flex-wrap items-center gap-2 border-b border-slate-100 bg-slate-50/80 px-4 py-2.5"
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
                    className="h-8 rounded-lg border border-slate-200 bg-white px-2.5 text-xs font-semibold text-slate-800 shadow-2xs"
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
                      className="h-8 w-28 rounded-lg border border-slate-200 bg-white px-2.5 font-mono text-xs text-slate-900 shadow-2xs"
                      required
                    />
                  ) : (
                    <select
                      aria-label="Existing Order ID"
                      value={mutOrderId}
                      onChange={(e) => setMutOrderId(e.target.value)}
                      className="h-8 w-32 rounded-lg border border-slate-200 bg-white px-2 font-mono text-xs text-slate-900 shadow-2xs"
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
                      className="h-8 w-36 rounded-lg border border-slate-200 bg-white px-2.5 text-xs text-slate-900 shadow-2xs"
                    />
                  )}

                  {mutOp !== "d" && (
                    <>
                      <select
                        aria-label="Order Status"
                        value={mutStatus}
                        onChange={(e) => setMutStatus(e.target.value)}
                        className="h-8 rounded-lg border border-slate-200 bg-white px-2 text-xs text-slate-800 shadow-2xs"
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
                        className="h-8 w-24 rounded-lg border border-slate-200 bg-white px-2.5 font-mono text-xs tabular-nums text-slate-900 shadow-2xs"
                      />
                    </>
                  )}

                  <button
                    type="submit"
                    disabled={busy || (mutOp !== "c" && orders.length === 0)}
                    className="inline-flex h-8 items-center gap-1 rounded-lg bg-slate-900 px-3 text-xs font-semibold text-white shadow-2xs transition-colors hover:bg-slate-800 disabled:opacity-50"
                  >
                    <Plus className="h-3.5 w-3.5" />
                    Commit SQL
                  </button>
                </form>

                {/* Filter & Pause Toolbar */}
                <div className="flex flex-wrap items-center justify-between gap-2 border-b border-slate-100 px-4 py-2">
                  <div className="flex flex-wrap items-center gap-2">
                    <div className="relative">
                      <Search className="pointer-events-none absolute top-2 left-2.5 h-3.5 w-3.5 text-slate-400" />
                      <input
                        type="search"
                        value={search}
                        onChange={(e) => setSearch(e.target.value)}
                        placeholder="Search order_id, customer, LSN..."
                        className="h-7.5 w-52 rounded-lg border border-slate-200 bg-slate-50/70 pr-2.5 pl-8 text-xs text-slate-900 placeholder:text-slate-400 focus:bg-white"
                      />
                    </div>
                    <div className="flex rounded-lg border border-slate-200/80 bg-slate-100/80 p-0.5 text-xs">
                      {(["", "c", "u", "d"] as const).map((op) => (
                        <button
                          key={op || "all"}
                          type="button"
                          onClick={() => setOpFilter(op)}
                          className={`rounded-md px-2 py-0.5 font-medium transition-all ${
                            opFilter === op
                              ? "bg-white text-slate-900 shadow-2xs"
                              : "text-slate-500 hover:text-slate-900"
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
                    className="inline-flex h-7.5 items-center gap-1.5 rounded-lg border border-slate-200 bg-white px-2.5 text-xs font-medium text-slate-700 shadow-2xs transition-colors hover:bg-slate-50"
                  >
                    {paused ? <Play className="h-3.5 w-3.5 text-emerald-600" /> : <Pause className="h-3.5 w-3.5" />}
                    {paused
                      ? queuedWhilePaused > 0
                        ? `Resume (${queuedWhilePaused})`
                        : "Resume"
                      : "Pause"}
                  </button>
                </div>

                {/* High-Density Event Table */}
                <div className="flex-1 overflow-auto">
                  {filteredEvents.length === 0 ? (
                    <div className="flex h-full flex-col items-center justify-center px-6 text-center">
                      <p className="text-sm font-semibold text-slate-700">No matching CDC events</p>
                      <p className="mt-1 max-w-xs text-xs text-slate-500">
                        Commit a SQL mutation above or click <strong>Burst 25</strong> to stream real-time WAL events.
                      </p>
                    </div>
                  ) : (
                    <table className="w-full border-collapse text-left text-xs">
                      <thead className="sticky top-0 z-10 border-b border-slate-200/80 bg-slate-50/95 text-[11px] font-semibold text-slate-500 backdrop-blur-xs">
                        <tr>
                          <th className="px-4 py-2.5">LSN</th>
                          <th className="px-3 py-2.5">Op</th>
                          <th className="px-3 py-2.5">Part</th>
                          <th className="px-3 py-2.5">Order ID</th>
                          <th className="px-3 py-2.5">Customer</th>
                          <th className="px-3 py-2.5">Status</th>
                          <th className="px-3 py-2.5 text-right">Amount</th>
                          <th className="px-4 py-2.5 text-right">Lag</th>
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
                                isSelected ? "bg-indigo-50/80" : "hover:bg-slate-50/90"
                              }`}
                            >
                              <td className="px-4 py-2.5 font-mono font-semibold tabular-nums text-slate-700">
                                #{ev.source.lsn}
                              </td>
                              <td className="px-3 py-2.5">
                                <span
                                  className={`inline-flex rounded-md px-1.5 py-0.5 font-mono text-[10px] font-bold ring-1 ring-inset ${opMeta.cls}`}
                                >
                                  {opMeta.label}
                                </span>
                              </td>
                              <td className="px-3 py-2.5 font-mono tabular-nums text-slate-500">
                                P{ev.partition ?? 0}
                              </td>
                              <td className="px-3 py-2.5 font-mono font-semibold text-slate-900">
                                {row?.order_id ?? "—"}
                              </td>
                              <td className="max-w-[150px] truncate px-3 py-2.5 text-slate-700">
                                {row?.customer ?? "—"}
                              </td>
                              <td className="px-3 py-2.5 font-mono text-slate-600">{row?.status ?? "—"}</td>
                              <td className="px-3 py-2.5 text-right font-mono font-medium tabular-nums text-slate-800">
                                {formatUsd(row?.amount_cents)}
                              </td>
                              <td className="px-4 py-2.5 text-right font-mono tabular-nums text-slate-500">
                                {ev.lag_ms ?? 0} ms
                              </td>
                            </tr>
                          );
                        })}
                      </tbody>
                    </table>
                  )}
                </div>
              </main>

              {/* Elevated Right Event Inspector */}
              <div
                className={`${
                  selectedEvent
                    ? "fixed inset-y-16 right-4 z-30 w-[340px] lg:static lg:inset-auto lg:z-auto lg:w-[320px] xl:w-[360px]"
                    : "hidden lg:block lg:w-[320px] xl:w-[360px]"
                } shrink-0`}
              >
                <EventInspector event={selectedEvent} onClose={() => setSelectedEvent(null)} />
              </div>
            </div>
          ) : (
            <div className="surface-card flex-1 overflow-y-auto rounded-xl">
              {nav === "partitions" ? (
                <PartitionsView status={status} />
              ) : nav === "consistency" ? (
                <ConsistencyView report={consistency} verifying={verifying} onVerify={handleVerify} />
              ) : (
                <DltView records={dltRecords} onInjectMalformed={handleInjectMalformed} busy={busy} />
              )}
            </div>
          )}
        </div>
      </div>

      {/* Transient Status Toast */}
      {toast && (
        <div
          role="status"
          aria-live="polite"
          className={`fixed right-5 bottom-5 z-50 rounded-lg border px-4 py-2.5 text-xs font-semibold shadow-lg ${
            toast.kind === "ok"
              ? "border-slate-800 bg-slate-950 text-white"
              : "border-rose-500 bg-rose-600 text-white"
          }`}
        >
          {toast.text}
        </div>
      )}
    </div>
  );
}
