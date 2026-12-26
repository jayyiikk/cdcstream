CREATE TABLE IF NOT EXISTS public.orders (
    order_id TEXT PRIMARY KEY,
    customer TEXT NOT NULL,
    status TEXT NOT NULL,
    amount_cents INTEGER NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Ensure full before/after row images are emitted in PostgreSQL WAL for UPDATE/DELETE events
ALTER TABLE public.orders REPLICA IDENTITY FULL;
