# Concurrency Learning Notes

This document explains what the **unsafe** vs **safe** implementations reveal under load.

## The race condition (unsafe endpoint)

`POST /orders/unsafe` uses three separate steps with **no transaction** and **no row lock**:

1. `SELECT stock FROM inventory WHERE id = ?`
2. `INSERT INTO orders ...`
3. `UPDATE inventory SET stock = stock - ?`

Two requests can both read `stock = 100` before either updates. Each thinks there is enough inventory. Both insert orders. You may end up with:

- **More orders than stock allows** (logical oversell)
- **`stock` negative** — blocked by `CHECK (stock >= 0)` → request fails with constraint error
- **Inconsistent counts** — e.g. 120 units ordered but only 100 ever existed

This is the classic **read-check-write** race. It is not fixed by “using PostgreSQL” alone; you need **atomicity** and **isolation**.

## The fix (safe endpoint)

`POST /orders` wraps everything in one transaction:

```sql
BEGIN;
SELECT id, stock FROM inventory WHERE id = $1 FOR UPDATE;
-- check stock, insert order, update stock
COMMIT;
```

`FOR UPDATE` takes a **row-level exclusive lock** on the inventory row until commit/rollback. Other transactions block on that row (or fail fast depending on settings), so checks and updates are **serialized per product**.

## Transaction isolation

Default PostgreSQL isolation is **READ COMMITTED**. Without `FOR UPDATE`, another transaction’s committed write is visible on the next statement — so your read and write are not one atomic unit.

With `FOR UPDATE` inside an explicit transaction:

- Your read + write are one unit (commit or rollback together)
- Concurrent writers for the same row queue behind the lock

## Artificial delay (`ARTIFICIAL_TX_DELAY=true`)

`SELECT pg_sleep(1)` runs **after** the lock is acquired, **before** commit. Under load you will see:

- Higher latency on `/orders`
- Rows in `pg_stat_activity` with `wait_event` related to locks
- `GET /debug/pg_locks` showing `RowExclusiveLock` / waiting backends

This mimics slow business logic inside a transaction — a common production mistake that **extends lock hold time** and hurts throughput.

## Idempotency

The `Idempotency-Key` header stores a key in `idempotency_keys` **inside the same transaction** as the order. Retries with the same key return the original order instead of double-charging inventory.

## What to compare in experiments

| Signal | Unsafe | Safe |
|--------|--------|------|
| Orders in DB vs stock | Often mismatch | Matches |
| Failed requests | Constraint 409s, 400s | Mostly 400 when out of stock |
| p99 latency | Lower (no lock wait) | Higher under contention |
| `pg_locks` | Fewer row locks held long | Visible lock queues with delay |

## Why this matters before microservices

A monolith with **one database** can enforce invariants with transactions and locks. Distributed systems must recreate those guarantees with different tools (outbox, sagas, etc.). Understanding this monolith behavior first makes those tradeoffs concrete.
