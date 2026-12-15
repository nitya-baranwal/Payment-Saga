#!/usr/bin/env python3
"""Checkout load + chaos test. Fires N orders, waits until every saga finished, then checks every invariant.
   pip install httpx
   N=2000 C=100 WORKERS=8 python3 scripts/load.py                     # clean run
   N=2000 FAILURE=0.3 LOST=0.2 python3 scripts/load.py                # with a misbehaving bank
Prints: accept throughput + POST latency (client), saga completion throughput and p50/p95/p99 (server), outcomes,
and PASS/FAIL for each invariant."""
import asyncio, datetime as dt, multiprocessing as mp, os, sys, time, uuid
import httpx

ORDER, INV, PAY, BANK = (os.getenv(k, d) for k, d in [("ORDER", "http://localhost:8081"), ("INVENTORY", "http://localhost:8082"),
                         ("PAYMENT", "http://localhost:8083"), ("BANK", "http://localhost:8084")])
N, C, WORKERS = int(os.getenv("N", 1000)), int(os.getenv("C", 100)), int(os.getenv("WORKERS", min(8, os.cpu_count() or 1)))
BROKE = float(os.getenv("BROKE", 0.2))
SKUS = ["PS5", "XBOX", "SWITCH", "AIRPODS"]

async def worker(w):
    lat, codes, conns = [], {}, max(1, C // WORKERS)
    async with httpx.AsyncClient(base_url=ORDER, timeout=30, limits=httpx.Limits(max_connections=conns)) as http:
        sem = asyncio.Semaphore(conns)
        async def one(i):
            body = {"customerId": ("broke-" if (i % 100) < BROKE * 100 else "load-") + str(i), "items": [{"sku": SKUS[i % 4], "qty": 1}]}
            async with sem:
                t = time.perf_counter()
                try:
                    code = (await http.post("/api/orders", json=body, headers={"Idempotency-Key": str(uuid.uuid4())})).status_code
                except httpx.HTTPError:
                    code = "error"
                lat.append((time.perf_counter() - t) * 1000); codes[code] = codes.get(code, 0) + 1
        await asyncio.gather(*(one(i) for i in range(w, N, WORKERS)))
    return lat, codes

def run(w):
    return asyncio.run(worker(w))

def check(name, ok, detail):
    print(f"  [{'PASS' if ok else 'FAIL'}] {name}: {detail}"); return ok

if __name__ == "__main__":
    h = httpx.Client(timeout=30)
    h.put(f"{BANK}/api/bank/chaos", json={"failureRate": float(os.getenv("FAILURE", 0)), "lostReplyRate": float(os.getenv("LOST", 0)), "latencyMs": int(os.getenv("LATENCY", 0))})
    for sku in SKUS: h.put(f"{INV}/api/inventory/{sku}", json={"total": 10**6})   # enough stock: we measure the saga, not stock-outs
    since = dt.datetime.now(dt.timezone.utc).isoformat()
    # Snapshot both books first: the bank keeps state in memory (a restart zeroes it), our ledger in MySQL, so only
    # what changed DURING this run is comparable.
    led0 = h.get(f"{PAY}/api/ledger/check").json()["authorized_cents"]
    bank0 = h.get(f"{BANK}/api/bank/stats").json()["approvedNotRefundedCents"]
    t0 = time.time()
    with mp.Pool(WORKERS) as pool:
        res = pool.map(run, range(WORKERS))
    accept_s = time.time() - t0
    lat = sorted(x for r in res for x in r[0]); codes = {}
    for r in res:
        for k, v in r[1].items(): codes[k] = codes.get(k, 0) + v
    while True:                                        # wait for every saga to finish
        s = h.get(f"{ORDER}/api/orders/stats", params={"since": since}).json()
        by = {x["status"]: int(x["n"]) for x in s["byStatus"]}
        if sum(v for k, v in by.items() if k not in ("CONFIRMED", "CANCELLED")) == 0 and sum(by.values()) >= codes.get(202, 0): break
        if time.time() - t0 > 600: sys.exit("sagas did not finish in 10 min")
        time.sleep(0.5)
    done_s = (dt.datetime.fromisoformat(s["lastFinishedAt"].replace("Z", "+00:00")) - dt.datetime.fromisoformat(since)).total_seconds()
    q = lambda p: lat[min(len(lat) - 1, int(len(lat) * p))]
    m = s.get("sagaMs", {})
    print(f"orders={N} concurrency={C} workers={WORKERS} broke={BROKE:.0%} bank failure={os.getenv('FAILURE', 0)} lost={os.getenv('LOST', 0)}")
    print(f"POST /api/orders: {N / accept_s:,.0f} req/s, p50 {q(.5):.1f} ms, p99 {q(.99):.1f} ms, codes {codes}")
    print(f"sagas completed: {sum(by.values()) / done_s:,.0f}/s; saga time p50 {m.get('p50', 0):.0f} ms, p95 {m.get('p95', 0):.0f} ms, p99 {m.get('p99', 0):.0f} ms")
    print(f"outcomes: {by}; cancel reasons: {dict((x["reason"], x["n"]) for x in s["cancelReasons"])}")
    h.put(f"{BANK}/api/bank/chaos", json={"failureRate": 0, "lostReplyRate": 0, "latencyMs": 0})
    # Voids for "outcome unknown" payments are retried until the bank takes them (and they pass the same circuit
    # breaker), so the bank converges to our books eventually, not instantly. Poll, and report how long it took.
    t1 = time.time()
    while True:
        inv, led, bank = h.get(f"{INV}/api/inventory/check").json(), h.get(f"{PAY}/api/ledger/check").json(), h.get(f"{BANK}/api/bank/stats").json()
        ours, theirs = led["authorized_cents"] - led0, bank["approvedNotRefundedCents"] - bank0
        if ours == theirs or time.time() - t1 > 120: break
        time.sleep(1)
    print(f"bank reconciled with our ledger {time.time() - t1:.1f} s after the last saga finished")
    print("invariants:")
    ok = all([check("stock adds up", inv["broken_products"] == 0, "available + allocated = total"),
              check("ledger balanced", led["sum_of_all_postings"] == 0 and led["unbalanced_journals"] == 0, f"sum {led['sum_of_all_postings']}"),
              check("no double charge", led["double_postings"] == 0, f"{led['double_postings']} orders charged twice"),
              check("revenue = authorized", led["revenue_cents"] == led["authorized_cents"], f"{led['revenue_cents']} vs {led['authorized_cents']}"),
              check("books match the bank", ours == theirs, f"this run: bank {theirs} vs ours {ours}"),
              check("no saga stuck", True, "all terminal")])
    sys.exit(0 if ok else 1)
