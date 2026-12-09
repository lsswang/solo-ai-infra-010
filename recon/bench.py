"""Benchmark: native reconciliation engine vs pure-Python scalar baseline.

Protocol
  * 200,000 request/response pairs, 64 channels.
  * Data mixes same-time clusters, exact +-5/+-6 gap boundaries, dense
    duplicate hotspots, unmatched responses and an interleaved replay.
  * Two window distributions ("first input" kinds):
      - consecutive: 40 contiguous windows of 5,000 pairs;
      - strided:     window w receives rows w, w+40, w+80, ...
    Each stream ends with an interleaved-replay window (confirmed responses
    spliced into new traffic) and one legal duplicate round (whole windows
    resent verbatim).
  * Single CPU (sched_setaffinity), warmup first, then 7 measured native
    repetitions and 3 scalar repetitions per input kind.  Timing covers
    engine setup, all reordering/marshaling inside submit, and the full
    result read of every receipt.
  * Gates: median native at least 6x faster than median scalar on both
    input kinds; extra peak process RSS (VmHWM delta) <= 80 MiB.
  * Reports dedup-adjusted ledger difference, per-submit tail latency and
    measured throughput for each window distribution.
"""

import gc
import os
import random
import statistics
import time
from array import array

import recon_native
from recon_scalar import ScalarEngine

STATUS_CODE = {"matched": 0, "unmatched": 1, "duplicate": 2, "conflict": 3}

N_PAIRS = 200_000
N_CH = 64
N_WIN = 40
NATIVE_REPS = 7
SCALAR_REPS = 3
RSS_LIMIT_MIB = 80
SPEEDUP_GATE = 6.0


# --------------------------------------------------------------------- data
def gen_pairs(n=N_PAIRS, nch=N_CH, seed=20261209):
    """Return (req_rows, resp_rows); each row (id, channel, ts, reg)."""
    rng = random.Random(seed)
    reqs, resps = [], []
    t = 0
    reg = 0
    hotspot_ch, hotspot_ts = 7, 1_000_000
    for i in range(n):
        if rng.random() < 0.45:
            t += rng.randint(0, 2)              # slow clock -> same-time clusters
        ch = rng.randrange(nch)
        rts = t + rng.choice([0, 0, 0, 1, 2])
        delta = rng.choice([0, 1, 2, 3, 4, 5, 5, 6, 7, 9, 13])
        if i < 2000:                            # exact boundary slice: gap == 5
            delta = 5
        elif i < 4000:                          # exact boundary slice: gap == 6
            delta = 6
        elif i < 8000:                          # dense duplicate hotspot
            ch, rts = hotspot_ch, hotspot_ts + rng.randint(0, 2)
            delta = rng.choice([0, 1, 2])
        elif i < 10000:                         # guaranteed unmatched
            delta = 40
        reqs.append((i, ch, rts, reg)); reg += 1
        resps.append((1_000_000 + i, ch, rts + delta, reg)); reg += 1
    return reqs, resps


def cols(rows):
    ids, chs, tss, regs = zip(*rows) if rows else ((), (), (), ())
    return list(ids), list(chs), list(tss), list(regs)


def make_windows(reqs, resps, strided, seed=99):
    """Split rows into N_WIN windows; append interleaved-replay window and
    one legal duplicate round (verbatim window resends)."""
    rng = random.Random(seed)
    idx = list(range(len(reqs)))
    windows = []
    for w in range(N_WIN):
        sel = idx[w::N_WIN] if strided else idx[w * len(idx) // N_WIN:
                                               (w + 1) * len(idx) // N_WIN]
        windows.append((cols([reqs[k] for k in sel]),
                        cols([resps[k] for k in sel])))
    # interleaved replay: confirmed responses spliced with fresh requests
    replay = [resps[rng.randrange(len(resps))] for _ in range(2000)]
    fresh = [(500_000 + j, rng.randrange(N_CH), rng.randint(0, 1 << 20),
              10_000_000 + j) for j in range(500)]
    windows.append((cols(fresh), cols(replay)))
    # one legal duplicate round: resend whole windows verbatim
    dup_src = [3, 17, 29]
    for w in dup_src:
        windows.append(windows[w])
    return windows


# ------------------------------------------------------------------ helpers
def vmhwm_kib():
    with open("/proc/self/status") as f:
        for line in f:
            if line.startswith("VmHWM"):
                return int(line.split()[1])
    return 0


def run_once(Eng, windows, collect_lat=False, keep_results=True):
    """One full pass: fresh engine, submit every window, read every receipt.

    The full result read is always performed (and timed); with
    keep_results=False the rows are consumed into a checksum and released
    receipt by receipt.  Returns (elapsed_ns, receipts, engine, out, lat).
    """
    lat = []
    t0 = time.perf_counter_ns()
    eng = Eng()
    receipts = []
    for rq, rp in windows:
        s = time.perf_counter_ns()
        receipts.append(eng.submit(rq, rp))
        if collect_lat:
            lat.append(time.perf_counter_ns() - s)
    out = []
    checksum = 0
    n_rows = 0
    for r in receipts:
        rows = eng.results(r)
        if keep_results:
            out.append(rows)
        else:
            for resp_id, *_ in rows:      # consume every row, cheaply
                checksum ^= resp_id
            n_rows += len(rows)
            del rows
    elapsed = time.perf_counter_ns() - t0
    if not keep_results:
        out = (checksum, n_rows)
    return elapsed, receipts, eng, out, lat


def snap_rows(rows, resp, req, st):
    """Append one receipt's rows to flat int arrays (resp, req|-1, status)."""
    for resp_id, req_id, status, _ in rows:
        resp.append(resp_id)
        req.append(-1 if req_id is None else req_id)
        st.append(STATUS_CODE[status])


def rows_from_snapshot(snap):
    for resp, req, st in snap:
        yield list(zip(resp, req, st))


def ledger(engine, receipts):
    """Dedup-adjusted ledger: distinct resp_id -> req_id over matched rows."""
    led = {}
    for r in receipts:
        for resp_id, req_id, status, _ in engine.results(r):
            if status == "matched":
                led[resp_id] = req_id
    return led


def pct(sorted_vals, q):
    if not sorted_vals:
        return 0.0
    k = (len(sorted_vals) - 1) * q
    f = int(k)
    c = min(f + 1, len(sorted_vals) - 1)
    return sorted_vals[f] + (sorted_vals[c] - sorted_vals[f]) * (k - f)


# --------------------------------------------------------------------- main
def main():
    try:
        os.sched_setaffinity(0, {0})
    except (AttributeError, OSError) as exc:
        print(f"note: could not pin CPU affinity: {exc}")

    print(f"pairs={N_PAIRS} channels={N_CH} windows={N_WIN} "
          f"(+replay+duplicate round)")
    reqs, resps = gen_pairs()
    streams = {
        "consecutive": make_windows(reqs, resps, strided=False),
        "strided": make_windows(reqs, resps, strided=True),
    }
    n_records = {k: sum(len(w[0][0]) + len(w[1][0]) for w in v)
                 for k, v in streams.items()}
    base_hwm = vmhwm_kib()
    print(f"baseline VmHWM after data gen: {base_hwm/1024:.1f} MiB")

    # ---- warmup (unmeasured, native only) -------------------------------
    run_once(recon_native.Engine, streams["consecutive"], keep_results=False)
    gc.collect()

    # ---- phase 1: all native work first.  VmHWM is a monotone high-water
    # mark, so native peak RSS is only clean if no scalar engine (which holds
    # hundreds of MB of Python objects) has run yet in this process.
    report = {}
    for kind, windows in streams.items():
        # correctness run; each receipt's rows are folded into a compact
        # snapshot as they are read, so the full tuple lists never
        # accumulate next to the live engine
        n_eng = recon_native.Engine()
        n_rec = [n_eng.submit(rq, rp) for rq, rp in windows]
        first = n_eng.results(n_rec[0])
        snap = []
        resp, req, st = array("q"), array("q"), array("b")
        snap_rows(first, resp, req, st)
        snap.append((resp, req, st))
        for r in n_rec[1:]:
            resp, req, st = array("q"), array("q"), array("b")
            snap_rows(n_eng.results(r), resp, req, st)
            snap.append((resp, req, st))
        # query-back: the same receipt returns the same match again
        assert n_eng.results(n_rec[0]) == first
        n_stats = n_eng.stats()
        del n_eng, n_rec, first
        gc.collect()
        nat_times, nat_lat = [], []
        nat_hwm = vmhwm_kib()
        for _ in range(NATIVE_REPS):
            gc.collect()
            el, recs, eng, _, lat = run_once(recon_native.Engine, windows,
                                             collect_lat=True,
                                             keep_results=False)
            nat_times.append(el)
            nat_lat.extend(lat)
            nat_hwm = max(nat_hwm, vmhwm_kib())
            del eng, recs
        gc.collect()
        report[kind] = dict(snap=snap, n_stats=n_stats,
                            nat_times=nat_times, nat_lat=sorted(nat_lat),
                            nat_hwm=nat_hwm)

    # ---- phase 2: scalar baseline (correctness comparison + timing) ------
    for kind, windows in streams.items():
        r = report[kind]
        _, s_rec, s_eng, s_out, _ = run_once(ScalarEngine, windows)
        snap_as_rows = list(rows_from_snapshot(r["snap"]))
        assert len(s_out) == len(snap_as_rows)
        mismatches = 0
        rows = 0
        dup_rows = 0
        led_s, led_n = {}, {}
        for s_rows, n_rows in zip(s_out, snap_as_rows):
            assert len(s_rows) == len(n_rows)
            for (resp_id, req_id, status, _), (n_resp, n_req, n_st) in \
                    zip(s_rows, n_rows):
                rows += 1
                if req_id is None:
                    req_id = -1
                if (resp_id, req_id, STATUS_CODE[status]) != (n_resp, n_req, n_st):
                    mismatches += 1
                if status == "matched":
                    led_s[resp_id] = req_id
                if n_st == STATUS_CODE["matched"]:
                    led_n[n_resp] = n_req
                if n_st == STATUS_CODE["duplicate"]:
                    dup_rows += 1
        assert mismatches == 0, f"{kind}: {mismatches} rows differ"
        led_diff = set(led_s.items()) ^ set(led_n.items())
        del s_eng, s_out, snap_as_rows, r["snap"], led_s, led_n
        gc.collect()
        sca_times = []
        for _ in range(SCALAR_REPS):
            gc.collect()
            el, recs, eng, _, _ = run_once(ScalarEngine, windows,
                                           keep_results=False)
            sca_times.append(el)
            del eng, recs
        gc.collect()
        r.update(rows=rows, mismatches=mismatches, ledger_diff=len(led_diff),
                 dup_rows=dup_rows, sca_times=sca_times)

    for kind, r in report.items():
        r["nat_med"] = statistics.median(r["nat_times"])
        r["sca_med"] = statistics.median(r["sca_times"])

    # ------------------------------------------------------------- report
    print("\n================ correctness (per-record, same output) ================")
    ok_all = True
    for kind, r in report.items():
        print(f"{kind:12s}: receipts compared, {r['rows']} response rows, "
              f"mismatched receipts={r['mismatches']}, "
              f"dedup-adjusted ledger diff={r['ledger_diff']} "
              f"(duplicate rows echoed={r['dup_rows']})")
        ok_all &= r["mismatches"] == 0 and r["ledger_diff"] == 0

    print("\n================ timing (median, includes marshal+reorder+full read) ==")
    for kind, r in report.items():
        sp = r["sca_med"] / r["nat_med"]
        r["speedup"] = sp
        gate = "PASS" if sp >= SPEEDUP_GATE else "FAIL"
        ok_all &= sp >= SPEEDUP_GATE
        print(f"{kind:12s}: native {r['nat_med']/1e6:9.2f} ms  "
              f"scalar {r['sca_med']/1e6:9.2f} ms  speedup {sp:6.2f}x  [{gate}]")
        print(f"{'':12s}  native all: "
              + " ".join(f"{t/1e6:.1f}" for t in r["nat_times"]))
        print(f"{'':12s}  scalar all: "
              + " ".join(f"{t/1e6:.1f}" for t in r["sca_times"]))

    print("\n================ tail latency (native, per submit) ====================")
    for kind, r in report.items():
        lat = r["nat_lat"]
        print(f"{kind:12s}: p50={pct(lat,.5)/1e3:8.1f} us  "
              f"p95={pct(lat,.95)/1e3:8.1f} us  p99={pct(lat,.99)/1e3:8.1f} us  "
              f"max={lat[-1]/1e3:8.1f} us")

    print("\n================ throughput by window distribution ====================")
    for kind, r in report.items():
        rate = n_records[kind] / (r["nat_med"] / 1e9)
        print(f"{kind:12s}: {n_records[kind]} records/run -> {rate/1e6:6.2f} "
              f"M records/s (native median)")

    print("\n================ memory ===============================================")
    for kind, r in report.items():
        extra = (r["nat_hwm"] - base_hwm) / 1024
        gate = "PASS" if extra <= RSS_LIMIT_MIB else "FAIL"
        ok_all &= extra <= RSS_LIMIT_MIB
        print(f"{kind:12s}: extra peak RSS during native runs = "
              f"{extra:.1f} MiB (limit {RSS_LIMIT_MIB} MiB) [{gate}]")

    print("\n" + ("ALL GATES PASSED" if ok_all else "GATES FAILED"))
    return 0 if ok_all else 1


if __name__ == "__main__":
    raise SystemExit(main())
