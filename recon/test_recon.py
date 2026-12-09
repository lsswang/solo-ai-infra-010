"""Unit + randomized differential tests: native engine vs scalar baseline."""
import random
import sys

import recon_native
from recon_scalar import ScalarEngine

ENGINES = [ScalarEngine, recon_native.Engine]


def run_both(batches, check_pool=True):
    """Feed identical batch streams to both engines, compare every receipt."""
    outs = []
    for Eng in ENGINES:
        e = Eng()
        receipts = []
        for batch in batches:
            confirm = batch[2] if len(batch) > 2 else True
            receipts.append(e.submit(batch[0], batch[1], confirm=confirm))
        outs.append((e, receipts))
    (se, sr), (ne, nr) = outs
    for a, b in zip(sr, nr):
        sa, na = se.results(a), ne.results(b)
        assert sa == na, f"receipt {a}:\nscalar={sa}\nnative={na}"
        assert se.req_conflicts(a) == ne.req_conflicts(b)
    if check_pool:
        assert se.stats() == ne.stats(), (se.stats(), ne.stats())
    return se, ne, sr, nr


def cols(rows):
    ids, chs, tss, regs = zip(*rows) if rows else ((), (), (), ())
    return list(ids), list(chs), list(tss), list(regs)


# ---------------------------------------------------------------- unit cases
def test_gap_boundary():
    # gap exactly 5 matches, 6 does not
    reqs = cols([(1, 0, 10, 0), (2, 0, 20, 1)])
    resps = cols([(100, 0, 15, 0), (101, 0, 26, 1)])
    se, ne, sr, nr = run_both([(reqs, resps)])
    assert se.results(sr[0]) == [(100, 1, "matched", None),
                                 (101, None, "unmatched", None)]


def test_most_recent_and_reg_tiebreak():
    # requests ts 3 and 9; response ts 10 -> picks ts 9
    reqs = cols([(1, 0, 3, 0), (2, 0, 9, 1)])
    resps = cols([(100, 0, 10, 0)])
    se, ne, sr, nr = run_both([(reqs, resps)])
    assert se.results(sr[0])[0][1] == 2
    # same-ts tie -> earliest registration order wins
    reqs = cols([(1, 0, 9, 5), (2, 0, 9, 2), (3, 0, 9, 7)])
    resps = cols([(100, 0, 10, 0)])
    se, ne, sr, nr = run_both([(reqs, resps)])
    assert se.results(sr[0])[0][1] == 2


def test_request_single_use():
    reqs = cols([(1, 0, 10, 0)])
    resps = cols([(100, 0, 10, 0), (101, 0, 10, 1)])
    se, ne, sr, nr = run_both([(reqs, resps)])
    rows = se.results(sr[0])
    assert rows[0][:3] == (100, 1, "matched")
    assert rows[1][:3] == (101, None, "unmatched")


def test_unsorted_input_processed_by_ts_reg():
    # response A (ts=10) listed before response B (ts=8); single request ts=8.
    # B is processed first (lower ts) and takes the request.
    reqs = cols([(1, 0, 8, 0)])
    resps = cols([(100, 0, 10, 0), (101, 0, 8, 1)])
    se, ne, sr, nr = run_both([(reqs, resps)])
    rows = se.results(sr[0])
    assert rows[0][:3] == (100, None, "unmatched")
    assert rows[1][:3] == (101, 1, "matched")


def test_empty_window():
    se, ne, sr, nr = run_both([
        (cols([]), cols([])),
        (cols([(1, 0, 5, 0)]), cols([])),
        (cols([]), cols([(100, 0, 6, 0)])),
    ])
    assert se.results(sr[2])[0][:3] == (100, 1, "matched")


def test_cross_window_boundary():
    # request arrives in window 1, response only in window 3
    se, ne, sr, nr = run_both([
        (cols([(1, 0, 100, 0)]), cols([])),
        (cols([]), cols([(100, 0, 200, 0)])),          # gap 100 -> unmatched
        (cols([]), cols([(101, 0, 105, 0)])),          # gap 5 -> matched
    ])
    assert se.results(sr[1])[0][2] == "unmatched"
    assert se.results(sr[2])[0][:3] == (101, 1, "matched")


def test_confirmed_duplicate_replay():
    reqs = cols([(1, 0, 10, 0)])
    resps = cols([(100, 0, 12, 0)])
    se, ne, sr, nr = run_both([(reqs, resps), (reqs, resps)])
    first, second = se.results(sr[0]), se.results(sr[1])
    assert first[0][:3] == (100, 1, "matched")
    assert second[0][:3] == (100, 1, "duplicate")     # same pairing echoed
    assert se.stats()["matched"] == 1                  # not double counted
    assert se.stats()["req_duplicate"] == 1
    # query-back by the same receipt returns the same rows repeatedly
    assert se.results(sr[0]) == first == se.results(sr[0])
    assert ne.results(nr[0]) == first


def test_confirmed_conflict_keeps_original():
    b1 = (cols([(1, 0, 10, 0)]), cols([(100, 0, 12, 0)]))
    b2 = (cols([]), cols([(100, 0, 13, 0)]))           # same resp id, new ts
    se, ne, sr, nr = run_both([b1, b2])
    row = se.results(sr[1])[0]
    assert row[0] == 100 and row[1] == 1 and row[2] == "conflict"
    assert "confirmed pairing kept" in row[3]
    assert se.stats()["conflict"] == 1


def test_unconfirmed_revision_changes_output():
    reqs = cols([(1, 0, 10, 0), (2, 0, 20, 1)])
    b1 = (reqs, cols([(100, 0, 12, 0)]), False)        # pending: matches req 1
    b2 = (cols([]), cols([(100, 0, 22, 0)]), False)    # revision: matches req 2
    se, ne, sr, nr = run_both([b1, b2])
    assert se.results(sr[0])[0][1] == 1
    assert se.results(sr[1])[0][1] == 2                # revised output
    st = se.stats()
    assert st["matched"] == 1 and st["pending"] == 1
    # confirm freezes it; a later revision is rejected as conflict
    for e, r in ((se, sr[1]), (ne, nr[1])):
        e.confirm(r)
    b3 = (cols([]), cols([(100, 0, 25, 0)]))
    r3s, r3n = se.submit(*b3), ne.submit(*b3)
    assert se.results(r3s) == ne.results(r3n)
    assert se.results(r3s)[0][2] == "conflict"
    assert se.results(r3s)[0][1] == 2                  # frozen pairing kept


def test_dense_same_time_duplicates():
    # 3 requests identical (ch, ts); 2 responses same ts -> regs 0,1 consumed
    reqs = cols([(1, 0, 50, 0), (2, 0, 50, 1), (3, 0, 50, 2)])
    resps = cols([(100, 0, 50, 0), (101, 0, 50, 1)])
    se, ne, sr, nr = run_both([(reqs, resps)])
    rows = se.results(sr[0])
    assert [r[1] for r in rows] == [1, 2]
    assert se.stats()["pool_size"] == 1


def test_channel_isolation():
    reqs = cols([(1, 0, 10, 0)])
    resps = cols([(100, 1, 10, 0)])                    # different channel
    se, ne, sr, nr = run_both([(reqs, resps)])
    assert se.results(sr[0])[0][2] == "unmatched"


def test_request_conflict_recorded():
    b1 = (cols([(1, 0, 10, 0)]), cols([]))
    b2 = (cols([(1, 0, 99, 0)]), cols([(100, 0, 12, 0)]))
    se, ne, sr, nr = run_both([b1, b2])
    assert se.stats()["req_conflict"] == 1
    rc = se.req_conflicts(sr[1])
    assert len(rc) == 1 and rc[0][0] == 1 and "already registered" in rc[0][1]
    # original request content still in effect
    assert se.results(sr[1])[0][:3] == (100, 1, "matched")


def test_in_batch_duplicate_response():
    reqs = cols([(1, 0, 10, 0)])
    resps = cols([(100, 0, 12, 0), (100, 0, 12, 0)])   # same resp twice, one batch
    se, ne, sr, nr = run_both([(reqs, resps)])
    rows = se.results(sr[0])
    assert rows[0][:3] == (100, 1, "matched")
    assert rows[1][:3] == (100, 1, "duplicate")


# ------------------------------------------------------- randomized fuzzing
def gen_stream(rng, n_pairs=4000, nch=8, nwin=6, strided=False, replay=True):
    reqs, resps = [], []
    t = 0
    reg = 0
    for i in range(n_pairs):
        if rng.random() < 0.4:
            t += rng.randint(0, 3)
        ch = rng.randrange(nch)
        reqs.append((i, ch, t + rng.choice([0, 0, 0, 1, 2]), reg)); reg += 1
        delta = rng.choice([0, 1, 2, 3, 4, 5, 5, 6, 7, 12])
        resps.append((1000 + i, ch, t + delta, reg)); reg += 1
    size = n_pairs // nwin
    idx = list(range(n_pairs))
    windows = []
    for w in range(nwin):
        sel = idx[w * size:(w + 1) * size] if not strided else idx[w::nwin]
        windows.append((cols([reqs[k] for k in sel]), cols([resps[k] for k in sel])))
    if replay:
        # interleaved replay: splice confirmed responses into a later window,
        # then resend two whole windows verbatim
        extra_r = [resps[rng.randrange(n_pairs)] for _ in range(50)]
        windows.append((cols([]), cols(extra_r)))
        windows.append(windows[1])
        windows.append(windows[0])
    return windows


def test_randomized_differential():
    for seed in range(6):
        rng = random.Random(seed)
        for strided in (False, True):
            windows = gen_stream(rng, strided=strided)
            se, ne, sr, nr = run_both(windows)
            # ledger comparison after dedup: distinct matched resp->req pairs
            for e, receipts in ((se, sr), (ne, nr)):
                ledger = {}
                for r in receipts:
                    for resp_id, req_id, status, _ in e.results(r):
                        if status == "matched":
                            ledger[resp_id] = req_id
                if e is se:
                    led_s = ledger
                else:
                    led_n = ledger
            assert led_s == led_n


if __name__ == "__main__":
    fns = [v for k, v in sorted(globals().items()) if k.startswith("test_")]
    for fn in fns:
        fn()
        print(f"ok {fn.__name__}")
    print(f"{len(fns)} tests passed")
