"""Pure-Python scalar reconciliation engine (baseline, record-at-a-time).

Semantics (shared contract with the native engine):

Entities
  request : (req_id, channel, ts, reg)    -- 单号 / 通道 / 整数时戳 / 登记次序
  response: (resp_id, channel, ts, reg)   -- 响应号 / 通道 / 时戳 / 登记次序

Matching
  * Requests of a batch enter the pool before that batch's responses run.
  * New responses of a batch are processed ordered by (ts, reg, input index).
  * A response (ch, t) may bind an unused pooled request on the same channel
    with req_ts <= t and t - req_ts <= 5 (gap > 5 stays unmatched, exactly 5 ok).
  * Among candidates: largest req_ts wins; ties broken by smallest reg,
    then smallest req_id.  A request is consumed at most once.
  * The pool persists across batches, so requests near a window boundary can
    still serve later windows.

Idempotent replay / confirmation
  * submit(..., confirm=True) freezes the batch's response records.
  * A resubmitted resp_id found in the confirmed map:
      - identical content  -> row status "duplicate", confirmed pairing echoed;
      - different content  -> row status "conflict", confirmed pairing kept and
                              a human readable reason is attached.
  * A resubmitted resp_id found only in the pending (unconfirmed) map is a
    revision: the previously held request (if any) is released and the response
    is reprocessed, so revisions affect new output only before confirmation.
  * confirm(receipt) freezes a pending batch afterwards.
  * Requests are deduped by req_id: identical re-deliveries are ignored,
    conflicting ones are counted and reported via req_conflicts(receipt).

Query
  * results(receipt) returns one row per submitted response, in the order the
    responses were delivered in that batch:
      (resp_id, req_id | None, status, reason | None)
    status in {"matched", "unmatched", "duplicate", "conflict"}.
"""

from bisect import insort

MATCH_WINDOW = 5

ST_MATCHED = "matched"
ST_UNMATCHED = "unmatched"
ST_DUPLICATE = "duplicate"
ST_CONFLICT = "conflict"


class ScalarEngine:
    def __init__(self):
        # channel -> {ts -> [(reg, req_id), ...] sorted ascending}
        self._pool = {}
        # resp_id -> [ch, ts, reg, matched, m_req_id]
        self._confirmed = {}
        # resp_id -> [ch, ts, reg, matched, m_req_id, m_req_ts, m_req_reg, owner_receipt]
        self._pending = {}
        # req_id -> (ch, ts, reg)
        self._reqs = {}
        # receipts, 1-based (index 0 unused)
        self._receipts = [None]
        self.counters = {
            "matched": 0,
            "unmatched": 0,
            "duplicate": 0,
            "conflict": 0,
            "req_duplicate": 0,
            "req_conflict": 0,
        }

    # ------------------------------------------------------------------ pool
    def _pool_insert(self, ch, ts, reg, req_id):
        buckets = self._pool.get(ch)
        if buckets is None:
            buckets = self._pool[ch] = {}
        lst = buckets.get(ts)
        if lst is None:
            buckets[ts] = [(reg, req_id)]
        else:
            insort(lst, (reg, req_id))

    def _pool_match(self, ch, t):
        """Best unused request on channel ch with ts in [t-5, t]."""
        buckets = self._pool.get(ch)
        if not buckets:
            return None
        for ts in range(t, t - (MATCH_WINDOW + 1), -1):
            lst = buckets.get(ts)
            if lst:
                reg, req_id = lst.pop(0)
                if not lst:
                    del buckets[ts]
                return req_id, ts, reg
        return None

    # ---------------------------------------------------------------- submit
    def submit(self, requests, responses, confirm=True):
        req_ids, req_chs, req_tss, req_regs = (list(c) for c in requests)
        resp_ids, resp_chs, resp_tss, resp_regs = (list(c) for c in responses)
        if not (len(req_ids) == len(req_chs) == len(req_tss) == len(req_regs)):
            raise ValueError("request columns have different lengths")
        if not (len(resp_ids) == len(resp_chs) == len(resp_tss) == len(resp_regs)):
            raise ValueError("response columns have different lengths")

        receipt_id = len(self._receipts)

        # 1) requests enter the pool (dedup by req_id)
        req_conflicts = []
        for rid, c, t, g in zip(req_ids, req_chs, req_tss, req_regs):
            old = self._reqs.get(rid)
            if old is None:
                self._reqs[rid] = (c, t, g)
                self._pool_insert(c, t, g, rid)
            elif old == (c, t, g):
                self.counters["req_duplicate"] += 1
            else:
                self.counters["req_conflict"] += 1
                req_conflicts.append(
                    (rid,
                     "request id %d already registered ch=%d ts=%d reg=%d; "
                     "ignored resubmission ch=%d ts=%d reg=%d"
                     % (rid, old[0], old[1], old[2], c, t, g)))

        # 2) classify responses in delivery order
        n = len(resp_ids)
        rows = [None] * n
        news = []            # [resp_id, ch, ts, reg, in_idx]
        newmap = {}          # resp_id -> index into news
        for i in range(n):
            pid = resp_ids[i]
            c, t, g = resp_chs[i], resp_tss[i], resp_regs[i]

            rec = self._pending.pop(pid, None)
            if rec is not None:
                # revision of an unconfirmed response: release held request
                if rec[3]:
                    self._pool_insert(rec[0], rec[5], rec[6], rec[4])
                    self.counters["matched"] -= 1
                else:
                    self.counters["unmatched"] -= 1

            rec = self._confirmed.get(pid)
            if rec is not None:
                if rec[0] == c and rec[1] == t and rec[2] == g:
                    rows[i] = (pid, rec[4] if rec[3] else None, ST_DUPLICATE, None)
                    self.counters["duplicate"] += 1
                else:
                    reason = ("confirmed pairing kept for resp %d "
                              "(ch=%d ts=%d reg=%d); conflicting resubmission "
                              "ch=%d ts=%d reg=%d rejected"
                              % (pid, rec[0], rec[1], rec[2], c, t, g))
                    rows[i] = (pid, rec[4] if rec[3] else None, ST_CONFLICT, reason)
                    self.counters["conflict"] += 1
                continue

            j = newmap.get(pid)
            if j is not None:
                e = news[j]
                if not (e[1] == c and e[2] == t and e[3] == g):
                    e[1], e[2], e[3] = c, t, g   # revision inside unconfirmed batch
                rows[i] = ["alias", j]
                self.counters["duplicate"] += 1
                continue

            newmap[pid] = len(news)
            news.append([pid, c, t, g, i])
            rows[i] = ["home", len(news) - 1]

        # 3) process new responses ordered by (ts, reg, input index)
        target = self._confirmed if confirm else self._pending
        for j in sorted(range(len(news)),
                        key=lambda k: (news[k][2], news[k][3], news[k][4])):
            e = news[j]
            m = self._pool_match(e[1], e[2])
            if m is None:
                rows[e[4]] = (e[0], None, ST_UNMATCHED, None)
                rec = [e[1], e[2], e[3], 0, -1, 0, 0, receipt_id]
                self.counters["unmatched"] += 1
            else:
                req_id, rts, rreg = m
                rows[e[4]] = (e[0], req_id, ST_MATCHED, None)
                rec = [e[1], e[2], e[3], 1, req_id, rts, rreg, receipt_id]
                self.counters["matched"] += 1
            target[e[0]] = rec

        # 4) resolve aliases (re-deliveries inside the same batch)
        for i in range(n):
            r = rows[i]
            if type(r) is list and r[0] == "alias":
                home = rows[news[r[1]][4]]
                rows[i] = (resp_ids[i], home[1], ST_DUPLICATE, None)

        self._receipts.append({
            "rows": rows,
            "confirmed": confirm,
            "pend": [e[0] for e in news] if not confirm else [],
            "req_conflicts": req_conflicts,
        })
        return receipt_id

    # ----------------------------------------------------------------- query
    def confirm(self, receipt):
        rc = self._receipts[receipt]
        if rc["confirmed"]:
            return
        rc["confirmed"] = True
        for pid in rc["pend"]:
            rec = self._pending.get(pid)
            if rec is not None and rec[7] == receipt:
                self._confirmed[pid] = rec[:5]
                del self._pending[pid]
        rc["pend"] = []

    def results(self, receipt):
        return list(self._receipts[receipt]["rows"])

    def req_conflicts(self, receipt):
        return list(self._receipts[receipt]["req_conflicts"])

    def stats(self):
        s = dict(self.counters)
        s["pool_size"] = sum(len(v) for b in self._pool.values() for v in b.values())
        s["pending"] = len(self._pending)
        s["confirmed"] = len(self._confirmed)
        s["receipts"] = len(self._receipts) - 1
        return s
