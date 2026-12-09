/* recon_native.c -- native reconciliation engine (CPython extension).
 *
 * Mirrors recon_scalar.ScalarEngine semantics exactly:
 *   response (ch, t) binds an unused pooled request on the same channel with
 *   req_ts in [t-5, t]; best = largest req_ts, tie = smallest reg, then
 *   smallest req_id.  Requests are consumed once.  The pool persists across
 *   batches.  Confirmed batches are idempotent under replay; conflicting
 *   resubmissions keep the confirmed pairing and report a reason; revisions
 *   of unconfirmed (pending) responses release the held request and are
 *   reprocessed.
 *
 * Per channel the pool is an open-addressing hash map ts -> sorted vector of
 * (reg, req_id), so a match probes at most 6 buckets.  Confirmed responses
 * are stored in a compact map (48 B/slot); the full release info is kept
 * only while a response is still pending (unconfirmed).
 */
#define PY_SSIZE_T_CLEAN
#include <Python.h>
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <stdarg.h>

#define MATCH_WINDOW 5

enum { ST_MATCHED = 0, ST_UNMATCHED = 1, ST_DUPLICATE = 2, ST_CONFLICT = 3,
       ST_HOME = -2, ST_ALIAS = -3 };

/* ------------------------------------------------------------------ utils */
static unsigned long long hash_ll(long long x)
{
    unsigned long long z = (unsigned long long)x;
    z ^= z >> 30; z *= 0xbf58476d1ce4e5b9ULL;
    z ^= z >> 27; z *= 0x94d049bb133111ebULL;
    z ^= z >> 31;
    return z;
}

static char *fmt_reason(const char *fmt, ...)
{
    char buf[256];
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(buf, sizeof(buf), fmt, ap);
    va_end(ap);
    return strdup(buf);
}

/* ---------------------------------------------------- request pool bucket */
typedef struct { long long reg, req_id; } REnt;

typedef struct {
    long long key;   /* ts */
    REnt *v;
    int n, cap;
} BSlot;

typedef struct {
    BSlot *s;
    unsigned char *st;   /* 0 empty, 1 filled, 2 tomb */
    long long cap;       /* power of two */
    long long count, tombs;
} TsMap;

static void tsmap_init(TsMap *m) { memset(m, 0, sizeof(*m)); }

static void tsmap_free(TsMap *m)
{
    if (m->s) {
        for (long long i = 0; i < m->cap; i++)
            if (m->st[i] == 1) free(m->s[i].v);
        free(m->s);
        free(m->st);
    }
    tsmap_init(m);
}

static BSlot *tsmap_find(TsMap *m, long long key)
{
    if (!m->cap) return NULL;
    unsigned long long mask = (unsigned long long)m->cap - 1;
    unsigned long long i = hash_ll(key) & mask;
    for (;;) {
        if (m->st[i] == 0) return NULL;
        if (m->st[i] == 1 && m->s[i].key == key) return &m->s[i];
        i = (i + 1) & mask;
    }
}

static void tsmap_rehash(TsMap *m, long long newcap)
{
    BSlot *old = m->s;
    unsigned char *oldst = m->st;
    long long oldcap = m->cap;
    m->s = (BSlot *)calloc((size_t)newcap, sizeof(BSlot));
    m->st = (unsigned char *)calloc((size_t)newcap, 1);
    m->cap = newcap;
    m->count = 0;
    m->tombs = 0;
    unsigned long long mask = (unsigned long long)newcap - 1;
    for (long long i = 0; i < oldcap; i++) {
        if (oldst[i] == 1) {
            unsigned long long j = hash_ll(old[i].key) & mask;
            while (m->st[j] == 1) j = (j + 1) & mask;
            m->s[j] = old[i];
            m->st[j] = 1;
            m->count++;
        }
    }
    free(old);
    free(oldst);
}

/* get or create slot for key */
static BSlot *tsmap_get(TsMap *m, long long key)
{
    if (m->cap == 0) tsmap_rehash(m, 16);
    if ((m->count + m->tombs + 1) * 2 > m->cap) tsmap_rehash(m, m->cap * 2);
    unsigned long long mask = (unsigned long long)m->cap - 1;
    unsigned long long i = hash_ll(key) & mask;
    long long first_tomb = -1;
    for (;;) {
        if (m->st[i] == 0) {
            long long t = first_tomb >= 0 ? first_tomb : (long long)i;
            m->st[t] = 1;
            m->s[t].key = key;
            m->s[t].v = NULL; m->s[t].n = 0; m->s[t].cap = 0;
            m->count++;
            if (first_tomb >= 0) m->tombs--;
            return &m->s[t];
        }
        if (m->st[i] == 1 && m->s[i].key == key) return &m->s[i];
        if (m->st[i] == 2 && first_tomb < 0) first_tomb = (long long)i;
        i = (i + 1) & mask;
    }
}

static void tsmap_drop(TsMap *m, BSlot *b)
{
    free(b->v);
    b->v = NULL; b->n = 0; b->cap = 0;
    m->st[(size_t)(b - m->s)] = 2;
    m->count--;
    m->tombs++;
}

/* insert (reg, req_id) keeping bucket sorted by (reg, req_id) ascending */
static void bucket_insert(BSlot *b, long long reg, long long req_id)
{
    if (b->n == b->cap) {
        b->cap = b->cap ? b->cap * 2 : 1;
        b->v = (REnt *)realloc(b->v, (size_t)b->cap * sizeof(REnt));
    }
    int lo = 0, hi = b->n;
    while (lo < hi) {
        int mid = (lo + hi) >> 1;
        if (b->v[mid].reg < reg || (b->v[mid].reg == reg && b->v[mid].req_id < req_id))
            lo = mid + 1;
        else
            hi = mid;
    }
    memmove(b->v + lo + 1, b->v + lo, (size_t)(b->n - lo) * sizeof(REnt));
    b->v[lo].reg = reg;
    b->v[lo].req_id = req_id;
    b->n++;
}

/* ------------------------------------- confirmed responses (compact map) */
typedef struct {
    long long key;           /* resp_id */
    long long ts, reg;       /* response content */
    long long m_req_id;      /* valid when matched */
    int ch;                  /* response channel */
    int matched;
} CRec;

typedef struct {
    CRec *s;
    unsigned char *st;
    long long cap, count;
} CMap;

static void cmap_init(CMap *m) { memset(m, 0, sizeof(*m)); }
static void cmap_free(CMap *m) { free(m->s); free(m->st); cmap_init(m); }

static CRec *cmap_find(CMap *m, long long key)
{
    if (!m->cap) return NULL;
    unsigned long long i = hash_ll(key) % (unsigned long long)m->cap;
    for (;;) {
        if (m->st[i] == 0) return NULL;
        if (m->st[i] == 1 && m->s[i].key == key) return &m->s[i];
        i = (i + 1) % (unsigned long long)m->cap;
    }
}

static CRec *cmap_get(CMap *m, long long key)
{
    if (m->cap == 0) {
        m->cap = 64;
        m->s = (CRec *)calloc((size_t)m->cap, sizeof(CRec));
        m->st = (unsigned char *)calloc((size_t)m->cap, 1);
    }
    if ((m->count + 1) * 10 > m->cap * 7) {          /* 0.7 load, 1.5x growth */
        CRec *old = m->s;
        unsigned char *oldst = m->st;
        long long oldcap = m->cap;
        m->cap += m->cap / 2;
        m->s = (CRec *)calloc((size_t)m->cap, sizeof(CRec));
        m->st = (unsigned char *)calloc((size_t)m->cap, 1);
        m->count = 0;
        for (long long i = 0; i < oldcap; i++) {
            if (oldst[i] == 1) {
                unsigned long long j = hash_ll(old[i].key) %
                                       (unsigned long long)m->cap;
                while (m->st[j] == 1) j = (j + 1) % (unsigned long long)m->cap;
                m->s[j] = old[i];
                m->st[j] = 1;
                m->count++;
            }
        }
        free(old);
        free(oldst);
    }
    unsigned long long i = hash_ll(key) % (unsigned long long)m->cap;
    for (;;) {
        if (m->st[i] == 0) {
            m->st[i] = 1;
            m->s[i].key = key;
            m->count++;
            return &m->s[i];
        }
        if (m->st[i] == 1 && m->s[i].key == key) return &m->s[i];
        i = (i + 1) % (unsigned long long)m->cap;
    }
}

/* --------------------------------------- pending responses (full record) */
typedef struct {
    long long ch, ts, reg;                     /* response content */
    int matched;
    long long m_req_id, m_req_ts, m_req_reg;   /* held request (release info) */
    long long owner;                           /* owning receipt id */
} PRec;

typedef struct { long long key; PRec rec; } PSlot;

typedef struct {
    PSlot *s;
    unsigned char *st;
    long long cap, count, tombs;
} PMap;

static void pmap_init(PMap *m) { memset(m, 0, sizeof(*m)); }
static void pmap_free(PMap *m) { free(m->s); free(m->st); pmap_init(m); }

static PSlot *pmap_find(PMap *m, long long key)
{
    if (!m->cap) return NULL;
    unsigned long long mask = (unsigned long long)m->cap - 1;
    unsigned long long i = hash_ll(key) & mask;
    for (;;) {
        if (m->st[i] == 0) return NULL;
        if (m->st[i] == 1 && m->s[i].key == key) return &m->s[i];
        i = (i + 1) & mask;
    }
}

static void pmap_rehash(PMap *m, long long newcap)
{
    PSlot *old = m->s;
    unsigned char *oldst = m->st;
    long long oldcap = m->cap;
    m->s = (PSlot *)calloc((size_t)newcap, sizeof(PSlot));
    m->st = (unsigned char *)calloc((size_t)newcap, 1);
    m->cap = newcap;
    m->count = 0;
    m->tombs = 0;
    unsigned long long mask = (unsigned long long)newcap - 1;
    for (long long i = 0; i < oldcap; i++) {
        if (oldst[i] == 1) {
            unsigned long long j = hash_ll(old[i].key) & mask;
            while (m->st[j] == 1) j = (j + 1) & mask;
            m->s[j] = old[i];
            m->st[j] = 1;
            m->count++;
        }
    }
    free(old);
    free(oldst);
}

static PSlot *pmap_get(PMap *m, long long key)
{
    if (m->cap == 0) pmap_rehash(m, 64);
    if ((m->count + m->tombs + 1) * 2 > m->cap) pmap_rehash(m, m->cap * 2);
    unsigned long long mask = (unsigned long long)m->cap - 1;
    unsigned long long i = hash_ll(key) & mask;
    long long first_tomb = -1;
    for (;;) {
        if (m->st[i] == 0) {
            long long t = first_tomb >= 0 ? first_tomb : (long long)i;
            m->st[t] = 1;
            m->s[t].key = key;
            m->count++;
            if (first_tomb >= 0) m->tombs--;
            return &m->s[t];
        }
        if (m->st[i] == 1 && m->s[i].key == key) return &m->s[i];
        if (m->st[i] == 2 && first_tomb < 0) first_tomb = (long long)i;
        i = (i + 1) & mask;
    }
}

static void pmap_drop(PMap *m, PSlot *b)
{
    m->st[(size_t)(b - m->s)] = 2;
    m->count--;
    m->tombs++;
}

/* ------------------------- request dedup map: req_id -> (ch, ts, reg) ---- */
typedef struct { long long key, ch, ts, reg; } QSlot;

typedef struct {
    QSlot *s;
    unsigned char *st;
    long long cap, count;
} QMap;

static void qmap_init(QMap *m) { memset(m, 0, sizeof(*m)); }
static void qmap_free(QMap *m) { free(m->s); free(m->st); qmap_init(m); }

static QSlot *qmap_get(QMap *m, long long key, int *fresh)
{
    if (m->cap == 0) {
        m->cap = 64;
        m->s = (QSlot *)calloc((size_t)m->cap, sizeof(QSlot));
        m->st = (unsigned char *)calloc((size_t)m->cap, 1);
    }
    if ((m->count + 1) * 10 > m->cap * 7) {          /* 0.7 load, 1.5x growth */
        QSlot *old = m->s;
        unsigned char *oldst = m->st;
        long long oldcap = m->cap;
        m->cap += m->cap / 2;
        m->s = (QSlot *)calloc((size_t)m->cap, sizeof(QSlot));
        m->st = (unsigned char *)calloc((size_t)m->cap, 1);
        m->count = 0;
        for (long long i = 0; i < oldcap; i++) {
            if (oldst[i] == 1) {
                unsigned long long j = hash_ll(old[i].key) %
                                       (unsigned long long)m->cap;
                while (m->st[j] == 1) j = (j + 1) % (unsigned long long)m->cap;
                m->s[j] = old[i];
                m->st[j] = 1;
                m->count++;
            }
        }
        free(old);
        free(oldst);
    }
    unsigned long long i = hash_ll(key) % (unsigned long long)m->cap;
    for (;;) {
        if (m->st[i] == 0) {
            m->st[i] = 1;
            m->s[i].key = key;
            m->count++;
            *fresh = 1;
            return &m->s[i];
        }
        if (m->st[i] == 1 && m->s[i].key == key) {
            *fresh = 0;
            return &m->s[i];
        }
        i = (i + 1) % (unsigned long long)m->cap;
    }
}

/* batch-local map: resp_id -> index into news */
typedef struct { long long key; long long idx; } MSlot;

/* ------------------------------------------------------------------ rows */
typedef struct {
    long long resp_id, req_id;
    int has_req;
    int status;        /* ST_* */
    char *reason;      /* owned, may be NULL */
} Row;

typedef struct {
    Row *rows;
    long long nrows;
    int confirmed;
    long long *pend;       /* resp ids this receipt owns in the pending map */
    long long npend;
    Row *rrows;            /* request conflicts: resp_id field holds req_id */
    long long nrrows;
} Receipt;

static void receipt_free(Receipt *r)
{
    for (long long i = 0; i < r->nrows; i++) free(r->rows[i].reason);
    for (long long i = 0; i < r->nrrows; i++) free(r->rrows[i].reason);
    free(r->rows);
    free(r->pend);
    free(r->rrows);
}

/* ----------------------------------------------------------------- engine */
typedef struct {
    PyObject_HEAD
    TsMap *chans;
    long long nch, chcap;
    CMap confirmed;
    PMap pending;
    QMap reqs;
    Receipt *rc;
    long long nrc, rccap;    /* receipts are 1-based; rc[0] unused */
    long long c_matched, c_unmatched, c_dup, c_conflict, c_reqdup, c_reqconf;
} Eng;

static PyObject *g_st_matched, *g_st_unmatched, *g_st_duplicate, *g_st_conflict;

static int eng_ensure_channel(Eng *e, long long ch)
{
    if (ch < 0 || ch >= (1LL << 24)) {
        PyErr_SetString(PyExc_ValueError, "channel out of supported range [0, 2^24)");
        return -1;
    }
    if (ch >= e->chcap) {
        long long ncap = e->chcap ? e->chcap : 64;
        while (ch >= ncap) ncap *= 2;
        TsMap *nm = (TsMap *)realloc(e->chans, (size_t)ncap * sizeof(TsMap));
        if (!nm) { PyErr_NoMemory(); return -1; }
        for (long long i = e->chcap; i < ncap; i++) tsmap_init(&nm[i]);
        e->chans = nm;
        e->chcap = ncap;
    }
    if (ch >= e->nch) e->nch = ch + 1;
    return 0;
}

static void pool_insert(Eng *e, long long ch, long long ts, long long reg,
                        long long req_id)
{
    BSlot *b = tsmap_get(&e->chans[ch], ts);
    bucket_insert(b, reg, req_id);
}

/* best unused request on channel ch with ts in [t-5, t]; 1 if found */
static int pool_match(Eng *e, long long ch, long long t,
                      long long *req_id, long long *rts, long long *rreg)
{
    if (ch >= e->nch) return 0;
    TsMap *m = &e->chans[ch];
    for (long long ts = t; ts >= t - MATCH_WINDOW; ts--) {
        BSlot *b = tsmap_find(m, ts);
        if (b && b->n > 0) {
            *req_id = b->v[0].req_id;
            *rts = ts;
            *rreg = b->v[0].reg;
            b->n--;
            if (b->n == 0) {
                tsmap_drop(m, b);
            } else {
                memmove(b->v, b->v + 1, (size_t)b->n * sizeof(REnt));
            }
            return 1;
        }
    }
    return 0;
}

static void Eng_dealloc(Eng *e)
{
    for (long long i = 0; i < e->nch; i++) tsmap_free(&e->chans[i]);
    free(e->chans);
    cmap_free(&e->confirmed);
    pmap_free(&e->pending);
    qmap_free(&e->reqs);
    for (long long i = 0; i < e->nrc; i++) receipt_free(&e->rc[i]);
    free(e->rc);
    Py_TYPE(e)->tp_free((PyObject *)e);
}

static PyObject *Eng_new(PyTypeObject *t, PyObject *a, PyObject *k)
{
    Eng *e = (Eng *)t->tp_alloc(t, 0);
    if (!e) return NULL;
    e->chans = NULL; e->nch = 0; e->chcap = 0;
    cmap_init(&e->confirmed);
    pmap_init(&e->pending);
    qmap_init(&e->reqs);
    e->rc = (Receipt *)calloc(1, sizeof(Receipt));   /* receipt 0 unused */
    e->nrc = 1;
    e->rccap = 1;
    e->c_matched = e->c_unmatched = e->c_dup = 0;
    e->c_conflict = e->c_reqdup = e->c_reqconf = 0;
    return (PyObject *)e;
}

/* ------------------------------------------------------------- submit ---- */
typedef struct {
    long long resp_id, ch, ts, reg, in_idx;
} NewE;

static NewE *g_sort_news;
static int cmp_ord(const void *pa, const void *pb, void *ctx)
{
    (void)ctx;
    long long a = *(const long long *)pa, b = *(const long long *)pb;
    const NewE *ea = &g_sort_news[a], *eb = &g_sort_news[b];
    if (ea->ts != eb->ts) return ea->ts < eb->ts ? -1 : 1;
    if (ea->reg != eb->reg) return ea->reg < eb->reg ? -1 : 1;
    if (ea->in_idx != eb->in_idx) return ea->in_idx < eb->in_idx ? -1 : 1;
    return 0;
}

/* convert a column (sequence of ints) into a fresh long long array */
static long long *col_to_ll(PyObject *col, Py_ssize_t *n_out)
{
    PyObject *fast = PySequence_Fast(col, "column must be a sequence");
    if (!fast) return NULL;
    Py_ssize_t n = PySequence_Fast_GET_SIZE(fast);
    long long *a = (long long *)malloc((size_t)(n ? n : 1) * sizeof(long long));
    if (!a) { Py_DECREF(fast); PyErr_NoMemory(); return NULL; }
    PyObject **items = PySequence_Fast_ITEMS(fast);
    for (Py_ssize_t i = 0; i < n; i++) {
        long long v = PyLong_AsLongLong(items[i]);
        if (v == -1 && PyErr_Occurred()) {
            free(a);
            Py_DECREF(fast);
            return NULL;
        }
        a[i] = v;
    }
    Py_DECREF(fast);
    *n_out = n;
    return a;
}

static int unpack_cols(PyObject *cols, long long **ids, long long **chs,
                       long long **tss, long long **regs, Py_ssize_t *n,
                       const char *what)
{
    PyObject *fast = PySequence_Fast(cols, "columns must be a 4-sequence");
    if (!fast) return -1;
    if (PySequence_Fast_GET_SIZE(fast) != 4) {
        Py_DECREF(fast);
        PyErr_Format(PyExc_ValueError, "%s must be a 4-tuple of columns "
                     "(ids, channels, timestamps, regs)", what);
        return -1;
    }
    PyObject **c = PySequence_Fast_ITEMS(fast);
    Py_ssize_t n0 = 0, n1 = 0, n2 = 0, n3 = 0;
    *ids = col_to_ll(c[0], &n0);
    *chs = col_to_ll(c[1], &n1);
    *tss = col_to_ll(c[2], &n2);
    *regs = col_to_ll(c[3], &n3);
    Py_DECREF(fast);
    if (!*ids || !*chs || !*tss || !*regs) goto fail;
    if (n0 != n1 || n0 != n2 || n0 != n3) {
        PyErr_Format(PyExc_ValueError, "%s columns have different lengths", what);
        goto fail;
    }
    *n = n0;
    return 0;
fail:
    free(*ids); free(*chs); free(*tss); free(*regs);
    *ids = *chs = *tss = *regs = NULL;
    return -1;
}

static PyObject *Eng_submit(Eng *e, PyObject *args, PyObject *kwargs)
{
    static char *kwlist[] = {"requests", "responses", "confirm", NULL};
    PyObject *reqs_obj, *resps_obj;
    int confirm = 1;
    if (!PyArg_ParseTupleAndKeywords(args, kwargs, "OO|p:submit", kwlist,
                                     &reqs_obj, &resps_obj, &confirm))
        return NULL;

    long long *rq_id = NULL, *rq_ch = NULL, *rq_ts = NULL, *rq_reg = NULL;
    long long *rp_id = NULL, *rp_ch = NULL, *rp_ts = NULL, *rp_reg = NULL;
    Py_ssize_t nq = 0, np = 0;
    if (unpack_cols(reqs_obj, &rq_id, &rq_ch, &rq_ts, &rq_reg, &nq, "requests") < 0)
        return NULL;
    if (unpack_cols(resps_obj, &rp_id, &rp_ch, &rp_ts, &rp_reg, &np, "responses") < 0) {
        free(rq_id); free(rq_ch); free(rq_ts); free(rq_reg);
        return NULL;
    }

    long long receipt_id = e->nrc;
    Row *rows = NULL, *rrows = NULL;
    NewE *news = NULL;
    long long *ord = NULL, *pend = NULL;
    MSlot *bmap = NULL;
    unsigned char *bst = NULL;
    long long nrrows = 0, rrcap = 0, nnews = 0, ncap = 0;

    rows = (Row *)calloc((size_t)(np ? np : 1), sizeof(Row));
    if (!rows) { PyErr_NoMemory(); goto fail; }

    /* 1) requests enter the pool (dedup by req_id) */
    for (Py_ssize_t i = 0; i < nq; i++) {
        int fresh = 0;
        QSlot *q;
        if (eng_ensure_channel(e, rq_ch[i]) < 0) goto fail;
        q = qmap_get(&e->reqs, rq_id[i], &fresh);
        if (fresh) {
            q->ch = rq_ch[i]; q->ts = rq_ts[i]; q->reg = rq_reg[i];
            pool_insert(e, rq_ch[i], rq_ts[i], rq_reg[i], rq_id[i]);
        } else if (q->ch == rq_ch[i] && q->ts == rq_ts[i] && q->reg == rq_reg[i]) {
            e->c_reqdup++;
        } else {
            e->c_reqconf++;
            if (nrrows == rrcap) {
                rrcap = rrcap ? rrcap * 2 : 8;
                Row *nr = (Row *)realloc(rrows, (size_t)rrcap * sizeof(Row));
                if (!nr) { PyErr_NoMemory(); goto fail; }
                rrows = nr;
            }
            Row *r = &rrows[nrrows++];
            r->resp_id = rq_id[i];
            r->req_id = 0; r->has_req = 0; r->status = ST_CONFLICT;
            r->reason = fmt_reason(
                "request id %lld already registered ch=%lld ts=%lld reg=%lld; "
                "ignored resubmission ch=%lld ts=%lld reg=%lld",
                rq_id[i], q->ch, q->ts, q->reg, rq_ch[i], rq_ts[i], rq_reg[i]);
        }
    }

    /* 2) classify responses in delivery order */
    long long bmap_cap = 0, bmap_count = 0;
    for (Py_ssize_t i = 0; i < np; i++) {
        long long pid = rp_id[i], c = rp_ch[i], t = rp_ts[i], g = rp_reg[i];

        PSlot *p = pmap_find(&e->pending, pid);
        if (p) {
            /* revision of an unconfirmed response: release held request */
            if (p->rec.matched) {
                pool_insert(e, p->rec.ch, p->rec.m_req_ts, p->rec.m_req_reg,
                            p->rec.m_req_id);
                e->c_matched--;
            } else {
                e->c_unmatched--;
            }
            pmap_drop(&e->pending, p);
        }

        CRec *cf = cmap_find(&e->confirmed, pid);
        if (cf) {
            Row *r = &rows[i];
            r->resp_id = pid;
            r->has_req = cf->matched;
            r->req_id = cf->m_req_id;
            if (cf->ch == c && cf->ts == t && cf->reg == g) {
                r->status = ST_DUPLICATE;
                r->reason = NULL;
                e->c_dup++;
            } else {
                r->status = ST_CONFLICT;
                r->reason = fmt_reason(
                    "confirmed pairing kept for resp %lld "
                    "(ch=%lld ts=%lld reg=%lld); conflicting resubmission "
                    "ch=%lld ts=%lld reg=%lld rejected",
                    pid, cf->ch, cf->ts, cf->reg, c, t, g);
                e->c_conflict++;
            }
            continue;
        }

        /* batch-local dedup */
        if (bmap_cap == 0) {
            bmap_cap = 64;
            bmap = (MSlot *)calloc((size_t)bmap_cap, sizeof(MSlot));
            bst = (unsigned char *)calloc((size_t)bmap_cap, 1);
            if (!bmap || !bst) { PyErr_NoMemory(); goto fail; }
        }
        if ((bmap_count + 1) * 2 > bmap_cap) {
            MSlot *old = bmap;
            unsigned char *oldst = bst;
            long long oldcap = bmap_cap;
            bmap_cap *= 2;
            bmap = (MSlot *)calloc((size_t)bmap_cap, sizeof(MSlot));
            bst = (unsigned char *)calloc((size_t)bmap_cap, 1);
            if (!bmap || !bst) { free(old); free(oldst); PyErr_NoMemory(); goto fail; }
            unsigned long long mask = (unsigned long long)bmap_cap - 1;
            for (long long k = 0; k < oldcap; k++) {
                if (oldst[k] == 1) {
                    unsigned long long j = hash_ll(old[k].key) & mask;
                    while (bst[j] == 1) j = (j + 1) & mask;
                    bmap[j] = old[k];
                    bst[j] = 1;
                }
            }
            free(old);
            free(oldst);
        }
        unsigned long long mask = (unsigned long long)bmap_cap - 1;
        unsigned long long hi = hash_ll(pid) & mask;
        long long found = -1;
        for (;;) {
            if (bst[hi] == 0) break;
            if (bst[hi] == 1 && bmap[hi].key == pid) { found = bmap[hi].idx; break; }
            hi = (hi + 1) & mask;
        }
        if (found >= 0) {
            NewE *ne = &news[found];
            if (!(ne->ch == c && ne->ts == t && ne->reg == g)) {
                ne->ch = c; ne->ts = t; ne->reg = g;   /* revision in batch */
            }
            rows[i].status = ST_ALIAS;
            rows[i].req_id = found;
            rows[i].resp_id = pid;
            rows[i].has_req = 0;
            rows[i].reason = NULL;
            e->c_dup++;
            continue;
        }
        /* new response */
        if (nnews == ncap) {
            ncap = ncap ? ncap * 2 : 256;
            NewE *nn = (NewE *)realloc(news, (size_t)ncap * sizeof(NewE));
            if (!nn) { PyErr_NoMemory(); goto fail; }
            news = nn;
        }
        news[nnews].resp_id = pid;
        news[nnews].ch = c;
        news[nnews].ts = t;
        news[nnews].reg = g;
        news[nnews].in_idx = i;
        bmap[hi].key = pid;
        bmap[hi].idx = nnews;
        bst[hi] = 1;
        bmap_count++;
        rows[i].status = ST_HOME;
        rows[i].req_id = nnews;
        rows[i].resp_id = pid;
        nnews++;
    }

    /* 3) process new responses ordered by (ts, reg, input index) */
    ord = (long long *)malloc((size_t)(nnews ? nnews : 1) * sizeof(long long));
    if (!ord) { PyErr_NoMemory(); goto fail; }
    for (long long j = 0; j < nnews; j++) ord[j] = j;
    g_sort_news = news;
    qsort_r(ord, (size_t)nnews, sizeof(long long), cmp_ord, NULL);

    if (!confirm && nnews) {
        pend = (long long *)malloc((size_t)nnews * sizeof(long long));
        if (!pend) { PyErr_NoMemory(); goto fail; }
    }

    for (long long k = 0; k < nnews; k++) {
        NewE *ne = &news[ord[k]];
        long long m_req_id = 0, m_rts = 0, m_rreg = 0;
        int matched;
        Row *r;
        if (eng_ensure_channel(e, ne->ch) < 0) goto fail;
        matched = pool_match(e, ne->ch, ne->ts, &m_req_id, &m_rts, &m_rreg);
        r = &rows[ne->in_idx];
        r->resp_id = ne->resp_id;
        r->status = matched ? ST_MATCHED : ST_UNMATCHED;
        r->has_req = matched;
        r->req_id = matched ? m_req_id : 0;
        r->reason = NULL;

        if (confirm) {
            CRec *dst = cmap_get(&e->confirmed, ne->resp_id);
            dst->ch = ne->ch; dst->ts = ne->ts; dst->reg = ne->reg;
            dst->matched = matched;
            dst->m_req_id = matched ? m_req_id : -1;
        } else {
            PSlot *dst = pmap_get(&e->pending, ne->resp_id);
            dst->rec.ch = ne->ch; dst->rec.ts = ne->ts; dst->rec.reg = ne->reg;
            dst->rec.matched = matched;
            dst->rec.m_req_id = matched ? m_req_id : -1;
            dst->rec.m_req_ts = m_rts;
            dst->rec.m_req_reg = m_rreg;
            dst->rec.owner = receipt_id;
            pend[k] = ne->resp_id;
        }
        if (matched) e->c_matched++; else e->c_unmatched++;
    }

    /* 4) resolve aliases (re-deliveries inside the same batch) */
    for (Py_ssize_t i = 0; i < np; i++) {
        if (rows[i].status == ST_ALIAS) {
            Row *home = &rows[news[rows[i].req_id].in_idx];
            rows[i].resp_id = rp_id[i];
            rows[i].status = ST_DUPLICATE;
            rows[i].has_req = home->has_req;
            rows[i].req_id = home->req_id;
            rows[i].reason = NULL;
        }
    }

    /* store receipt */
    if (e->nrc == e->rccap) {
        e->rccap = e->rccap ? e->rccap * 2 : 8;
        Receipt *nr = (Receipt *)realloc(e->rc, (size_t)e->rccap * sizeof(Receipt));
        if (!nr) { PyErr_NoMemory(); goto fail; }
        e->rc = nr;
    }
    {
        Receipt *r = &e->rc[e->nrc++];
        r->rows = rows;
        r->nrows = np;
        r->confirmed = confirm;
        r->pend = pend;
        r->npend = confirm ? 0 : nnews;
        r->rrows = rrows;
        r->nrrows = nrrows;
    }

    free(rq_id); free(rq_ch); free(rq_ts); free(rq_reg);
    free(rp_id); free(rp_ch); free(rp_ts); free(rp_reg);
    free(news);
    free(ord);
    free(bmap);
    free(bst);
    return PyLong_FromLongLong(receipt_id);

fail:
    if (rows) {
        for (Py_ssize_t i = 0; i < np; i++) free(rows[i].reason);
        free(rows);
    }
    if (rrows) {
        for (long long i = 0; i < nrrows; i++) free(rrows[i].reason);
        free(rrows);
    }
    free(news); free(ord); free(pend); free(bmap); free(bst);
    free(rq_id); free(rq_ch); free(rq_ts); free(rq_reg);
    free(rp_id); free(rp_ch); free(rp_ts); free(rp_reg);
    return NULL;   /* error indicator already set */
}

/* --------------------------------------------------------------- query --- */
static PyObject *Eng_confirm(Eng *e, PyObject *arg)
{
    long long rid = PyLong_AsLongLong(arg);
    if (rid == -1 && PyErr_Occurred()) return NULL;
    if (rid < 1 || rid >= e->nrc) {
        PyErr_SetString(PyExc_KeyError, "unknown receipt");
        return NULL;
    }
    Receipt *r = &e->rc[rid];
    if (!r->confirmed) {
        r->confirmed = 1;
        for (long long i = 0; i < r->npend; i++) {
            PSlot *p = pmap_find(&e->pending, r->pend[i]);
            if (p && p->rec.owner == rid) {
                PRec rec = p->rec;
                CRec *dst;
                pmap_drop(&e->pending, p);
                dst = cmap_get(&e->confirmed, r->pend[i]);
                dst->ch = rec.ch; dst->ts = rec.ts; dst->reg = rec.reg;
                dst->matched = rec.matched;
                dst->m_req_id = rec.m_req_id;
            }
        }
        free(r->pend);
        r->pend = NULL;
        r->npend = 0;
    }
    Py_RETURN_NONE;
}

static PyObject *build_rows(Row *rows, long long n)
{
    PyObject *out = PyList_New(n);
    if (!out) return NULL;
    for (long long i = 0; i < n; i++) {
        Row *r = &rows[i];
        PyObject *st;
        PyObject *req, *reason, *resp, *tup;
        switch (r->status) {
        case ST_MATCHED: st = g_st_matched; break;
        case ST_UNMATCHED: st = g_st_unmatched; break;
        case ST_DUPLICATE: st = g_st_duplicate; break;
        default: st = g_st_conflict; break;
        }
        req = r->has_req ? PyLong_FromLongLong(r->req_id) : Py_None;
        reason = r->reason ? PyUnicode_FromString(r->reason) : Py_None;
        resp = PyLong_FromLongLong(r->resp_id);
        if (!req || !reason || !resp) { Py_DECREF(out); return NULL; }
        tup = PyTuple_New(4);
        if (!tup) { Py_DECREF(out); return NULL; }
        Py_INCREF(st);
        if (req == Py_None) Py_INCREF(Py_None);
        if (reason == Py_None) Py_INCREF(Py_None);
        PyTuple_SET_ITEM(tup, 0, resp);
        PyTuple_SET_ITEM(tup, 1, req);
        PyTuple_SET_ITEM(tup, 2, st);
        PyTuple_SET_ITEM(tup, 3, reason);
        PyList_SET_ITEM(out, i, tup);
    }
    return out;
}

static PyObject *Eng_results(Eng *e, PyObject *arg)
{
    long long rid = PyLong_AsLongLong(arg);
    if (rid == -1 && PyErr_Occurred()) return NULL;
    if (rid < 1 || rid >= e->nrc) {
        PyErr_SetString(PyExc_KeyError, "unknown receipt");
        return NULL;
    }
    return build_rows(e->rc[rid].rows, e->rc[rid].nrows);
}

static PyObject *Eng_req_conflicts(Eng *e, PyObject *arg)
{
    long long rid = PyLong_AsLongLong(arg);
    if (rid == -1 && PyErr_Occurred()) return NULL;
    if (rid < 1 || rid >= e->nrc) {
        PyErr_SetString(PyExc_KeyError, "unknown receipt");
        return NULL;
    }
    Receipt *r = &e->rc[rid];
    PyObject *out = PyList_New(r->nrrows);
    if (!out) return NULL;
    for (long long i = 0; i < r->nrrows; i++) {
        PyObject *tup = Py_BuildValue("(Ls)", r->rrows[i].resp_id,
                                      r->rrows[i].reason ? r->rrows[i].reason : "");
        if (!tup) { Py_DECREF(out); return NULL; }
        PyList_SET_ITEM(out, i, tup);
    }
    return out;
}

static PyObject *Eng_stats(Eng *e, PyObject *Py_UNUSED(ignored))
{
    long long pool = 0;
    for (long long c = 0; c < e->nch; c++) {
        TsMap *m = &e->chans[c];
        for (long long i = 0; i < m->cap; i++)
            if (m->st[i] == 1) pool += m->s[i].n;
    }
    return Py_BuildValue("{sLsLsLsLsLsLsLsLsLsL}",
                         "matched", e->c_matched,
                         "unmatched", e->c_unmatched,
                         "duplicate", e->c_dup,
                         "conflict", e->c_conflict,
                         "req_duplicate", e->c_reqdup,
                         "req_conflict", e->c_reqconf,
                         "pool_size", pool,
                         "pending", (long long)e->pending.count,
                         "confirmed", (long long)e->confirmed.count,
                         "receipts", (long long)(e->nrc - 1));
}

static PyMethodDef Eng_methods[] = {
    {"submit", (PyCFunction)Eng_submit, METH_VARARGS | METH_KEYWORDS,
     "submit(requests, responses, confirm=True) -> receipt\n\n"
     "requests/responses are 4-tuples of equal-length int columns\n"
     "(ids, channels, timestamps, regs)."},
    {"confirm", (PyCFunction)Eng_confirm, METH_O,
     "confirm(receipt) -- freeze a pending batch."},
    {"results", (PyCFunction)Eng_results, METH_O,
     "results(receipt) -> [(resp_id, req_id|None, status, reason|None), ...]"},
    {"req_conflicts", (PyCFunction)Eng_req_conflicts, METH_O,
     "req_conflicts(receipt) -> [(req_id, reason), ...]"},
    {"stats", (PyCFunction)Eng_stats, METH_NOARGS,
     "stats() -> dict of counters."},
    {NULL, NULL, 0, NULL}
};

static PyTypeObject EngType = {
    PyVarObject_HEAD_INIT(NULL, 0)
    .tp_name = "recon_native.Engine",
    .tp_basicsize = sizeof(Eng),
    .tp_flags = Py_TPFLAGS_DEFAULT,
    .tp_doc = "Native reconciliation engine",
    .tp_new = Eng_new,
    .tp_dealloc = (destructor)Eng_dealloc,
    .tp_methods = Eng_methods,
};

static PyModuleDef module = {
    PyModuleDef_HEAD_INIT, "recon_native",
    "Native broadcast-drill reconciliation engine", -1, NULL,
};

PyMODINIT_FUNC PyInit_recon_native(void)
{
    PyObject *m = PyModule_Create(&module);
    if (!m) return NULL;
    g_st_matched = PyUnicode_InternFromString("matched");
    g_st_unmatched = PyUnicode_InternFromString("unmatched");
    g_st_duplicate = PyUnicode_InternFromString("duplicate");
    g_st_conflict = PyUnicode_InternFromString("conflict");
    if (PyType_Ready(&EngType) < 0) return NULL;
    Py_INCREF(&EngType);
    if (PyModule_AddObject(m, "Engine", (PyObject *)&EngType) < 0) {
        Py_DECREF(&EngType);
        Py_DECREF(m);
        return NULL;
    }
    PyModule_AddIntConstant(m, "MATCH_WINDOW", MATCH_WINDOW);
    return m;
}
