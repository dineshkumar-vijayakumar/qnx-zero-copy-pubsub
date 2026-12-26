/*
 * lola_mw.c  --  LoLa-inspired zero-copy Publish-Subscribe middleware on QNX
 *
 * QNX RTOS Mini Project
 * Student : Dineshkumar V
 * M.Tech Embedded Systems, SRM Institute of Science and Technology
 *
 * Version 3.1: priority-ordered fan-out (highest-priority subscriber first).
 * Version 3 : ADAPTIVE transport. Each sample is delivered by copy
 *             (MsgSendvs, Exp 9) when it is <= the topic's copy threshold,
 *             and by zero-copy (shared memory + pulse) when it is larger.
 *             The default threshold (16 KB) comes from the measured
 *             crossover in our benchmark (bench v2.1, 5 repeats).
 *             Publishers of real-time topics run at real-time priority so
 *             both paths keep RT timing (design rule from benchmark E3).
 *
 * Design (mapped to lab experiments and base paper):
 *   Control plane  : broker registered with name_attach("lola_broker")   (Exp 7)
 *                    ADVERTISE / SUBSCRIBE / SHUTDOWN over Send-Receive-Reply (Exp 5)
 *                    subscriber list per topic kept as a linked list      (Exp 3)
 *                    dead subscribers removed on _PULSE_CODE_DISCONNECT   (Exp 9)
 *   Data plane     : one POSIX shared-memory ring per topic (n slots).
 *                    Publisher "loans" a slot, writes the sample IN PLACE,
 *                    then sends only a small pulse (slot sequence number)  (Exp 6/8)
 *                    Subscriber reads the sample IN PLACE  -> zero copy.
 *                    Ring depth = QoS depth, oldest sample is overwritten
 *                    (same idea as PAMT_update in Luo et al., IEEE TCAD 2026).
 *                    A per-slot sequence lock detects overwritten samples.
 *   Timing         : publisher period from a timer pulse                  (Exp 10)
 *                    latency measured with ClockCycles()
 *
 * Usage:
 *   lola_mw                                   -> full demo (all roles, separate processes)
 *   lola_mw broker
 *   lola_mw pub <topic> <can_id_hex> <period_ms> <count> [payload_bytes] [prio] [threshold]
 *   lola_mw sub <name> <topic> <priority>
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include <errno.h>
#include <unistd.h>
#include <fcntl.h>
#include <signal.h>
#include <time.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <sys/neutrino.h>
#include <sys/dispatch.h>
#include <sys/iomsg.h>
#include <sys/syspage.h>
#include <pthread.h>
#include <sched.h>

/* ------------------------------------------------------------------ */
/* Common definitions                                                  */
/* ------------------------------------------------------------------ */
#define BROKER_NAME         "lola_broker"
#define LOLA_MAGIC          0x4C4F4C41u          /* "LOLA" */
#define LOLA_MAX_TOPICS     8
#define LOLA_MAX_SUBS       8
#define LOLA_TOPIC_LEN      32
#define LOLA_DEF_SLOTS      16                   /* QoS depth */
#define LOLA_MAX_LAT        20000                /* latency samples kept per subscriber */
#define LOLA_COPY_THRESHOLD 16384                /* bytes: <= copy, > zero-copy */

/* message types (above the QNX I/O range, like the lab experiments) */
#define LOLA_MSG_ADVERTISE  (_IO_MAX + 0x10)
#define LOLA_MSG_SUBSCRIBE  (_IO_MAX + 0x11)
#define LOLA_MSG_SHUTDOWN   (_IO_MAX + 0x12)
#define LOLA_MSG_DATA       (_IO_MAX + 0x13)   /* copy-path sample */

/* pulse codes */
#define LOLA_PULSE_DATA     (_PULSE_CODE_MINAVAIL + 1)
#define LOLA_PULSE_EOS      (_PULSE_CODE_MINAVAIL + 2)   /* end of stream */
#define LOLA_PULSE_TIMER    (_PULSE_CODE_MINAVAIL + 3)

#define ALIGN64(x)          (((x) + 63u) & ~(size_t)63u)

/* request / reply between clients and broker */
typedef struct {
    uint16_t type;
    uint16_t prio;
    int32_t  pid;
    int32_t  chid;
    uint32_t slot_size;
    uint32_t n_slots;
    uint32_t copy_threshold;
    char     topic[LOLA_TOPIC_LEN];
} lola_req_t;

typedef struct {
    int32_t  status;            /* EOK or errno */
    uint32_t slot_size;
    uint32_t n_slots;
} lola_rep_t;

/* header of a copy-path sample (followed by the payload) */
typedef struct {
    uint16_t type;
    uint16_t pad;
    uint32_t seq;
    uint64_t ts;
    uint32_t len;
    uint32_t pad2;
} lola_data_hdr_t;

/* subscriber entry in the shared-memory topic header */
typedef struct {
    int32_t  pid;
    int32_t  chid;
    int32_t  prio;
} lola_sub_entry_t;

/* shared-memory layout:  [topic header][slot headers][slot data ...] */
typedef struct {
    uint32_t magic;
    uint32_t slot_size;
    uint32_t n_slots;
    uint32_t slot_stride;
    uint32_t copy_threshold;        /* adaptive transport switch point */
    volatile uint32_t sub_gen;      /* odd while broker is updating the table */
    uint32_t n_subs;
    lola_sub_entry_t subs[LOLA_MAX_SUBS];
    volatile uint32_t last_seq;
} lola_topic_hdr_t;

typedef struct {
    volatile uint32_t seq;          /* 0 = being written, else sample sequence */
    uint32_t len;
    uint64_t ts;                    /* ClockCycles() when published */
} lola_slot_hdr_t;

/* simulated CAN frame carried inside each sample (8-byte CAN payload) */
typedef struct {
    uint32_t can_id;
    uint8_t  dlc;
    uint8_t  data[8];
} lola_can_sample_t;

/* ------------------------------------------------------------------ */
/* Shared-memory helpers                                               */
/* ------------------------------------------------------------------ */
static size_t shm_total_size(uint32_t slot_size, uint32_t n_slots)
{
    return ALIGN64(sizeof(lola_topic_hdr_t))
         + ALIGN64((size_t)n_slots * sizeof(lola_slot_hdr_t))
         + (size_t)n_slots * ALIGN64(slot_size);
}

static lola_slot_hdr_t *slot_hdr(void *base, uint32_t idx)
{
    uint8_t *p = (uint8_t *)base + ALIGN64(sizeof(lola_topic_hdr_t));
    return (lola_slot_hdr_t *)p + idx;
}

static uint8_t *slot_data(void *base, uint32_t idx)
{
    lola_topic_hdr_t *th = (lola_topic_hdr_t *)base;
    uint8_t *p = (uint8_t *)base + ALIGN64(sizeof(lola_topic_hdr_t))
               + ALIGN64((size_t)th->n_slots * sizeof(lola_slot_hdr_t));
    return p + (size_t)idx * th->slot_stride;
}

static void shm_name(const char *topic, char *out, size_t n)
{
    snprintf(out, n, "/lola_%s", topic);
}

/* map an existing topic; writable for publisher, read-only for subscriber */
static void *shm_map(const char *topic, uint32_t slot_size, uint32_t n_slots, int writable)
{
    char name[64];
    shm_name(topic, name, sizeof name);
    int fd = shm_open(name, writable ? O_RDWR : O_RDONLY, 0);
    if (fd == -1) { perror("shm_open"); return NULL; }
    size_t sz = shm_total_size(slot_size, n_slots);
    void *p = mmap(NULL, sz, writable ? (PROT_READ | PROT_WRITE) : PROT_READ,
                   MAP_SHARED, fd, 0);
    close(fd);
    if (p == MAP_FAILED) { perror("mmap"); return NULL; }
    return p;
}

static double cycles_to_us(uint64_t cyc)
{
    static double cps = 0.0;
    if (cps == 0.0) cps = (double)SYSPAGE_ENTRY(qtime)->cycles_per_sec;
    return (double)cyc * 1e6 / cps;
}

/* connect to the broker, retrying while it starts up */
static int broker_connect(void)
{
    for (int i = 0; i < 50; i++) {
        int coid = name_open(BROKER_NAME, 0);
        if (coid != -1) return coid;
        usleep(100 * 1000);
    }
    fprintf(stderr, "cannot find broker '%s'\n", BROKER_NAME);
    return -1;
}

/* ================================================================== */
/* BROKER                                                              */
/* ================================================================== */
typedef struct sub_node {               /* linked list node (Exp 3) */
    int32_t pid, chid, prio, scoid;
    struct sub_node *next;
} sub_node_t;

typedef struct {
    int      used;
    char     name[LOLA_TOPIC_LEN];
    uint32_t slot_size, n_slots;
    void    *shm;
    size_t   shm_size;
    sub_node_t *subs;
} broker_topic_t;

static broker_topic_t g_topics[LOLA_MAX_TOPICS];

typedef union {
    uint16_t          type;
    struct _pulse     pulse;
    lola_req_t        req;
} broker_msg_t;

static broker_topic_t *find_topic(const char *name)
{
    for (int i = 0; i < LOLA_MAX_TOPICS; i++)
        if (g_topics[i].used && strcmp(g_topics[i].name, name) == 0)
            return &g_topics[i];
    return NULL;
}

/* copy the linked list into the shared-memory table (sequence-locked) */
static void publish_sub_table(broker_topic_t *t)
{
    lola_topic_hdr_t *th = (lola_topic_hdr_t *)t->shm;
    uint32_t g = __atomic_load_n(&th->sub_gen, __ATOMIC_RELAXED);
    __atomic_store_n(&th->sub_gen, g + 1, __ATOMIC_RELEASE);      /* odd: writing */
    __atomic_thread_fence(__ATOMIC_RELEASE);
    uint32_t n = 0;
    for (sub_node_t *s = t->subs; s && n < LOLA_MAX_SUBS; s = s->next, n++) {
        th->subs[n].pid  = s->pid;
        th->subs[n].chid = s->chid;
        th->subs[n].prio = s->prio;
    }
    th->n_subs = n;
    __atomic_store_n(&th->sub_gen, g + 2, __ATOMIC_RELEASE);      /* even: done */
}

static int broker_advertise(const lola_req_t *r, lola_rep_t *rep)
{
    broker_topic_t *t = find_topic(r->topic);
    if (t) {                                   /* already exists: return its geometry */
        rep->slot_size = t->slot_size;
        rep->n_slots   = t->n_slots;
        return EOK;
    }
    for (int i = 0; i < LOLA_MAX_TOPICS; i++) {
        if (g_topics[i].used) continue;
        t = &g_topics[i];
        char name[64];
        shm_name(r->topic, name, sizeof name);
        shm_unlink(name);                      /* remove stale object */
        int fd = shm_open(name, O_RDWR | O_CREAT, 0666);
        if (fd == -1) return errno;
        size_t sz = shm_total_size(r->slot_size, r->n_slots);
        if (ftruncate(fd, (off_t)sz) == -1) { int e = errno; close(fd); return e; }
        void *p = mmap(NULL, sz, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
        close(fd);
        if (p == MAP_FAILED) return errno;
        memset(p, 0, sz);
        lola_topic_hdr_t *th = (lola_topic_hdr_t *)p;
        th->slot_size   = r->slot_size;
        th->n_slots     = r->n_slots;
        th->slot_stride = (uint32_t)ALIGN64(r->slot_size);
        th->copy_threshold = r->copy_threshold;
        th->magic       = LOLA_MAGIC;

        memset(t, 0, sizeof *t);
        t->used = 1;
        strlcpy(t->name, r->topic, sizeof t->name);
        t->slot_size = r->slot_size;
        t->n_slots   = r->n_slots;
        t->shm       = p;
        t->shm_size  = sz;
        rep->slot_size = r->slot_size;
        rep->n_slots   = r->n_slots;
        printf("[BROKER] topic '%s' advertised: %u slots x %u bytes, path=%s (shm %s)\n",
               r->topic, r->n_slots, r->slot_size,
               r->slot_size <= r->copy_threshold ? "COPY" : "ZERO-COPY", name);
        return EOK;
    }
    return ENOSPC;
}

static int broker_subscribe(const lola_req_t *r, int scoid, lola_rep_t *rep)
{
    broker_topic_t *t = find_topic(r->topic);
    if (!t) return ENOENT;                     /* not advertised yet: client retries */
    int count = 0;
    for (sub_node_t *s = t->subs; s; s = s->next) count++;
    if (count >= LOLA_MAX_SUBS) return ENOSPC;

    sub_node_t *n = calloc(1, sizeof *n);
    if (!n) return ENOMEM;
    n->pid = r->pid; n->chid = r->chid; n->prio = r->prio; n->scoid = scoid;
    /* priority-ordered insert: highest priority subscriber is served first.
     * The copy path delivers to subscribers one after another, so order
     * matters for the high-priority ones (v3.1 fix). */
    sub_node_t **pp = &t->subs;
    while (*pp && (*pp)->prio >= n->prio) pp = &(*pp)->next;
    n->next = *pp;
    *pp = n;
    publish_sub_table(t);
    rep->slot_size = t->slot_size;
    rep->n_slots   = t->n_slots;
    printf("[BROKER] pid %d subscribed to '%s' (prio %d)\n", r->pid, r->topic, r->prio);
    return EOK;
}

/* remove every subscription made over a closed connection */
static void broker_remove_scoid(int scoid)
{
    for (int i = 0; i < LOLA_MAX_TOPICS; i++) {
        broker_topic_t *t = &g_topics[i];
        if (!t->used) continue;
        int changed = 0;
        sub_node_t **pp = &t->subs;
        while (*pp) {
            if ((*pp)->scoid == scoid) {
                sub_node_t *dead = *pp;
                *pp = dead->next;
                printf("[BROKER] pid %d left '%s'\n", dead->pid, t->name);
                free(dead);
                changed = 1;
            } else {
                pp = &(*pp)->next;
            }
        }
        if (changed) publish_sub_table(t);
    }
}

static void broker_cleanup(void)
{
    for (int i = 0; i < LOLA_MAX_TOPICS; i++) {
        broker_topic_t *t = &g_topics[i];
        if (!t->used) continue;
        char name[64];
        shm_name(t->name, name, sizeof name);
        munmap(t->shm, t->shm_size);
        shm_unlink(name);
        while (t->subs) { sub_node_t *n = t->subs; t->subs = n->next; free(n); }
        t->used = 0;
    }
}

static int run_broker(void)
{
    name_attach_t *att = name_attach(NULL, BROKER_NAME, 0);
    if (!att) { perror("name_attach"); return EXIT_FAILURE; }
    printf("[BROKER] started  pid=%d chid=%d  name=/dev/name/local/%s\n",
           getpid(), att->chid, BROKER_NAME);

    for (;;) {
        broker_msg_t msg;
        struct _msg_info info;
        rcvid_t rcvid = MsgReceive(att->chid, &msg, sizeof msg, &info);
        if (rcvid == -1) { perror("MsgReceive"); continue; }

        if (rcvid == 0) {                                  /* pulse */
            if (msg.pulse.code == _PULSE_CODE_DISCONNECT) {
                broker_remove_scoid(msg.pulse.scoid);
                ConnectDetach(msg.pulse.scoid);
            }
            continue;
        }
        if (msg.type == _IO_CONNECT) {                     /* sent by name_open() */
            MsgReply(rcvid, EOK, NULL, 0);
            continue;
        }
        if (msg.type > _IO_BASE && msg.type <= _IO_MAX) {  /* other I/O msgs */
            MsgError(rcvid, ENOSYS);
            continue;
        }

        lola_rep_t rep;
        memset(&rep, 0, sizeof rep);
        switch (msg.type) {
        case LOLA_MSG_ADVERTISE:
            rep.status = broker_advertise(&msg.req, &rep);
            MsgReply(rcvid, EOK, &rep, sizeof rep);
            break;
        case LOLA_MSG_SUBSCRIBE:
            rep.status = broker_subscribe(&msg.req, info.scoid, &rep);
            MsgReply(rcvid, EOK, &rep, sizeof rep);
            break;
        case LOLA_MSG_SHUTDOWN:
            MsgReply(rcvid, EOK, NULL, 0);
            printf("[BROKER] shutdown, removing shared memory\n");
            broker_cleanup();
            name_detach(att, 0);
            return EXIT_SUCCESS;
        default:
            MsgError(rcvid, ENOSYS);
            break;
        }
    }
}

/* ================================================================== */
/* PUBLISHER  (zero-copy: loan slot -> write in place -> pulse)        */
/* ================================================================== */
typedef struct {
    void    *shm;
    lola_topic_hdr_t *th;
    uint32_t seq;
    uint32_t cached_gen;
    int      n_coids;
    int      coid[LOLA_MAX_SUBS];
    int      prio[LOLA_MAX_SUBS];
} lola_pub_t;

/* reconnect to subscribers when the broker changed the table */
static void pub_refresh_subs(lola_pub_t *p)
{
    uint32_t g1 = __atomic_load_n(&p->th->sub_gen, __ATOMIC_ACQUIRE);
    if (g1 == p->cached_gen || (g1 & 1u)) return;          /* unchanged or being written */

    lola_sub_entry_t tmp[LOLA_MAX_SUBS];
    uint32_t n = p->th->n_subs;
    if (n > LOLA_MAX_SUBS) n = LOLA_MAX_SUBS;
    memcpy(tmp, p->th->subs, n * sizeof tmp[0]);
    __atomic_thread_fence(__ATOMIC_ACQUIRE);
    if (__atomic_load_n(&p->th->sub_gen, __ATOMIC_RELAXED) != g1) return;  /* retry next time */

    for (int i = 0; i < p->n_coids; i++) ConnectDetach(p->coid[i]);
    p->n_coids = 0;
    for (uint32_t i = 0; i < n; i++) {
        int c = ConnectAttach(0, tmp[i].pid, tmp[i].chid, _NTO_SIDE_CHANNEL, 0);
        if (c == -1) continue;
        p->coid[p->n_coids] = c;
        p->prio[p->n_coids] = tmp[i].prio;
        p->n_coids++;
    }
    p->cached_gen = g1;
}

/* step 1: borrow the next slot of the ring and get a pointer into shared memory */
static void *lola_loan(lola_pub_t *p, uint32_t *seq_out)
{
    uint32_t seq = ++p->seq;
    if (seq == 0) seq = ++p->seq;                       /* 0 is reserved */
    uint32_t idx = seq % p->th->n_slots;
    lola_slot_hdr_t *h = slot_hdr(p->shm, idx);
    __atomic_store_n(&h->seq, 0u, __ATOMIC_RELAXED);    /* mark "being written" */
    __atomic_thread_fence(__ATOMIC_RELEASE);
    *seq_out = seq;
    return slot_data(p->shm, idx);
}

/* step 2: commit the slot and deliver it.
 * ADAPTIVE: small samples are copied to each subscriber in one vectored
 * message (header + slot, no user-space copy); large samples stay in shared
 * memory and only a pulse is sent (zero-copy). */
static unsigned g_sent_copy, g_sent_zc;

static void lola_publish(lola_pub_t *p, uint32_t seq, uint32_t len)
{
    uint32_t idx = seq % p->th->n_slots;
    lola_slot_hdr_t *h = slot_hdr(p->shm, idx);
    pub_refresh_subs(p);
    h->len = len;
    h->ts  = ClockCycles();
    __atomic_store_n(&h->seq, seq, __ATOMIC_RELEASE);
    __atomic_store_n(&p->th->last_seq, seq, __ATOMIC_RELEASE);

    if (len <= p->th->copy_threshold) {                    /* COPY path */
        lola_data_hdr_t dh = { LOLA_MSG_DATA, 0, seq, h->ts, len, 0 };
        iov_t iov[2];
        SETIOV(&iov[0], &dh, sizeof dh);
        SETIOV(&iov[1], slot_data(p->shm, idx), len);
        for (int i = 0; i < p->n_coids; i++)
            MsgSendvs(p->coid[i], iov, 2, NULL, 0);
        g_sent_copy++;
    } else {                                               /* ZERO-COPY path */
        for (int i = 0; i < p->n_coids; i++)
            MsgSendPulse(p->coid[i], p->prio[i], LOLA_PULSE_DATA, (int)seq);
        g_sent_zc++;
    }
}

static void lola_send_eos(lola_pub_t *p)
{
    pub_refresh_subs(p);
    for (int i = 0; i < p->n_coids; i++)
        MsgSendPulse(p->coid[i], p->prio[i], LOLA_PULSE_EOS, 0);
}

/* simulated sensor values (no libm needed) */
static void fill_can_sample(lola_can_sample_t *s, uint32_t can_id, uint32_t seq)
{
    memset(s, 0, sizeof *s);
    s->can_id = can_id;
    s->dlc = 8;
    uint32_t v;
    if (can_id == 0x101) {                     /* vehicle speed, km/h x100 */
        uint32_t k = seq % 80;
        v = (40 + (k < 40 ? k : 80 - k)) * 100;
    } else {                                   /* coolant temperature, deg C x100 */
        v = (80 + (seq / 10) % 10) * 100;
    }
    s->data[0] = (uint8_t)(v >> 8);
    s->data[1] = (uint8_t)(v & 0xFF);
    s->data[7] = (uint8_t)seq;                 /* rolling counter, like real ECUs */
}

static void set_my_prio(int prio)
{
    struct sched_param sp;
    memset(&sp, 0, sizeof sp);
    sp.sched_priority = prio;
    pthread_setschedparam(pthread_self(), SCHED_RR, &sp);
}

static int run_publisher(const char *topic, uint32_t can_id, int period_ms,
                         int count, uint32_t payload, int prio, uint32_t threshold)
{
    if (payload < sizeof(lola_can_sample_t)) payload = sizeof(lola_can_sample_t);
    if (prio > 0) set_my_prio(prio);

    int bcoid = broker_connect();
    if (bcoid == -1) return EXIT_FAILURE;

    lola_req_t req;
    lola_rep_t rep;
    memset(&req, 0, sizeof req);
    req.type = LOLA_MSG_ADVERTISE;
    req.pid = getpid();
    req.slot_size = payload;
    req.n_slots = LOLA_DEF_SLOTS;
    req.copy_threshold = threshold;
    strlcpy(req.topic, topic, sizeof req.topic);
    if (MsgSend(bcoid, &req, sizeof req, &rep, sizeof rep) == -1 || rep.status != EOK) {
        fprintf(stderr, "[PUB %s] advertise failed\n", topic);
        return EXIT_FAILURE;
    }

    lola_pub_t pub;
    memset(&pub, 0, sizeof pub);
    pub.shm = shm_map(topic, rep.slot_size, rep.n_slots, 1);
    if (!pub.shm) return EXIT_FAILURE;
    pub.th = (lola_topic_hdr_t *)pub.shm;

    /* periodic timer that delivers a pulse to ourselves (Exp 10) */
    int chid = ChannelCreate(_NTO_CHF_PRIVATE);
    int tcoid = ConnectAttach(0, 0, chid, _NTO_SIDE_CHANNEL, 0);
    struct sigevent ev;
    SIGEV_PULSE_INIT(&ev, tcoid, 20, LOLA_PULSE_TIMER, 0);
    timer_t tid;
    if (timer_create(CLOCK_MONOTONIC, &ev, &tid) == -1) { perror("timer_create"); return EXIT_FAILURE; }

    printf("[PUB %s] pid=%d  CAN 0x%03X  period=%d ms  samples=%d  payload=%u B  prio=%d  path=%s\n",
           topic, getpid(), can_id, period_ms, count, payload, prio,
           payload <= pub.th->copy_threshold ? "COPY" : "ZERO-COPY");

    sleep(2);                                   /* let subscribers join */

    struct itimerspec it;
    memset(&it, 0, sizeof it);
    it.it_value.tv_nsec    = (long)period_ms * 1000000L;
    it.it_interval.tv_sec  = period_ms / 1000;
    it.it_interval.tv_nsec = (long)(period_ms % 1000) * 1000000L;
    it.it_value.tv_sec     = it.it_interval.tv_sec;
    it.it_value.tv_nsec    = it.it_interval.tv_nsec;
    timer_settime(tid, 0, &it, NULL);

    int sent = 0;
    while (sent < count) {
        struct _pulse pl;
        if (MsgReceive(chid, &pl, sizeof pl, NULL) != 0) continue;
        if (pl.code != LOLA_PULSE_TIMER) continue;

        uint32_t seq;
        uint8_t *buf = lola_loan(&pub, &seq);                  /* write in place */
        if (payload > sizeof(lola_can_sample_t))               /* e.g. camera frame */
            memset(buf + sizeof(lola_can_sample_t), (int)(seq & 0xFF),
                   payload - sizeof(lola_can_sample_t));
        fill_can_sample((lola_can_sample_t *)buf, can_id, seq);
        lola_publish(&pub, seq, payload);
        sent++;
    }
    timer_delete(tid);
    usleep(100 * 1000);
    lola_send_eos(&pub);
    printf("[PUB %s] done, %d samples published to %d subscriber(s)  (copy=%u, zero-copy=%u)\n",
           topic, sent, pub.n_coids, g_sent_copy, g_sent_zc);
    name_close(bcoid);
    return EXIT_SUCCESS;
}

/* ================================================================== */
/* SUBSCRIBER  (pulse wakes us, sample is read in place)               */
/* ================================================================== */
static int cmp_double(const void *a, const void *b)
{
    double x = *(const double *)a, y = *(const double *)b;
    return (x > y) - (x < y);
}

static int run_subscriber(const char *name, const char *topic, int prio)
{
    int chid = ChannelCreate(0);
    if (chid == -1) { perror("ChannelCreate"); return EXIT_FAILURE; }

    int bcoid = broker_connect();
    if (bcoid == -1) return EXIT_FAILURE;

    lola_req_t req;
    lola_rep_t rep;
    memset(&req, 0, sizeof req);
    req.type = LOLA_MSG_SUBSCRIBE;
    req.pid  = getpid();
    req.chid = chid;
    req.prio = (uint16_t)prio;
    strlcpy(req.topic, topic, sizeof req.topic);

    for (int i = 0; ; i++) {                     /* retry until the topic exists */
        if (MsgSend(bcoid, &req, sizeof req, &rep, sizeof rep) == -1) {
            perror("MsgSend subscribe"); return EXIT_FAILURE;
        }
        if (rep.status == EOK) break;
        if (rep.status != ENOENT || i > 50) {
            fprintf(stderr, "[SUB %s] subscribe failed: %s\n", name, strerror(rep.status));
            return EXIT_FAILURE;
        }
        usleep(100 * 1000);
    }

    void *shm = shm_map(topic, rep.slot_size, rep.n_slots, 0);
    if (!shm) return EXIT_FAILURE;
    lola_topic_hdr_t *th = (lola_topic_hdr_t *)shm;
    printf("[SUB %s] pid=%d chid=%d subscribed to '%s' (prio %d)\n",
           name, getpid(), chid, topic, prio);

    double *lat = malloc(sizeof(double) * LOLA_MAX_LAT);
    int nlat = 0;
    unsigned received = 0, dropped = 0, n_copy = 0, n_zc = 0;
    double sum = 0.0, mn = 1e12, mx = 0.0;
    uint64_t chk = 0;

    /* receive buffer for copy-path samples (header + up to threshold bytes) */
    size_t rbsz = sizeof(lola_data_hdr_t) + th->copy_threshold;
    if (rbsz < sizeof(struct _pulse)) rbsz = sizeof(struct _pulse);
    uint8_t *rbuf = malloc(rbsz);
    if (!rbuf) return EXIT_FAILURE;

    for (;;) {
        rcvid_t rcvid = MsgReceive(chid, rbuf, rbsz, NULL);
        if (rcvid == -1) continue;
        uint64_t now = ClockCycles();
        uint32_t seq, len, can_id, raw;
        uint64_t ts;
        const uint8_t *data;

        if (rcvid > 0) {                                        /* COPY path */
            const lola_data_hdr_t *dh = (const lola_data_hdr_t *)rbuf;
            if (dh->type != LOLA_MSG_DATA) { MsgError(rcvid, ENOSYS); continue; }
            MsgReply(rcvid, EOK, NULL, 0);                      /* release publisher */
            seq = dh->seq; ts = dh->ts; len = dh->len;
            data = rbuf + sizeof(lola_data_hdr_t);
            n_copy++;
        } else {                                                /* pulse */
            const struct _pulse *pl = (const struct _pulse *)rbuf;
            if (pl->code == LOLA_PULSE_EOS) break;
            if (pl->code != LOLA_PULSE_DATA) continue;
            seq = (uint32_t)pl->value.sival_int;                /* ZERO-COPY path */
            uint32_t idx = seq % th->n_slots;
            const lola_slot_hdr_t *h = slot_hdr(shm, idx);
            if (__atomic_load_n(&h->seq, __ATOMIC_ACQUIRE) != seq) { dropped++; continue; }
            ts = h->ts; len = h->len;
            data = slot_data(shm, idx);                         /* read in place */
            n_zc++;
        }

        const lola_can_sample_t *smp = (const lola_can_sample_t *)data;
        can_id = smp->can_id;
        raw    = ((uint32_t)smp->data[0] << 8) | smp->data[1];
        if (len > 4096) chk += data[len - 1] + data[len / 2];  /* touch a big frame */

        double us = cycles_to_us(now - ts);
        received++;
        sum += us;
        if (us < mn) mn = us;
        if (us > mx) mx = us;
        if (lat && nlat < LOLA_MAX_LAT) lat[nlat++] = us;

        if (received <= 2 || received % 50 == 0) {
            if (len > sizeof(lola_can_sample_t))
                printf("[SUB %s] seq=%-4u frame %u B via %s  latency=%.1f us\n",
                       name, seq, len, rcvid > 0 ? "COPY" : "ZERO-COPY", us);
            else
                printf("[SUB %s] seq=%-4u CAN 0x%03X value=%u.%02u via %s  latency=%.1f us\n",
                       name, seq, can_id, raw / 100, raw % 100,
                       rcvid > 0 ? "COPY" : "ZERO-COPY", us);
        }
    }
    (void)chk;
    free(rbuf);

    double p99 = 0.0;
    if (lat && nlat > 0) {
        qsort(lat, (size_t)nlat, sizeof(double), cmp_double);
        p99 = lat[(int)(0.99 * (nlat - 1))];
    }
    printf("[SUB %s] RESULT topic=%s prio=%d received=%u (copy=%u zc=%u) dropped=%u "
           "min=%.1f avg=%.1f p99=%.1f max=%.1f us\n",
           name, topic, prio, received, n_copy, n_zc, dropped,
           received ? mn : 0.0, received ? sum / received : 0.0, p99, mx);
    free(lat);
    name_close(bcoid);
    return EXIT_SUCCESS;
}

/* ================================================================== */
/* DEMO: start every role as a separate process                        */
/* ================================================================== */
static pid_t spawn_role(int (*fn)(void *), void *arg)
{
    fflush(stdout);
    pid_t pid = fork();
    if (pid == 0) { exit(fn(arg)); }
    if (pid == -1) perror("fork");
    return pid;
}

typedef struct { const char *topic; uint32_t can_id; int period_ms; int count;
                 uint32_t payload; int prio; } pub_arg_t;
typedef struct { const char *name; const char *topic; int prio; } sub_arg_t;

static int broker_entry(void *a) { (void)a; return run_broker(); }
static int pub_entry(void *a)
{
    pub_arg_t *p = (pub_arg_t *)a;
    return run_publisher(p->topic, p->can_id, p->period_ms, p->count,
                         p->payload, p->prio, LOLA_COPY_THRESHOLD);
}
static int sub_entry(void *a)
{
    sub_arg_t *s = (sub_arg_t *)a;
    return run_subscriber(s->name, s->topic, s->prio);
}

static int run_demo(void)
{
    static pub_arg_t pubs[] = {
        { "speed",  0x101, 10,  300, 16,     21 },   /* RT CAN topic, 100 Hz  -> COPY */
        { "temp",   0x2A0, 100, 30,  16,     10 },   /* non-RT CAN topic, 10 Hz -> COPY */
        { "camera", 0x7C0, 33,  90,  262144, 21 },   /* ADAS camera 256 KB @30 fps -> ZERO-COPY */
    };
    static sub_arg_t subs[] = {
        { "brake_ecu",   "speed",  21 },   /* safety-critical, high priority */
        { "hmi_speed",   "speed",  10 },   /* dashboard, normal priority */
        { "hmi_temp",    "temp",   10 },
        { "adas_fusion", "camera", 21 },   /* perception, high priority */
        { "recorder",    "camera", 10 },   /* data logger */
    };
    const int NP = 3, NS = 5;
    pid_t ppid[3], spid[5];

    pid_t bpid = spawn_role(broker_entry, NULL);
    usleep(300 * 1000);
    for (int i = 0; i < NP; i++) ppid[i] = spawn_role(pub_entry, &pubs[i]);
    for (int i = 0; i < NS; i++) spid[i] = spawn_role(sub_entry, &subs[i]);

    for (int i = 0; i < NP; i++) waitpid(ppid[i], NULL, 0);
    for (int i = 0; i < NS; i++) waitpid(spid[i], NULL, 0);

    int bcoid = name_open(BROKER_NAME, 0);       /* stop the broker */
    if (bcoid != -1) {
        lola_req_t req;
        memset(&req, 0, sizeof req);
        req.type = LOLA_MSG_SHUTDOWN;
        MsgSend(bcoid, &req, sizeof req, NULL, 0);
        name_close(bcoid);
    }
    waitpid(bpid, NULL, 0);

    printf("============================================\n");
    printf(" Demo finished. Middleware v3.1 (adaptive) working.\n");
    printf("============================================\n");
    return EXIT_SUCCESS;
}

/* ================================================================== */
int main(int argc, char *argv[])
{
    setvbuf(stdout, NULL, _IOLBF, 0);

    if (argc < 2) {
        printf("============================================\n");
        printf(" LoLa-inspired Adaptive Pub-Sub on QNX  (v3.1)\n");
        printf(" Copy threshold: %d bytes\n", LOLA_COPY_THRESHOLD);
        printf(" CPU clock: %llu cycles/s\n",
               (unsigned long long)SYSPAGE_ENTRY(qtime)->cycles_per_sec);
        printf("============================================\n");
        return run_demo();
    }
    if (strcmp(argv[1], "broker") == 0)
        return run_broker();
    if (strcmp(argv[1], "pub") == 0 && argc >= 6)
        return run_publisher(argv[2], (uint32_t)strtoul(argv[3], NULL, 16),
                             atoi(argv[4]), atoi(argv[5]),
                             argc >= 7 ? (uint32_t)atoi(argv[6]) : 0,
                             argc >= 8 ? atoi(argv[7]) : 0,
                             argc >= 9 ? (uint32_t)atoi(argv[8]) : LOLA_COPY_THRESHOLD);
    if (strcmp(argv[1], "sub") == 0 && argc >= 5)
        return run_subscriber(argv[2], argv[3], atoi(argv[4]));

    printf("usage:\n"
           "  %s                       (demo)\n"
           "  %s broker\n"
           "  %s pub <topic> <can_id_hex> <period_ms> <count> [payload_bytes] [prio] [threshold]\n"
           "  %s sub <name> <topic> <priority>\n",
           argv[0], argv[0], argv[0], argv[0]);
    return EXIT_FAILURE;
}
