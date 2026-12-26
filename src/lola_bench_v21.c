/*
 * lola_bench.c  --  IPC benchmark for the LoLa-inspired middleware on QNX
 *
 * QNX RTOS Mini Project
 * Student : Dineshkumar V
 *
 * Compares three publish -> subscriber transports with the same workload:
 *   SRR  : copy-based Send-Receive-Reply. Publisher builds one buffer
 *          (header + payload, 1 user copy), MsgSend() to every subscriber
 *          (1 kernel copy per subscriber).                          (Exp 5)
 *   IOV  : vectored message. Header and payload sent as 2 IOV parts
 *          with MsgSendvs() (no user copy); subscriber receives the
 *          header, then MsgRead() pulls the payload.                (Exp 9)
 *   ZC   : zero-copy (LoLa style). Publisher writes the payload
 *          directly into a shared-memory ring slot and sends one pulse
 *          per subscriber; subscriber reads the slot in place.      (Exp 6/8)
 *
 * Metrics per sample (microseconds, from ClockCycles()):
 *   lat  : publish time -> data available to the subscriber
 *   read : publish time -> subscriber finished reading every payload byte
 *
 * Experiments:
 *   E1  payload sweep   16 B .. 1 MB, 1 subscriber, idle system
 *   E2  fan-out sweep   1, 2, 4, 8 subscribers, 1 KB payload
 *   E3  CPU stress      busy-loop hogs on every CPU; pub/sub at normal
 *                       priority (10) vs real-time priority (20), 1 KB, 2 subs
 *
 *   E2b fan-out sweep   1, 2, 4, 8 subscribers, 64 KB payload
 *
 * v2.1: every configuration is repeated REPEATS times (one CSV line per
 *       repetition), all buffers and the ring are pre-touched and memory is
 *       locked (mlockall) so page faults do not disturb the measurement.
 *
 * Output: one CSV line per configuration and repetition (copy the Console text).
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include <errno.h>
#include <unistd.h>
#include <fcntl.h>
#include <signal.h>
#include <pthread.h>
#include <sched.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <sys/neutrino.h>
#include <sys/iomsg.h>
#include <sys/syspage.h>

#define MAX_SUBS        8
#define WARMUP          50
#define SAMPLES         300
#define MAX_REC         (WARMUP + SAMPLES)
#define RING_SLOTS      8
#define PERIOD_US       1000
#define PRIO_NORMAL     10
#define PRIO_RT         20
#define REPEATS         5

#define MSG_DATA        (_IO_MAX + 0x20)
#define MSG_END         (_IO_MAX + 0x21)
#define PULSE_DATA      (_PULSE_CODE_MINAVAIL + 1)
#define PULSE_EOS       (_PULSE_CODE_MINAVAIL + 2)

#define ALIGN64(x)      (((x) + 63u) & ~(size_t)63u)

enum { T_SRR = 0, T_IOV = 1, T_ZC = 2 };
static const char *T_NAME[] = { "SRR", "IOV", "ZC" };

/* ------------------------------------------------------------------ */
typedef struct {
    uint16_t type;
    uint16_t pad;
    uint32_t seq;
    uint64_t ts;
    uint32_t len;
    uint32_t pad2;
} bench_hdr_t;

typedef struct {                    /* results area shared with children */
    volatile int ready[MAX_SUBS];
    volatile int done[MAX_SUBS];
    int  chid[MAX_SUBS];
    int  count[MAX_SUBS];
    int  drops[MAX_SUBS];
    float lat[MAX_SUBS][MAX_REC];
    float rlat[MAX_SUBS][MAX_REC];
} results_t;

typedef struct {                    /* zero-copy ring header */
    uint32_t n_slots;
    uint32_t stride;
} ring_hdr_t;

typedef struct {
    volatile uint32_t seq;
    uint32_t len;
    uint64_t ts;
} slot_hdr_t;

static results_t *g_res;
static double g_cps;

static void lock_memory(void) { mlockall(MCL_CURRENT | MCL_FUTURE); }   /* best effort */

static void prefault(const volatile uint8_t *p, size_t n)                /* read every page */
{
    volatile uint8_t sink = 0;
    for (size_t i = 0; i < n; i += 4096) sink ^= p[i];
    if (n) sink ^= p[n - 1];
    (void)sink;
}

/* ------------------------------------------------------------------ */
static double cyc_us(uint64_t c) { return (double)c * 1e6 / g_cps; }

static void set_prio(int prio)
{
    struct sched_param sp;
    memset(&sp, 0, sizeof sp);
    sp.sched_priority = prio;
    pthread_setschedparam(pthread_self(), SCHED_RR, &sp);
}

static uint64_t touch_payload(const uint8_t *p, size_t n)   /* read every byte */
{
    uint64_t s = 0;
    size_t i = 0;
    for (; i + 8 <= n; i += 8) { uint64_t w; memcpy(&w, p + i, 8); s += w; }
    for (; i < n; i++) s += p[i];
    return s;
}

static void gen_payload(uint8_t *p, size_t n, uint32_t seq)  /* fake sensor data */
{
    memset(p, (int)(seq & 0xFF), n);
    if (n >= 4) memcpy(p, &seq, 4);
}

static void *shm_create(const char *name, size_t sz)
{
    shm_unlink(name);
    int fd = shm_open(name, O_RDWR | O_CREAT, 0666);
    if (fd == -1) { perror("shm_open"); return NULL; }
    if (ftruncate(fd, (off_t)sz) == -1) { perror("ftruncate"); close(fd); return NULL; }
    void *p = mmap(NULL, sz, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    close(fd);
    return p == MAP_FAILED ? NULL : p;
}

static size_t ring_size(size_t payload)
{
    return ALIGN64(sizeof(ring_hdr_t)) + ALIGN64(RING_SLOTS * sizeof(slot_hdr_t))
         + RING_SLOTS * ALIGN64(payload);
}
static slot_hdr_t *ring_slot(void *r, uint32_t i)
{
    return (slot_hdr_t *)((uint8_t *)r + ALIGN64(sizeof(ring_hdr_t))) + i;
}
static uint8_t *ring_data(void *r, uint32_t i)
{
    ring_hdr_t *h = (ring_hdr_t *)r;
    return (uint8_t *)r + ALIGN64(sizeof(ring_hdr_t))
         + ALIGN64(RING_SLOTS * sizeof(slot_hdr_t)) + (size_t)i * h->stride;
}

/* ================================================================== */
/* Subscriber process                                                  */
/* ================================================================== */
static void record(int id, int *n, uint64_t ts, uint64_t t_avail, uint64_t t_read)
{
    if (*n < MAX_REC) {
        g_res->lat[id][*n]  = (float)cyc_us(t_avail - ts);
        g_res->rlat[id][*n] = (float)cyc_us(t_read - ts);
        (*n)++;
    }
}

static int subscriber(int id, int transport, size_t payload, int prio, void *ring)
{
    set_prio(prio);
    lock_memory();
    int chid = ChannelCreate(0);
    if (chid == -1) { perror("ChannelCreate"); return 1; }
    uint8_t *buf = NULL;
    if (transport == T_SRR || transport == T_IOV) {
        buf = malloc(sizeof(bench_hdr_t) + payload);
        if (!buf) return 1;
        memset(buf, 0, sizeof(bench_hdr_t) + payload);
    } else {
        prefault((const volatile uint8_t *)ring, ring_size(payload));
    }
    prefault((const volatile uint8_t *)g_res, sizeof *g_res);
    g_res->chid[id] = chid;
    __atomic_store_n(&g_res->ready[id], 1, __ATOMIC_RELEASE);

    int n = 0, drops = 0;
    volatile uint64_t sink = 0;

    if (transport == T_SRR || transport == T_IOV) {
        size_t bufsz = sizeof(bench_hdr_t) + payload;
        for (;;) {
            struct _msg_info info;
            size_t rx = (transport == T_SRR) ? bufsz : sizeof(bench_hdr_t);
            rcvid_t rcvid = MsgReceive(chid, buf, rx, &info);
            if (rcvid <= 0) continue;
            bench_hdr_t *h = (bench_hdr_t *)buf;
            if (h->type == MSG_END) { MsgReply(rcvid, EOK, NULL, 0); break; }
            if (h->type != MSG_DATA) { MsgError(rcvid, ENOSYS); continue; }
            if (transport == T_IOV &&
                MsgRead(rcvid, buf + sizeof(bench_hdr_t), h->len, sizeof(bench_hdr_t)) == -1) {
                MsgError(rcvid, errno); drops++; continue;
            }
            uint64_t t_avail = ClockCycles();
            uint64_t ts = h->ts;
            MsgReply(rcvid, EOK, NULL, 0);                      /* release publisher */
            sink += touch_payload(buf + sizeof(bench_hdr_t), h->len);
            record(id, &n, ts, t_avail, ClockCycles());
        }
        free(buf);
    } else {                                                     /* zero-copy */
        for (;;) {
            struct _pulse pl;
            rcvid_t rcvid = MsgReceive(chid, &pl, sizeof pl, NULL);
            if (rcvid > 0) { MsgError(rcvid, ENOSYS); continue; }
            if (rcvid != 0) continue;
            if (pl.code == PULSE_EOS) break;
            if (pl.code != PULSE_DATA) continue;
            uint64_t t_avail = ClockCycles();
            uint32_t seq = (uint32_t)pl.value.sival_int;
            uint32_t idx = seq % RING_SLOTS;
            slot_hdr_t *s = ring_slot(ring, idx);
            if (__atomic_load_n(&s->seq, __ATOMIC_ACQUIRE) != seq) { drops++; continue; }
            uint64_t ts = s->ts;
            sink += touch_payload(ring_data(ring, idx), s->len);  /* read in place */
            uint64_t t_read = ClockCycles();
            __atomic_thread_fence(__ATOMIC_ACQUIRE);
            if (__atomic_load_n(&s->seq, __ATOMIC_RELAXED) != seq) { drops++; continue; }
            record(id, &n, ts, t_avail, t_read);
        }
    }
    (void)sink;
    g_res->count[id] = n;
    g_res->drops[id] = drops;
    __atomic_store_n(&g_res->done[id], 1, __ATOMIC_RELEASE);
    return 0;
}

/* ================================================================== */
/* One benchmark configuration (publisher = this process)              */
/* ================================================================== */
static int cmp_f(const void *a, const void *b)
{
    float x = *(const float *)a, y = *(const float *)b;
    return (x > y) - (x < y);
}

static pid_t spawn_hogs(int n, pid_t *out)
{
    for (int i = 0; i < n; i++) {
        fflush(stdout);
        pid_t p = fork();
        if (p == 0) {
            set_prio(PRIO_NORMAL);
            volatile uint64_t x = 0;
            for (;;) x++;
        }
        out[i] = p;
    }
    return n;
}

static void run_config(const char *exp, int transport, size_t payload, int nsubs,
                       int prio, int stress, int repn)
{
    memset(g_res, 0, sizeof *g_res);

    void *ring = NULL;
    const char *ring_name = "/lola_bench_ring";
    size_t rsz = ring_size(payload);
    if (transport == T_ZC) {
        ring = shm_create(ring_name, rsz);
        if (!ring) { printf("ERROR ring alloc %zu\n", rsz); return; }
        memset(ring, 0, rsz);
        ((ring_hdr_t *)ring)->n_slots = RING_SLOTS;
        ((ring_hdr_t *)ring)->stride  = (uint32_t)ALIGN64(payload);
    }

    pid_t spid[MAX_SUBS];
    for (int i = 0; i < nsubs; i++) {
        fflush(stdout);
        spid[i] = fork();
        if (spid[i] == 0) _exit(subscriber(i, transport, payload, prio, ring));
    }
    for (int i = 0; i < nsubs; i++)
        while (!__atomic_load_n(&g_res->ready[i], __ATOMIC_ACQUIRE)) usleep(1000);

    int coid[MAX_SUBS];
    for (int i = 0; i < nsubs; i++)
        coid[i] = ConnectAttach(0, spid[i], g_res->chid[i], _NTO_SIDE_CHANNEL, 0);

    pid_t hog[16];
    int nhogs = 0;
    if (stress) {
        int ncpu = _syspage_ptr->num_cpu;
        if (ncpu > 16) ncpu = 16;
        nhogs = spawn_hogs(ncpu, hog);
        usleep(20000);
    }
    set_prio(prio);

    uint8_t *local = malloc(payload);
    uint8_t *msg   = malloc(sizeof(bench_hdr_t) + payload);
    if (!local || !msg) { printf("ERROR malloc\n"); return; }
    memset(local, 0, payload);
    memset(msg, 0, sizeof(bench_hdr_t) + payload);

    for (uint32_t seq = 1; seq <= MAX_REC; seq++) {
        if (transport == T_ZC) {
            uint32_t idx = seq % RING_SLOTS;
            slot_hdr_t *s = ring_slot(ring, idx);
            __atomic_store_n(&s->seq, 0u, __ATOMIC_RELAXED);         /* loan slot */
            __atomic_thread_fence(__ATOMIC_RELEASE);
            gen_payload(ring_data(ring, idx), payload, seq);          /* write in place */
            s->len = (uint32_t)payload;
            s->ts  = ClockCycles();
            __atomic_store_n(&s->seq, seq, __ATOMIC_RELEASE);         /* commit */
            for (int i = 0; i < nsubs; i++)
                MsgSendPulse(coid[i], prio, PULSE_DATA, (int)seq);
        } else {
            gen_payload(local, payload, seq);                          /* sensor data */
            bench_hdr_t h = { MSG_DATA, 0, seq, 0, (uint32_t)payload, 0 };
            h.ts = ClockCycles();
            if (transport == T_SRR) {
                memcpy(msg, &h, sizeof h);                             /* build one buffer */
                memcpy(msg + sizeof h, local, payload);
                for (int i = 0; i < nsubs; i++)
                    MsgSend(coid[i], msg, sizeof h + payload, NULL, 0);
            } else {
                iov_t iov[2];
                SETIOV(&iov[0], &h, sizeof h);
                SETIOV(&iov[1], local, payload);
                for (int i = 0; i < nsubs; i++)
                    MsgSendvs(coid[i], iov, 2, NULL, 0);
            }
        }
        usleep(PERIOD_US);
    }

    /* stop subscribers */
    for (int i = 0; i < nsubs; i++) {
        if (transport == T_ZC) {
            MsgSendPulse(coid[i], prio, PULSE_EOS, 0);
        } else {
            bench_hdr_t h = { MSG_END, 0, 0, 0, 0, 0 };
            MsgSend(coid[i], &h, sizeof h, NULL, 0);
        }
    }
    set_prio(PRIO_RT + 5);                                  /* make sure we can clean up */
    for (int i = 0; i < nhogs; i++) kill(hog[i], SIGKILL);
    for (int i = 0; i < nhogs; i++) waitpid(hog[i], NULL, 0);
    for (int i = 0; i < nsubs; i++) waitpid(spid[i], NULL, 0);
    for (int i = 0; i < nsubs; i++) ConnectDetach(coid[i]);
    set_prio(PRIO_NORMAL);
    free(local);
    free(msg);
    if (ring) { munmap(ring, rsz); shm_unlink(ring_name); }

    /* merge samples of all subscribers, skip warm-up */
    static float a[MAX_SUBS * MAX_REC], b[MAX_SUBS * MAX_REC];
    int m = 0, drops = 0;
    double sa = 0, sb = 0;
    for (int i = 0; i < nsubs; i++) {
        drops += g_res->drops[i];
        for (int k = WARMUP; k < g_res->count[i]; k++) {
            a[m] = g_res->lat[i][k];
            b[m] = g_res->rlat[i][k];
            sa += a[m]; sb += b[m];
            m++;
        }
    }
    if (m == 0) {
        printf("CSV,%s,%s,%zu,%d,%d,%d,%d,0,NA,NA,NA,NA,NA,NA,NA,NA,%d\n",
               exp, T_NAME[transport], payload, nsubs, prio, stress, repn, drops);
        return;
    }
    qsort(a, (size_t)m, sizeof(float), cmp_f);
    qsort(b, (size_t)m, sizeof(float), cmp_f);
    printf("CSV,%s,%s,%zu,%d,%d,%d,%d,%d,%.2f,%.2f,%.2f,%.2f,%.2f,%.2f,%.2f,%.2f,%d\n",
           exp, T_NAME[transport], payload, nsubs, prio, stress, repn, m,
           a[0], sa / m, a[m / 2], a[(int)(0.99 * (m - 1))], a[m - 1],
           sb / m, b[m / 2], b[(int)(0.99 * (m - 1))], drops);
}

/* ================================================================== */
int main(void)
{
    setvbuf(stdout, NULL, _IOLBF, 0);
    lock_memory();
    g_cps = (double)SYSPAGE_ENTRY(qtime)->cycles_per_sec;

    g_res = shm_create("/lola_bench_res", sizeof(results_t));
    if (!g_res) { printf("cannot create results area\n"); return 1; }

    printf("============================================\n");
    printf(" LoLa Middleware IPC Benchmark v2.1 (QNX)\n");
    printf(" CPUs    : %d   cycle clock: %.0f Hz\n", _syspage_ptr->num_cpu, g_cps);
    printf(" Samples : %d per subscriber (+%d warm-up), period %d us, %d repeats\n",
           SAMPLES, WARMUP, PERIOD_US, REPEATS);
    printf(" Expected run time: about 4-6 minutes. Please wait for BENCH DONE.\n");
    printf("============================================\n");
    printf("CSV,exp,transport,payload_B,subs,prio,stress,rep,n,"
           "min_us,avg_us,p50_us,p99_us,max_us,read_avg_us,read_p50_us,read_p99_us,drops\n");

    static const size_t payloads[] = { 16, 256, 1024, 4096, 16384, 65536, 262144, 1048576 };
    static const int subs[] = { 1, 2, 4, 8 };

    for (int r = 1; r <= REPEATS; r++) {
        /* E1: payload sweep */
        for (size_t p = 0; p < sizeof payloads / sizeof payloads[0]; p++)
            for (int t = 0; t < 3; t++)
                run_config("E1", t, payloads[p], 1, PRIO_NORMAL, 0, r);

        /* E2: fan-out sweep, 1 KB and 64 KB */
        for (size_t s = 0; s < sizeof subs / sizeof subs[0]; s++)
            for (int t = 0; t < 3; t++) {
                run_config("E2", t, 1024, subs[s], PRIO_NORMAL, 0, r);
                run_config("E2b", t, 65536, subs[s], PRIO_NORMAL, 0, r);
            }

        /* E3: CPU stress, normal vs real-time priority */
        for (int t = 0; t < 3; t++) {
            run_config("E3", t, 1024, 2, PRIO_NORMAL, 0, r);
            run_config("E3", t, 1024, 2, PRIO_NORMAL, 1, r);
            run_config("E3", t, 1024, 2, PRIO_RT, 1, r);
        }
        printf("# repeat %d of %d finished\n", r, REPEATS);
    }

    munmap(g_res, sizeof(results_t));
    shm_unlink("/lola_bench_res");
    printf("============================================\n");
    printf(" BENCH DONE\n");
    printf("============================================\n");
    return 0;
}
