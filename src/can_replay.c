/*
 * can_replay.c  --  trace-driven CAN replay node for the LoLa-inspired middleware (lola_mw v3.1)
 *
 * QNX RTOS Mini Project
 * Student : Dineshkumar V
 * M.Tech Embedded Systems, SRM Institute of Science and Technology
 *
 * Physical two-node CAN hardware was not available, so CAN traffic is
 * EMULATED: this program reads a CAN trace file (CSV) and publishes every
 * frame into lola_mw at its original time stamp.
 *   - sim_can_trace.csv  : SIMULATED trace (model of the planned sensor node)
 *   - real_can_trace.csv : REAL vehicle CAN data (public log), original timing
 * The QNX side (broker, shared memory, subscribers, latency) is real and runs
 * on the Raspberry Pi 4.
 *
 * CAN ID -> topic:  0x101 -> "speed"   0x2A0 -> "temp"
 * Sample layout is the same as lola_mw (lola_can_sample_t, 16-byte slot),
 * so the unchanged lola_mw subscribers decode it (value = data[0..1] / 100).
 *
 * It also measures REPLAY TIMING ERROR = actual publish time - scheduled time
 * and writes it to /tmp/replay_timing.csv.
 *
 * Run (on the Pi, each in its own terminal or with &):
 *   lola_mw broker &
 *   lola_mw sub brake_ecu speed 21 &
 *   lola_mw sub hmi_speed speed 10 &
 *   lola_mw sub hmi_temp  temp  10 &
 *   can_replay /tmp/sim_can_trace.csv          (or /tmp/real_can_trace.csv)
 *
 * Usage: can_replay <trace.csv> [prio=21] [threshold=16384] [spin_us=1000] [max_s=0(all)]
 *   spin_us : sleep until (deadline - spin_us), then busy-wait to the deadline
 *             (0 = sleep only; shows the QNX timer-tick effect)
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include <errno.h>
#include <unistd.h>
#include <fcntl.h>
#include <time.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/neutrino.h>
#include <sys/dispatch.h>
#include <sys/iomsg.h>
#include <sys/syspage.h>
#include <pthread.h>
#include <sched.h>

/* ---- MUST stay identical to lola_mw.c (v3.1) ------------------------- */
#define BROKER_NAME         "lola_broker"
#define LOLA_MAX_SUBS       8
#define LOLA_TOPIC_LEN      32
#define LOLA_DEF_SLOTS      16
#define LOLA_COPY_THRESHOLD 16384
#define LOLA_MSG_ADVERTISE  (_IO_MAX + 0x10)
#define LOLA_MSG_DATA       (_IO_MAX + 0x13)
#define LOLA_PULSE_DATA     (_PULSE_CODE_MINAVAIL + 1)
#define LOLA_PULSE_EOS      (_PULSE_CODE_MINAVAIL + 2)
#define ALIGN64(x)          (((x) + 63u) & ~(size_t)63u)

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
    int32_t  status;
    uint32_t slot_size;
    uint32_t n_slots;
} lola_rep_t;

typedef struct {
    uint16_t type;
    uint16_t pad;
    uint32_t seq;
    uint64_t ts;
    uint32_t len;
    uint32_t pad2;
} lola_data_hdr_t;

typedef struct {
    int32_t  pid;
    int32_t  chid;
    int32_t  prio;
} lola_sub_entry_t;

typedef struct {
    uint32_t magic;
    uint32_t slot_size;
    uint32_t n_slots;
    uint32_t slot_stride;
    uint32_t copy_threshold;
    volatile uint32_t sub_gen;
    uint32_t n_subs;
    lola_sub_entry_t subs[LOLA_MAX_SUBS];
    volatile uint32_t last_seq;
} lola_topic_hdr_t;

typedef struct {
    volatile uint32_t seq;
    uint32_t len;
    uint64_t ts;
} lola_slot_hdr_t;

typedef struct {
    uint32_t can_id;
    uint8_t  dlc;
    uint8_t  data[8];
} lola_can_sample_t;
/* --------------------------------------------------------------------- */

#define PAYLOAD      16u            /* same slot size as the lola_mw demo CAN topics */
#define MAX_FRAMES   200000

typedef struct {
    double   t;                     /* seconds from trace start */
    uint32_t can_id;
    uint8_t  dlc;
    uint8_t  data[8];
} frame_t;

typedef struct {
    const char *topic;
    void    *shm;
    lola_topic_hdr_t *th;
    uint32_t seq;
    uint32_t cached_gen;
    int      n_coids;
    int      coid[LOLA_MAX_SUBS];
    int      prio[LOLA_MAX_SUBS];
    unsigned sent;
} pub_t;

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

static int broker_connect(void)
{
    for (int i = 0; i < 50; i++) {
        int coid = name_open(BROKER_NAME, 0);
        if (coid != -1) return coid;
        usleep(100 * 1000);
    }
    fprintf(stderr, "cannot find broker '%s' - start 'lola_mw broker' first\n", BROKER_NAME);
    return -1;
}

static int pub_open(pub_t *p, int bcoid, const char *topic, uint32_t threshold)
{
    lola_req_t req;
    lola_rep_t rep;
    memset(&req, 0, sizeof req);
    memset(p, 0, sizeof *p);
    req.type = LOLA_MSG_ADVERTISE;
    req.pid = getpid();
    req.slot_size = PAYLOAD;
    req.n_slots = LOLA_DEF_SLOTS;
    req.copy_threshold = threshold;
    strlcpy(req.topic, topic, sizeof req.topic);
    if (MsgSend(bcoid, &req, sizeof req, &rep, sizeof rep) == -1 || rep.status != EOK) {
        fprintf(stderr, "[REPLAY] advertise '%s' failed\n", topic);
        return -1;
    }
    char name[64];
    snprintf(name, sizeof name, "/lola_%s", topic);
    int fd = shm_open(name, O_RDWR, 0);
    if (fd == -1) { perror("shm_open"); return -1; }
    void *m = mmap(NULL, shm_total_size(rep.slot_size, rep.n_slots),
                   PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    close(fd);
    if (m == MAP_FAILED) { perror("mmap"); return -1; }
    p->topic = topic;
    p->shm = m;
    p->th = (lola_topic_hdr_t *)m;
    return 0;
}

static void pub_refresh_subs(pub_t *p)
{
    uint32_t g1 = __atomic_load_n(&p->th->sub_gen, __ATOMIC_ACQUIRE);
    if (g1 == p->cached_gen || (g1 & 1u)) return;
    lola_sub_entry_t tmp[LOLA_MAX_SUBS];
    uint32_t n = p->th->n_subs;
    if (n > LOLA_MAX_SUBS) n = LOLA_MAX_SUBS;
    memcpy(tmp, p->th->subs, n * sizeof tmp[0]);
    __atomic_thread_fence(__ATOMIC_ACQUIRE);
    if (__atomic_load_n(&p->th->sub_gen, __ATOMIC_RELAXED) != g1) return;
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

/* loan a slot, write the CAN frame in place, commit, deliver (copy or zero-copy) */
static void pub_frame(pub_t *p, const frame_t *f)
{
    uint32_t seq = ++p->seq;
    if (seq == 0) seq = ++p->seq;
    uint32_t idx = seq % p->th->n_slots;
    lola_slot_hdr_t *h = slot_hdr(p->shm, idx);
    __atomic_store_n(&h->seq, 0u, __ATOMIC_RELAXED);
    __atomic_thread_fence(__ATOMIC_RELEASE);

    lola_can_sample_t *s = (lola_can_sample_t *)slot_data(p->shm, idx);
    memset(s, 0, PAYLOAD);
    s->can_id = f->can_id;
    s->dlc = f->dlc;
    memcpy(s->data, f->data, 8);

    pub_refresh_subs(p);
    h->len = PAYLOAD;
    h->ts  = ClockCycles();
    __atomic_store_n(&h->seq, seq, __ATOMIC_RELEASE);
    __atomic_store_n(&p->th->last_seq, seq, __ATOMIC_RELEASE);

    if (PAYLOAD <= p->th->copy_threshold) {
        lola_data_hdr_t dh = { LOLA_MSG_DATA, 0, seq, h->ts, PAYLOAD, 0 };
        iov_t iov[2];
        SETIOV(&iov[0], &dh, sizeof dh);
        SETIOV(&iov[1], s, PAYLOAD);
        for (int i = 0; i < p->n_coids; i++)
            MsgSendvs(p->coid[i], iov, 2, NULL, 0);
    } else {
        for (int i = 0; i < p->n_coids; i++)
            MsgSendPulse(p->coid[i], p->prio[i], LOLA_PULSE_DATA, (int)seq);
    }
    p->sent++;
}

static void pub_eos(pub_t *p)
{
    pub_refresh_subs(p);
    for (int i = 0; i < p->n_coids; i++)
        MsgSendPulse(p->coid[i], p->prio[i], LOLA_PULSE_EOS, 0);
}

/* CSV: t_s,can_id_hex,dlc,data_hex[,...]   lines starting with '#' or 't' are skipped */
static int load_trace(const char *path, frame_t *fr, int max)
{
    FILE *fp = fopen(path, "r");
    if (!fp) { perror(path); return -1; }
    char line[256];
    int n = 0;
    while (n < max && fgets(line, sizeof line, fp)) {
        if (line[0] == '#' || line[0] == 't' || line[0] == '\n') continue;
        char idhex[16], dhex[24];
        double t;
        unsigned dlc;
        if (sscanf(line, "%lf,%15[0-9A-Fa-f],%u,%23[0-9A-Fa-f]", &t, idhex, &dlc, dhex) != 4) continue;
        frame_t *f = &fr[n];
        memset(f, 0, sizeof *f);
        f->t = t;
        f->can_id = (uint32_t)strtoul(idhex, NULL, 16);
        f->dlc = (uint8_t)(dlc > 8 ? 8 : dlc);
        for (int i = 0; i < f->dlc && dhex[2 * i] && dhex[2 * i + 1]; i++) {
            char b[3] = { dhex[2 * i], dhex[2 * i + 1], 0 };
            f->data[i] = (uint8_t)strtoul(b, NULL, 16);
        }
        n++;
    }
    fclose(fp);
    return n;
}

static int64_t now_ns(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (int64_t)ts.tv_sec * 1000000000LL + ts.tv_nsec;
}

static void ns_to_ts(int64_t ns, struct timespec *ts)
{
    ts->tv_sec  = (time_t)(ns / 1000000000LL);
    ts->tv_nsec = (long)(ns % 1000000000LL);
}

static int cmp_double(const void *a, const void *b)
{
    double x = *(const double *)a, y = *(const double *)b;
    return (x > y) - (x < y);
}

int main(int argc, char *argv[])
{
    setvbuf(stdout, NULL, _IOLBF, 0);
    if (argc < 2) {
        printf("usage: %s <trace.csv> [prio=21] [threshold=16384] [spin_us=1000] [max_s=0]\n", argv[0]);
        return EXIT_FAILURE;
    }
    const char *path = argv[1];
    int prio          = argc > 2 ? atoi(argv[2]) : 21;
    uint32_t thr      = argc > 3 ? (uint32_t)atoi(argv[3]) : LOLA_COPY_THRESHOLD;
    int spin_us       = argc > 4 ? atoi(argv[4]) : 1000;
    double max_s      = argc > 5 ? atof(argv[5]) : 0.0;

    printf("============================================\n");
    printf(" CAN trace replay node for lola_mw\n");
    printf(" trace: %s\n", path);
    printf("============================================\n");

    frame_t *fr = malloc(sizeof(frame_t) * MAX_FRAMES);
    double *lat = malloc(sizeof(double) * MAX_FRAMES);
    if (!fr || !lat) { fprintf(stderr, "out of memory\n"); return EXIT_FAILURE; }
    int n = load_trace(path, fr, MAX_FRAMES);
    if (n <= 0) { fprintf(stderr, "no frames in %s\n", path); return EXIT_FAILURE; }
    if (max_s > 0) { int k = 0; while (k < n && fr[k].t <= max_s) k++; n = k; }
    printf("[REPLAY] %d frames, %.1f s of CAN traffic\n", n, fr[n - 1].t - fr[0].t);

    struct sched_param sp;
    memset(&sp, 0, sizeof sp);
    sp.sched_priority = prio;
    pthread_setschedparam(pthread_self(), SCHED_RR, &sp);
    mlockall(MCL_CURRENT | MCL_FUTURE);

    int bcoid = broker_connect();
    if (bcoid == -1) return EXIT_FAILURE;
    pub_t speed, temp;
    if (pub_open(&speed, bcoid, "speed", thr) || pub_open(&temp, bcoid, "temp", thr))
        return EXIT_FAILURE;
    printf("[REPLAY] topics 'speed' (0x101) and 'temp' (0x2A0) advertised, prio=%d, spin=%d us\n",
           prio, spin_us);
    /* wait (max 60 s) until brake_ecu + hmi_speed (speed) and hmi_temp (temp) have joined */
    for (int w = 0; w < 600; w++) {
        if (speed.th->n_subs >= 2 && temp.th->n_subs >= 1) break;
        if (w % 20 == 0)
            printf("[REPLAY] waiting for subscribers... speed %u/2  temp %u/1\n",
                   speed.th->n_subs, temp.th->n_subs);
        usleep(100 * 1000);
    }
    printf("[REPLAY] subscribers: speed=%u temp=%u -> starting replay\n",
           speed.th->n_subs, temp.th->n_subs);
    sleep(1);

    unsigned other = 0;
    int nlat = 0;
    const int64_t t0 = now_ns() + 100000000LL;          /* start 100 ms from now */
    const double tbase = fr[0].t;
    FILE *lf = fopen("/tmp/replay_timing.csv", "w");
    if (lf) fprintf(lf, "# %s replay timing\nidx,can_id,t_sched_s,late_us\n", path);

    for (int i = 0; i < n; i++) {
        int64_t target = t0 + (int64_t)((fr[i].t - tbase) * 1e9);
        int64_t wake = target - (int64_t)spin_us * 1000LL;
        if (wake > now_ns()) {
            struct timespec ts;
            ns_to_ts(wake, &ts);
            while (clock_nanosleep(CLOCK_MONOTONIC, TIMER_ABSTIME, &ts, NULL) == EINTR) {}
        }
        while (now_ns() < target) {}                    /* fine wait to the deadline */
        double late = (double)(now_ns() - target) / 1000.0;

        if (fr[i].can_id == 0x101)      pub_frame(&speed, &fr[i]);
        else if (fr[i].can_id == 0x2A0) pub_frame(&temp, &fr[i]);
        else { other++; continue; }

        lat[nlat++] = late;
        if (lf) fprintf(lf, "%d,%03X,%.6f,%.2f\n", i, fr[i].can_id, fr[i].t - tbase, late);
        if ((i + 1) % 5000 == 0)
            printf("[REPLAY] %d / %d frames  (t=%.1f s)\n", i + 1, n, fr[i].t - tbase);
    }
    if (lf) fclose(lf);
    usleep(100 * 1000);
    pub_eos(&speed);
    pub_eos(&temp);

    double sum = 0.0;
    for (int i = 0; i < nlat; i++) sum += lat[i];
    qsort(lat, (size_t)nlat, sizeof(double), cmp_double);
    printf("[REPLAY] RESULT frames=%d speed=%u temp=%u skipped=%u subs(speed)=%d subs(temp)=%d\n",
           nlat, speed.sent, temp.sent, other, speed.n_coids, temp.n_coids);
    if (nlat > 0)
        printf("[REPLAY] RESULT timing error: min=%.1f avg=%.1f p99=%.1f max=%.1f us  (log: /tmp/replay_timing.csv)\n",
               lat[0], sum / nlat, lat[(int)(0.99 * (nlat - 1))], lat[nlat - 1]);
    name_close(bcoid);
    free(fr);
    free(lat);
    return EXIT_SUCCESS;
}
