# Results

## A. Raspberry Pi 4 (bare metal) — main results
**Hardware:** Raspberry Pi 4 Model B (4× Cortex-A72), QNX SDP 8.0, aarch64le, timer 54 MHz (18.5 ns).
Same benchmark binary source as the VM (`src/lola_bench_v21.c`), 5 repeats, **285 runs, 0 drops**.
Data: `data/bench_v21_rpi4_*.csv`, log: `logs/bench_v21_rpi4_console.txt`, figures: `figures/*_rpi4.*`.

### E1 — payload sweep, median (p99) µs
| Payload | SRR | IOV | ZC | ZC gain vs SRR / IOV |
|---|---|---|---|---|
| 16 B | 2.6 (3.4) | 3.4 (4.2) | 4.7 (5.4) | slower |
| 1 KB | 3.5 (4.1) | 4.3 (5.5) | 4.6 (5.3) | ≈ equal |
| 4 KB | 5.7 (6.4) | 7.5 (8.2) | 4.7 (5.3) | 1.2× / 1.6× |
| 64 KB | 23.2 (24.4) | 17.5 (18.6) | 4.7 (6.0) | 4.9× / 3.7× |
| 256 KB | 86.6 (103.0) | 47.0 (49.9) | 5.3 (8.4) | 16× / 9× |
| 1 MB | 993.6 (1038) | 689.7 (1104) | **7.9 (11.3)** | **126× / 87×** |

Zero-copy stays at 4.6–7.9 µs from 16 B to 1 MB. Crossover on the Pi is ≈1–4 KB (VM: ≈16–64 KB) → the copy threshold is platform-dependent and should be calibrated per target.

### E2 — fan-out, median µs (SRR / IOV / ZC)
| Subs | 1 KB | 64 KB |
|---|---|---|
| 1 | 3.1 / 4.2 / 4.6 | 23.2 / 17.5 / 4.7 |
| 2 | 10.0 / 11.6 / 6.0 | 41.9 / 38.7 / 6.9 |
| 4 | 17.2 / 20.3 / 8.2 | 61.0 / 60.2 / 8.8 |
| 8 | 31.9 / 37.1 / **11.2** | 144.4 / 140.1 / 111.3 |
At 8 subscribers × 64 KB, more subscribers than CPUs (4) each read 64 KB, so wake-ups queue behind other subscribers' reads.

### E3 — CPU stress (4 busy-loops at prio 10, 1 KB, 2 subs), median / p99 µs
| Condition | SRR | IOV | ZC |
|---|---|---|---|
| Idle, prio 10 | 10.0 / 11.3 | 11.6 / 14.1 | 6.1 / 7.6 |
| Stress, prio 10 | 3985 / 4012 | 3959 / 4014 | 1998 / 2012 |
| Stress, prio 20 (RT) | 9.5 / 11.3 | 11.6 / 13.7 | 7.8 / 10.8 |
RT priority keeps p99 at 11–14 µs under full CPU load (~370× lower than at normal priority).

### Middleware v3.1 demo on the Pi (`logs/demo_v3_1_rpi4_console.txt`, 2 runs)
brake_ecu (COPY, prio 21) avg 2.7 µs, p99 3.7–3.9 µs, max 6.7 µs · camera 256 KB (ZERO-COPY, prio 21) avg 3.4–3.5 µs, p99 4.5–5.7 µs · 0 drops. Worst case over all ~4,000 samples: 18.6 µs.

---

## B. QNX 8.0 on VMware, x86_64 (development)

**Test machine:** HP EliteBook 840 G3, Intel i5-6300U, 8 GB RAM, Windows 10 host, VMware Workstation 17,
QNX SDP 8.0 guest (`qnxvm`, 2 vCPUs, cycle clock 2.496 GHz).
**Latency** = time from the publisher's commit (`ClockCycles()`) until the data is available to the
subscriber. "Read" latency also includes reading every payload byte.

> All numbers below come from a virtual machine. Medians are reliable for comparing methods;
> p99/max values include host (Windows/VMware) noise. Bare-metal numbers on the Raspberry Pi 4 are pending.

## 1. Middleware demos
| Version | What it shows | Log |
|---|---|---|
| v1 | Zero-copy pub-sub works end to end: 330 samples, 0 drops, disconnect + shared-memory cleanup | `logs/demo_v1_console.txt` |
| v3 | Adaptive path selection is correct (CAN 16 B → COPY, camera 256 KB → ZERO-COPY), 0 drops | `logs/demo_v3_console.txt` |
| v3.1 | Priority-ordered fan-out: high-priority subscriber avg 28.8 → **9.6 µs**, p99 164.5 → **51.9 µs** | `logs/demo_v3_1_console.txt` |

v3.1 per-subscriber results:

| Subscriber | Path | Prio | Avg µs | p99 µs | Drops |
|---|---|---|---|---|---|
| brake_ecu (speed) | COPY | 21 | 9.6 | 51.9 | 0 |
| hmi_speed (speed) | COPY | 10 | 24.1 | 121.5 | 0 |
| hmi_temp (temp) | COPY | 10 | 8.9 | 25.0 | 0 |
| adas_fusion (camera) | ZERO-COPY | 21 | 27.2 | 458.0 | 0 |
| recorder (camera) | ZERO-COPY | 10 | 62.5 | 559.7 | 0 |

## 2. Benchmark v2.1 (285 runs, 0 drops)
Three transports with the same workload: **SRR** (copy, `MsgSend`), **IOV** (`MsgSendvs` + `MsgRead`),
**ZC** (proposed zero-copy). 300 samples + 50 warm-up per subscriber, 1 ms period, 5 repeats,
memory locked and pre-faulted. Values: median of the 5 per-repeat medians.

### E1 — payload sweep (1 subscriber)
| Payload | SRR µs | IOV µs | ZC µs | ZC gain vs SRR / IOV |
|---|---|---|---|---|
| 16 B | 16.5 | 11.7 | 15.1 | — |
| 1 KB | 9.0 | 10.7 | 14.4 | slower |
| 16 KB | 12.8 | 14.6 | 15.8 | ≈ equal |
| 64 KB | 24.8 | 18.8 | 14.0 | 1.8× / 1.3× |
| 256 KB | 99.7 | 52.2 | 15.5 | 6.4× / 3.4× |
| 1 MB | 452.3 | 231.2 | 27.2 | **16.6× / 8.5×** |

Including the full read: 1 MB → ZC 507 vs SRR 1103 vs IOV 833 µs (2.2× / 1.6×).

### E2 — fan-out (median µs)
| Subscribers | 1 KB: SRR / IOV / ZC | 64 KB: SRR / IOV / ZC |
|---|---|---|
| 1 | 9.0 / 10.6 / 15.6 | 26.0 / 20.2 / 13.5 |
| 2 | 14.4 / 18.0 / 21.2 | 47.4 / 35.7 / 24.6 |
| 4 | 24.8 / 29.5 / 30.0 | 99.2 / 89.8 / 51.1 |
| 8 | 43.7 / 69.4 / 55.5 | 164.8 / 190.6 / **95.3** |

### E3 — CPU stress (1 KB, 2 subscribers, one busy-loop per CPU at priority 10)
| Condition | SRR median / p99 | IOV median / p99 | ZC median / p99 |
|---|---|---|---|
| Idle, prio 10 | 15.5 / 91.5 | 23.2 / 172.7 | 34.5 / 175.1 |
| Stress, prio 10 | 30.4 / 4972 | 35.2 / 4974 | **1986** / 4978 |
| Stress, prio 20 (RT) | 6.6 / 27.4 | 8.1 / 33.2 | 8.5 / 31.0 |

Real-time priority cuts the p99 under load from about 5 ms to about 30 µs (~150–180×).

## Figures
- `figures/fig1_payload_latency` — E1, median latency vs payload
- `figures/fig2_fanout` — E2, (a) 1 KB, (b) 64 KB
- `figures/fig3_stress_priority` — E3, (a) median, (b) p99
- `figures/fig4_payload_read` — E1, latency including the full read

## Limitations
- Virtual machine only so far; worst-case numbers must be repeated on bare-metal hardware.
- Below ~16 KB, zero-copy is slower than copying (handled by the adaptive threshold).
- At 1 MB the zero-copy p99 varies (141–4410 µs): reading 1 MB takes ~0.5 ms, about half the
  1 ms publish period, so the next notification can wait behind the read.
- Fixed-size slots per topic; no dynamic allocator like the one in the base paper.
- CAN data is simulated; the ESP32 + CAN hardware path is not built yet.
