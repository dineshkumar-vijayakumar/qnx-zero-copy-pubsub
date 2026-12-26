# QNX Zero-Copy Pub-Sub Middleware

A LoLa-inspired, **adaptive zero-copy publish–subscribe middleware** for the **QNX Neutrino RTOS**,
built for a CAN-based automotive sensor network. Small samples are copied; large samples stay in
shared memory, and only a short pulse is sent.

Built in Oct–Nov 2026 during my M.Tech in Embedded Systems at SRM Institute of Science and Technology;
published here in Dec 2026.
Author: **Dineshkumar V**

## Key results (Raspberry Pi 4, QNX 8.0, bare metal)
- **126× lower latency than copy-based `MsgSend` at 1 MB** (7.9 µs vs 994 µs median); zero-copy
  stays at 4.6–7.9 µs from 16 B to 1 MB.
- **~3× lower latency with 8 subscribers at 1 KB** (11.2 µs vs 31.9 µs).
- **Real-time priority keeps p99 at 11–14 µs under full CPU load** (vs ~4 ms at normal priority).
- Middleware demo: 256 KB camera frames delivered in **3.5 µs**, CAN topics in **2.7 µs**, 0 drops.
- **570 benchmark runs (Pi + VM), 0 dropped samples.**

Details: [`docs/results.md`](docs/results.md) · Design: [`docs/design.md`](docs/design.md)

![Latency vs payload (Raspberry Pi 4)](figures/fig1_payload_latency_rpi4.png)

## Architecture
```mermaid
flowchart LR
    P[Publisher] -- "ADVERTISE" --> B[Broker<br/>name_attach]
    S1["Subscriber, prio 21"] -- "SUBSCRIBE" --> B
    S2["Subscriber, prio 10"] -- "SUBSCRIBE" --> B
    B -- "priority-sorted subscriber table" --> M[("Shared memory per topic<br/>header + 16-slot ring")]
    P -- "loan slot, write in place, commit" --> M
    P -- "1st: <= 16 KB copy (MsgSendvs) or > 16 KB pulse with seq" --> S1
    P -- "2nd" --> S2
    S1 -- "read in place, check sequence lock" --> M
    S2 -- "read in place, check sequence lock" --> M
```
The broker is the control plane only. Data goes from the publisher straight to each subscriber,
highest priority first. Full design: [`docs/design.md`](docs/design.md).

## Features
- Broker with name-based discovery (`name_attach`) and priority-sorted subscriber lists
- Per-topic shared-memory ring: loan → write in place → commit
- **Adaptive transport:** copy (`MsgSendvs`) for ≤ 16 KB, zero-copy (pulse) above
- Priority-aware delivery (pulse priority = subscriber priority; RT publishers)
- Sequence-lock check so a subscriber detects overwritten samples
- Automatic cleanup when a subscriber exits (`_PULSE_CODE_DISCONNECT`)
- Benchmark comparing Send–Receive–Reply, IOV and zero-copy

## Repository layout
```
src/
  lola_mw_v3.c       middleware v3.1 (current): broker + publisher + subscriber + demo
  lola_mw_v1.c       middleware v1: zero-copy only
  lola_bench_v21.c   benchmark v2.1 (current): 5 repeats, E1/E2/E2b/E3
  lola_bench_v2.c    benchmark v2: first single run
  can_replay.c       CAN trace replay node (publishes recorded CAN frames into the middleware)
data/                benchmark CSVs (all runs + summary)
traces/              simulated and real-vehicle CAN traces used for the replay
figures/             paper figures (PNG 300 dpi + PDF)
logs/                console output of every run
scripts/             summarize.py, plot_figures.py, CAN trace scripts, run_replay.sh
docs/                design.md, results.md, can_trace_README.md
```
Each `.c` file is a complete program: all roles (broker, publisher, subscriber) are in one file,
selected by command-line arguments.

## Build
**Momentics IDE (what we used):** File → New → QNX Project → C → Executable → tick `x86_64`
(VM) and `aarch64le` (Raspberry Pi 4) → replace the generated `src/<name>.c` with the file from
`src/` → Build → Run on the target.

**Command line (QNX SDP 8.0 environment loaded):**
```sh
qcc -Vgcc_ntox86_64    -O2 -o lola_mw    src/lola_mw_v3.c       # VM
qcc -Vgcc_ntoaarch64le -O2 -o lola_mw    src/lola_mw_v3.c       # Raspberry Pi 4
qcc -Vgcc_ntox86_64    -O2 -o lola_bench src/lola_bench_v21.c
```

## Run
```sh
./lola_mw                          # full demo: broker, 3 publishers, 5 subscribers
./lola_mw broker
./lola_mw pub <topic> <can_id_hex> <period_ms> <count> [payload_bytes] [prio] [threshold]
./lola_mw sub <name> <topic> <priority>

./lola_bench                       # ~5 min, prints CSV lines
```
To regenerate the tables and figures from a benchmark log:
```sh
python3 scripts/summarize.py logs/bench_v21_console.txt
python3 scripts/plot_figures.py                                        # VM figures
python3 scripts/plot_figures.py data/bench_v21_rpi4_summary.csv _rpi4  # Pi figures
```

## Honest scope
- **Where the numbers come from:** Raspberry Pi 4 Model B with QNX SDP 8.0 (main results) and a QNX 8 VM on VMware (development). Every number above is in `data/` or `logs/`.
- **What 7.9 µs means:** it is the hand-off latency, the time until the subscriber is told the sample is ready. The subscriber then reads the 1 MB in place; that read takes about 1.85 ms (`rp50_med` in `data/bench_v21_rpi4_summary.csv`).
- **CAN by software trace replay, not a physical bus:** on the Pi, `src/can_replay.c` publishes CAN frames into the middleware from a simulated trace and a public real-truck CAN log (CSS Electronics, MIT licence), at their recorded time stamps. No frame went over a CAN transceiver. The two-node ESP32 + MCP2515 bus was not completed; those nodes only passed loopback tests. See [`docs/can_trace_README.md`](docs/can_trace_README.md).
- **Code maturity:** each program is a single C file; it is a measured prototype, not production-hardened code.

## Status
- [x] Middleware v1 (zero-copy), v3 (adaptive), v3.1 (priority-ordered fan-out)
- [x] Benchmark on QNX VM (285 runs)
- [x] Same benchmark on Raspberry Pi 4 (bare metal)
- [x] CAN trace replay on the Pi (simulated + public real-vehicle CAN log): brake_ecu 2.8–3.0 µs avg, 0 drops (`logs/can_replay_rpi4_console.txt`)
- [ ] Physical CAN bus (ESP32/MCP2515 nodes) — not built; CAN traffic emulated by trace replay
- [ ] IEEE conference paper

## References
1. X. Luo et al., "Flexible Zero-Copy IPC for Processing Chains in ROS 2," *IEEE Trans. Comput.-Aided Design Integr. Circuits Syst.*, vol. 45, no. 8, pp. 3985–3999, 2026.
2. M. Iorio et al., "Securing SOME/IP for In-Vehicle Service Protection," *IEEE Trans. Veh. Technol.*, vol. 69, no. 11, pp. 13450–13466, 2020.
3. S. Shreejith et al., "VEGa: A High Performance Vehicular Ethernet Gateway on Hybrid FPGA," *IEEE Trans. Comput.*, vol. 66, no. 10, pp. 1790–1803, 2017.

## License
MIT, see [`LICENSE`](LICENSE). The real-vehicle CAN log is from CSS Electronics (MIT licence).
