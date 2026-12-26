# Design

## Goal
A publish–subscribe middleware for an automotive sensor network that runs natively on the
QNX Neutrino RTOS. Large samples are delivered without copying (LoLa-style zero-copy), and
real-time topics keep bounded latency under CPU load.

## Processes
| Process | Role | QNX mechanisms |
|---|---|---|
| `broker` | Service discovery, topic table, subscriber lists | `name_attach("lola_broker")`, Send–Receive–Reply, `_PULSE_CODE_DISCONNECT` |
| publisher | Loans a slot, writes the sample in place, delivers it | `shm_open`/`mmap`, timer pulses, `MsgSendPulse` / `MsgSendvs` |
| subscriber | Receives a notification or a copy, reads the sample | `ChannelCreate`, `MsgReceive`, `MsgReply` |

## Control plane
1. The publisher sends `ADVERTISE {topic, slot_size, n_slots, copy_threshold}` to the broker.
   The broker creates one shared-memory object per topic: `/lola_<topic>`.
2. A subscriber sends `SUBSCRIBE {topic, pid, chid, prio}`. The broker keeps the subscriber in a
   linked list **sorted by priority** and copies it into a table in the shared-memory header.
   The table is protected by a sequence counter (odd = being written).
3. When a subscriber's connection closes, the broker gets `_PULSE_CODE_DISCONNECT` and removes it.
4. The publisher re-reads the table only when the sequence counter changes, and reconnects with
   `ConnectAttach`.

## Data plane
Shared memory per topic: `[topic header][slot headers][slot data ...]`. The ring depth is the QoS
depth; the oldest sample is overwritten.

- **Loan:** `seq = ++counter`, slot = `seq % n_slots`, slot `seq` is set to 0 ("being written").
- **Write in place:** the application fills the slot directly.
- **Commit:** store the timestamp (`ClockCycles()`), then the slot `seq` (release).
- **Deliver (adaptive, v3):**
  - `len <= copy_threshold` → **COPY**: one vectored message (`MsgSendvs`, header + slot) to each
    subscriber, highest priority first. No user-space copy on the publisher side.
  - `len > copy_threshold` → **ZERO-COPY**: one pulse per subscriber carrying `seq`, sent at the
    subscriber's priority. The subscriber reads the slot in place.
- **Validation (zero-copy):** the subscriber checks slot `seq` before and after reading
  (sequence lock). A mismatch means the slot was overwritten → counted as a drop.

## Design rules found by measurement
1. **Copy threshold = 16 KB.** Below about 16 KB, copying is cheaper than pulse + wake-up;
   above about 64 KB, zero-copy wins clearly (benchmark E1).
2. **Zero-copy notifications need real-time priority.** A pulse is asynchronous, so the kernel
   does not hand the CPU straight to the receiver the way a blocking `MsgSend` does. At normal
   priority under CPU load the median jumped to about 2 ms (benchmark E3).
3. **Priority-ordered fan-out.** The copy path delivers to subscribers one after another, so the
   list must be ordered by priority (v3.1 fix: 3× better for the high-priority subscriber).

## Mapping to the lab experiments
| Experiment | Used for |
|---|---|
| Exp 1–2 threads, mutex | benchmark processes, priority setting |
| Exp 3 thread-safe linked list | subscriber list per topic |
| Exp 4 producer–consumer | ring buffer idea (publisher → subscriber) |
| Exp 5 Send–Receive–Reply | ADVERTISE / SUBSCRIBE, copy baseline (SRR) |
| Exp 6 / 8 pulses | zero-copy notification |
| Exp 7 name lookup | broker discovery |
| Exp 9 IOV messaging | copy path of v3, IOV baseline |
| Exp 10 timer pulses | periodic publishing |

## Planned hardware (not built yet)
ESP32 sensor nodes (TWAI + SN65HVD230, CAN 500 kb/s) → ESP32 gateway → UART → Raspberry Pi 4
(QNX, `devc-serpl011`) → `can_gateway` process → middleware. The Raspberry Pi 4 BSP has no CAN
driver, so the UART gateway is the main path; an MCP2515 over SPI is a stretch goal.
