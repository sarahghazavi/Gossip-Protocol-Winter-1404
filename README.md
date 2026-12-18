# Gossip Protocol (UDP) - P2P Dissemination & Analysis

**Design and Implementation of a UDP-based Gossip Protocol**

> Developed by *Sara Ghazavi*
> Sharif University of Technology — Winter 1404

---

## 📝 Description

This repository contains a **UDP-based Gossip protocol implementation** for **peer discovery** and **scalable information dissemination** in a P2P network. Messages are encoded as **JSON over UDP**, and the design follows standard gossip ideas (random fanout forwarding + TTL + seen-set deduplication) to provide **high reachability with low overhead**. 

The project includes:
- A runnable node implementation (`node.py`) using **asyncio** for non-blocking networking and periodic tasks.
- A measurement pipeline to compute **convergence time** (time to reach ~95% of nodes) and **message overhead** from logs.
- A **hybrid push/pull** extension using **IHAVE/IWANT** to reduce redundant transfers.

---

## ⚙️ Protocol Overview

### Message format (JSON over UDP)
Each packet follows a common header (version, msg_id, msg_type, sender info, timestamp, ttl) plus a payload.

### Core message types
- **HELLO**: introduce a node and its capabilities
- **GET_PEERS / PEERS_LIST**: discovery & neighbor list exchange
- **PING / PONG**: periodic liveness checking + failure handling
- **GOSSIP**: broadcast application data using **fanout** forwarding and **TTL** decay
- *(Hybrid mode)* **IHAVE / IWANT**: pull missing message IDs and fetch only what’s needed

### Reliability mechanisms
- **Set-Seen** (bounded / LRU-style) to ignore duplicates and prevent infinite rebroadcast
- **TTL** decrement per hop to stop infinite spreading
- **PeerList management** with limits, timeouts, and replacement policies

---

## 🧩 Implementation Notes

### Node runtime (`node.py`)
- UDP datagram endpoint + event-driven processing using `asyncio`
- Periodic loops for:
  - peer discovery (requesting peers)
  - liveness checks (PING/PONG)
  - optional stdin-driven message injection

### Configurable parameters
The following are exposed via CLI to support experimentation: **fanout**, **ttl**, **peer-limit**, **ping-interval**, **peer-timeout**, plus discovery knobs.

---

## 📊 Evaluation (Convergence & Overhead)

The analysis pipeline runs multiple experiments across different network sizes and seeds, injects a GOSSIP message, and extracts:
- **Convergence time** (≈ time until ~95% nodes receive the message)
- **Overhead** (total sent messages including control/data until that point)

---

## Requirements

Python 3.11+ is sufficient for the UDP nodes and regression tests; they have no
third-party dependencies. Run the following commands from the repository root:

```bash
git clone https://github.com/sarahghazavi/Gossip-Protocol-Winter-1404.git
cd Gossip-Protocol-Winter-1404
```

## 🚀 Quick Start

### Run a single node
```bash
python3 phase1-3/node.py --port 9000 --fanout 3 --ttl 8 --peer-limit 20 --ping-interval 2 --peer-timeout 6 --seed 42
```

### To join via a seed/bootstrap node
```bash
python3 phase1-3/node.py --port 9001 --bootstrap 127.0.0.1:9000
```

---

### Hybrid node (phase 4)

In two terminals, start a seed and a peer using the same mode:

```bash
python3 phase4/node.py --port 9100 --mode hybrid
python3 phase4/node.py --port 9101 --mode hybrid --bootstrap 127.0.0.1:9100
```

Type `gossip chat hello` into a running node to inject a message. The node
listens only on loopback; these commands demonstrate a local simulation.
Stop interactive nodes with Ctrl+C.

## Automated tests

```bash
python3 -m unittest discover -s tests -v
```

The tests start three local UDP nodes for phase 1–3 push, phase 4 push, and
phase 4 hybrid. They verify peer discovery, delivery to all nodes, and duplicate
suppression. Temporary logs are removed and only the child processes created
by each test are stopped. CI runs the same tests on Python 3.11 and 3.12.

## Reproducing experiments

Plotting requires optional dependencies:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements-analysis.txt
python3 phase1-3/phase3.py --ns 10 --seeds 42
python3 phase1-3/draw_chart.py --summary-csv results/phase3/summary_results.csv --out-dir results/phase3
python3 phase4/phase4_part1.py --ns 10 --seeds 42
```

The runners resolve `node.py` relative to their own file and use the current
Python interpreter. New CSVs, logs, and plots go under ignored `results/`.
The phase 3 runner manages its own child processes and does not issue a global
`pkill`. Full experiment sweeps can take several minutes or longer.

## Recorded results

Selected summaries and charts from the original experiment runs are preserved
under `docs/results/`; raw process logs and per-run output are excluded from
the current source tree. Historical commits retain the original outputs.
These are archived measurements, separate from the small live regression tests.

| Phase 4 mode, 100 nodes | Successful runs | Mean convergence to 95% | Mean sends until 95% |
|---|---:|---:|---:|
| Push | 5/5 | 74.8 ms | 420.2 |
| Hybrid | 5/5 | 78.8 ms | 426.2 |

Source: [phase 4 summary CSV](docs/results/phase4/summary_results.csv).
These local measurements depend on workload, timing and machine; they do not
establish that hybrid mode will improve convergence or overhead in every case.

![Phase 4 convergence](docs/results/phase4/convergence_push_vs_hybrid.png)

![Phase 4 overhead](docs/results/phase4/overhead_push_vs_hybrid.png)

## 🛠 Technical Stack

- **Language:** Python
- **Networking:** UDP sockets (asyncio datagram protocol)
- **Encoding:** JSON messages
- **Data structures:** bounded Seen-set (LRU), peer state dataclass

---

## 👩‍💻 Author

**Sara Ghazavi**

Sharif University of Technology

Course: Computer Networks – Winter 1404
