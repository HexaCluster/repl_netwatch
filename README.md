# repl_netwatch

Continuous monitoring of the PostgreSQL replication link between two nodes.

`repl_netwatch.pl` detects outages and degradations of the walsender ↔ walreceiver
replication stream. For each incident it gives a plain-language diagnosis of where
the problem most likely is: network, local PostgreSQL process, remote PostgreSQL
process, or slow standby. Its log stays compact, so it can run unattended for weeks.

It was written to investigate commit stalls on a PostgreSQL cluster using
synchronous replication. In that case the replication stream went silent for about
60 seconds in both directions while both nodes stayed healthy. Nothing showed up
until `wal_sender_timeout` fired.

- Single Perl script, standard modules only
- Low overhead, even on hosts with thousands of backends
- Works on both sides (primary and standby), including after a switchover

---

## Table of contents

- [How it works](#how-it-works)
- [Requirements](#requirements)
- [Installation](#installation)
- [Usage](#usage)
- [What is detected](#what-is-detected)
- [Diagnoses](#diagnoses)
- [The log](#the-log)
- [Options](#options)
- [Overhead](#overhead)
- [Operations](#operations)
- [Testing](#testing)
- [Known limitations](#known-limitations)
- [Authors](#authors)
- [License](#license)

---

## How it works

One instance runs on **each node**, with the IP address of **the other node**
(`--peer`). Every 2 seconds (default), it combines four views of the same link:

| Source | What is measured | Purpose |
|---|---|---|
| `ss -tinoe` on the TCP stream to the peer (port 5432) | Peer silence, retransmission timeout (RTO) expirations, retransmissions and DSACK duplicates, peer TCP window, Recv-Q / Send-Q, bytes received and read | See the actual TCP state of the replication stream |
| `ping` to the peer | IP reachability, rtt | Tell a **path outage** apart from a **single blocked stream** |
| `ethtool -S` on the local NIC carrying the stream | Receive drops per queue (e.g. vmxnet3 `pkts rx OOB`) | See packets dropped **before** they reach the kernel, invisible to `ss` and `sar` |
| `psql` (optional, `--pg-conn`) | Age of the last replication message, sessions waiting on `SyncRep`, unsent / unwritten WAL, stalled `write_lsn` | Measure the impact on PostgreSQL and locate the blockage |

The script automatically identifies the **walsender** (primary side) and the
**walreceiver** (standby side) owning the stream.

---

## Requirements

- Linux (used in production on RHEL 9, kernel 5.14; tested on Ubuntu 24.04)
- Perl with standard modules: `Getopt::Long`, `POSIX`, `Time::HiRes`
  (`perl-Getopt-Long` and `perl-Time-HiRes` packages on RHEL)
- `ss` (`iproute` / `iproute2` package)
- `ping` (`iputils` package)
- `ethtool` and `ip` (`ethtool` and `iproute` packages), for the NIC check
- `psql`, only if `--pg-conn` is used
- PostgreSQL 12 or later for the PostgreSQL check (`reply_time`);
  `reserved_connections` requires PostgreSQL 16
- Run as **root**, to identify the walsender/walreceiver and read
  `/proc/<pid>/stack`

---

## Installation

On **both nodes**:

```bash
install -m 755 repl_netwatch.pl /usr/local/bin/repl_netwatch.pl
install -m 644 repl_netwatch.service /etc/systemd/system/repl_netwatch.service
```

Edit `/etc/systemd/system/repl_netwatch.service` and set `--peer` to the IP of
**the other** node:

| Node | `--peer` |
|---|---|
| Primary | standby IP |
| Standby | primary IP |

### PostgreSQL check (optional, recommended)

Create a monitoring role on the primary (it is replicated to the standby):

```sql
CREATE ROLE probe LOGIN;
GRANT pg_monitor, pg_use_reserved_connections TO probe;
```

So that this role can still connect when `max_connections` is reached, reserve
some connections in `postgresql.conf` (PostgreSQL 16+, restart required):

```ini
reserved_connections = 5
```

Allow local connections for `probe` in `pg_hba.conf`, then pass to the script:

```
--pg-conn "host=/var/run/postgresql user=probe dbname=postgres"
```

### Start

```bash
systemctl daemon-reload
systemctl enable --now repl_netwatch
```

Check that the `[START]` line of the log shows the expected version:

```bash
grep START /var/log/repl_netwatch.log | tail -1
```

---

## Usage

```bash
# As a service
systemctl start|stop|restart|status repl_netwatch

# Manual run, with log lines copied to the terminal
repl_netwatch.pl --peer 192.0.2.20 -f

# Help
repl_netwatch.pl --help
```

Follow the alerts:

```bash
tail -f /var/log/repl_netwatch.log
grep -E '\[(OUTAGE|DEGRADED|END|STREAM)\]' /var/log/repl_netwatch.log
```

---

## What is detected

Each sample is classified **OK**, **DEGRADED** or **OUTAGE**:

| Check | DEGRADED | OUTAGE |
|---|---|---|
| Peer silence: time since the last packet received from the peer on the stream | ≥ 12 s | ≥ 20 s |
| Consecutive RTO expirations without ACK (≥ 200 ms each; the *tail loss probe* is not counted) | ≥ 2 | ≥ 3 |
| Real retransmissions: retransmissions minus DSACK duplicates, over a 60 s sliding window, **while new ones keep appearing** | ≥ 20 | — |
| Peer TCP window full: the peer acknowledges but no longer reads | ≥ 2 probes | — |
| Stuck local reader: data in Recv-Q and nothing read by the process (`bytes_received − Recv-Q` unchanged) | 3 samples | duration ≥ 20 s |
| Ping | 1 loss or rtt > 5 ms | 3 consecutive losses |
| Local NIC receive drops in one sample (all queues) | ≥ 50 | — |
| No replication connection | yes | — |
| PG: age of the last replication message | ≥ 12 s | ≥ 20 s |
| PG (primary): session waiting on `SyncRep`, seen over several samples in the same transaction | ≥ 1 s | ≥ 5 s |
| PG (primary): standby `write_lsn` stalled while WAL is pending | ≥ 1 s | ≥ 5 s |
| PG: `psql` error | yes | — |

Notes:

- **Peer silence.** The standby sends a status message at least every
  `wal_receiver_status_interval` (10 s by default), and the primary acknowledges
  it. On a healthy stream the silence therefore never exceeds about 10 s, even
  with no write activity.
- **Retransmissions.** A few isolated retransmissions are normal on a LAN: the
  *tail loss probe* sometimes resends a segment while the peer delays its ACK.
  The peer then reports the duplicate through DSACK, and these useless resends
  are excluded from the count. The incident only stays open while new real
  losses appear, so a single burst gives a short incident; the `[END]` line
  reports the total number of real retransmissions, including those of the
  window that led to the alert.
- **NIC receive drops.** On a virtual NIC, packets are dropped by the hypervisor
  when the guest has not refilled its receive ring in time (vCPU not scheduled,
  IRQ placement, ring size). These drops never reach the guest kernel: `sar` and
  `ss` do not see them, only the driver counters do. They concern all traffic of
  the NIC, not only the replication stream; the per-queue breakdown helps tell
  which queue (and which CPU) is affected.
- **`SyncRep` wait.** It is measured by successive observations of the same
  session (same pid, same `xact_start`), not with `query_start`. A long
  autocommit statement that waits only a few milliseconds for the standby
  therefore does not raise an alert. With a 2 s interval, the shortest wait that
  can be reliably detected is about 2 s.

---

## Diagnoses

The script appends a plain-language conclusion (`=> …`) based on the clues of the
sample:

| Diagnosis | Clues |
|---|---|
| Replication stream blocked while the peer answers ping (stream-specific outage: stateful device, LACP/teaming hash, …) | Silent stream or RTO expiring, ping OK |
| IP path to the peer is down | Stream blocked and ping KO |
| Data received but not read: local PostgreSQL process stuck? | Recv-Q not empty, nothing read by the process |
| Packets dropped by the local NIC before reaching the kernel (receive buffers exhausted: vCPU scheduling latency, IRQ placement, ring size?) | NIC receive drops ≥ threshold, TCP stream not silent |
| Peer acknowledges but no longer reads (zero window): remote PostgreSQL process stuck? | Peer TCP window at zero (`timer:(persist…)`) |
| WAL flushed but not sent by the walsender (walsender asleep: lost wakeup, fixed in PostgreSQL 16.16?); network healthy | `unsent > 0`, TCP stream healthy |
| WAL sent but not yet written/acknowledged by the standby (walreceiver busy, slow `fdatasync`?); network healthy | `unwritten > 0`, TCP stream healthy |

---

## The log

### Line types

| Tag | Content |
|---|---|
| `[START]` / `[STOP]` | Version, peer, interval, thresholds; clean stop |
| `[NIC]` | At startup: NIC watched, or why the NIC check is disabled |
| `[STREAM]` | Connection present at startup, **new connection** (reconnection), **connection closed** |
| `[DEGRADED]` / `[OUTAGE]` | `incident START`, `ESCALATION`, `ongoing (+Ns)`, with reasons, diagnosis and metrics |
| `[SNAP]` | At the start and escalation of an incident: raw `ss` output, pid, command line, `wchan`, kernel stack, process state of the walsender/walreceiver |
| `[END]` | Incident closed after 3 OK samples: duration, max level, max silence, reconnection yes/no, real retransmissions, NIC receive drops |
| `[SUMMARY]` | Every hour: samples, TCP rtt min/avg/max, lost pings, stream retransmissions, DSACK duplicates and real retransmissions, system retransmissions, NIC receive drops (top queues), max silence, incidents, reconnections, time spent DEGRADED and in OUTAGE |
| `[ERROR]` | `ss` failure (the sample is ignored, no false alert) |

### Metrics shown in an incident line

```
ping=0.21ms nic_rx_drops=+320(q5:+300,q0:+20)
[server 192.0.2.10:5432>192.0.2.20:50066 silence=0.0s unacked=1 backoff=0 persist=0
 retrans=0/1234(+0 dsack+0 real_window=0) rto=201 rtt=0.15 recvq=0 sendq=548]
pg=primary:age=0.0s:syncrep=0:obs=0.0s:unsent=0:unwritten=0:write_stalled=0.0s
```

| Field | Meaning |
|---|---|
| `nic_rx_drops=+N(qX:+n,…)` | NIC receive drops since the previous sample, with the busiest queues |
| `server` / `client` | Socket side: server = walsender (primary), client = walreceiver (standby) |
| `silence` | Seconds since the last packet received from the peer on this stream |
| `unacked` | Segments sent and not yet acknowledged |
| `backoff` | Consecutive RTO expirations in progress |
| `persist` | Zero-window probes (the peer no longer reads) |
| `retrans=a/b(+d dsack+s real_window=r)` | Ongoing / total retransmissions; delta since the previous sample; DSACK duplicates; real retransmissions over the window |
| `rto`, `rtt` | Retransmission timeout (ms), smoothed TCP rtt (ms, informative only) |
| `recvq`, `sendq` | Bytes waiting to be read by the process / to be sent |
| `age` | Age of the last replication message as seen by PostgreSQL |
| `syncrep`, `obs` | Sessions waiting on `SyncRep`; longest observed wait (lower bound) |
| `unsent`, `unwritten` | WAL flushed but not sent / sent but not written by the standby (bytes) |
| `write_stalled` | How long the standby `write_lsn` has not progressed while WAL is pending |

### Sample incident (stream-specific outage)

Illustrative excerpt, shortened:

```
[DEGRADED] incident START: stream …: 2 consecutive RTO expirations without ACK | ping=0.05ms […]
[OUTAGE]   ESCALATION (+1s): stream …: 3 consecutive RTO expirations without ACK => replication
           stream blocked while the peer answers ping (stream-specific outage: …)
[SNAP]       | <raw ss output>
[SNAP]       | pid=… cmd=postgres: walsender …
[SNAP]       | wchan: ep_poll
[OUTAGE]   ongoing (+12s): stream … silent for 13.0s; …
[STREAM]   connection closed …
[STREAM]   new connection server … (postgres: walsender …)
[END]      incident closed: duration=64s max_level=OUTAGE max_silence=60.1s reconnection=yes real_retrans=12 | …
```

### Sample incident (loss burst)

Illustrative excerpt, shortened:

```
[DEGRADED] incident START: stream …: +215 real retransmissions in this sample (216 over 60s,
           excluding DSACK) | …
[END]      incident closed: duration=6s max_level=DEGRADED max_silence=0.0s reconnection=no
           real_retrans=216 nic_rx_drops=0 | …
```

On the receiving node, the matching NIC drops show up at the same time:

```
[DEGRADED] incident START: NIC eth1: +320 receive drops in this sample (q5:+300,q0:+20)
           => packets dropped by the local NIC before reaching the kernel (…) | …
```

### Volume

| Situation | Volume |
|---|---|
| Normal operation | one `SUMMARY` line per hour, about 250 bytes: roughly 85 KB over 2 weeks |
| Incident | one line per sample for 2 min, then one per minute: about 5–10 KB per incident |
| Hard limit | rotation at 20 MB × 4 files: 80 MB at most |

---

## Options

| Option | Default | Purpose |
|---|---|---|
| `-p`, `--peer IP` | mandatory | IP of the other node (IPv4) |
| `-P`, `--port N` | 5432 | PostgreSQL port |
| `-i`, `--interval S` | 2 | Sampling interval (s, ≥ 0.5) |
| `-l`, `--log FILE` | `/var/log/repl_netwatch.log` | Log file |
| `--max-size MB` | 20 | Size of a log file before rotation |
| `--keep N` | 3 | Log files kept after rotation |
| `--summary S` | 3600 | Period of the `SUMMARY` lines |
| `--silence-warn S` / `--silence-crit S` | 12 / 20 | Peer silence (adapt to `wal_receiver_status_interval`) |
| `--backoff-warn N` / `--backoff-crit N` | 2 / 3 | Consecutive RTO expirations |
| `--retrans-warn N` / `--retrans-window S` | 20 / 60 | Real retransmissions over the window |
| `--rtt-warn MS` | 5 | Ping rtt |
| `--ping-crit N` | 3 | Consecutive lost pings |
| `--recvq-samples N` | 3 | Samples without reading before reporting a stuck reader |
| `--clear N` | 3 | OK samples needed to close an incident |
| `--detail-secs S` / `--repeat-secs S` | 120 / 60 | Per-sample detail at the start of an incident, then spacing |
| `--pg-conn CONN` | empty | Enables the PostgreSQL check through `psql` |
| `--syncrep-warn S` / `--syncrep-crit S` | 1 / 5 | `SyncRep` wait and stalled `write_lsn` (requires `--pg-conn`) |
| `--no-ping` | — | Disables ping (ICMP filtered) |
| `--iface NAME` | route to the peer | NIC watched for receive drops |
| `--nic-drop-warn N` | 50 | NIC receive drops in one sample → DEGRADED |
| `--no-nic` | — | Disables the NIC check |
| `-f`, `--foreground` | — | Also copy the log to standard output |
| `-V`, `--version` / `-h`, `--help` | — | Version / help |

Environment variables, for testing: `REPL_NETWATCH_SS`, `REPL_NETWATCH_PING` and
`REPL_NETWATCH_ETHTOOL` (a format with `%s` for the interface) replace the `ss`,
`ping` and `ethtool -S` commands used by the script.

---

## Overhead

- **No `ss -p`.** That option walks the file descriptors of **every** process,
  which takes seconds on a host with thousands of backends. The script uses the
  socket inode (`ss -e`) instead, and looks up the owning process only when a new
  connection shows up, reading only `wal*` processes (about 40 ms for 3,000
  processes). One `ss` call costs about 3 ms.
- **PostgreSQL check.** With `--pg-conn`, `psql` opens **one connection per
  sample** (about 1,800 per hour with the default interval), with
  `connect_timeout=2s` and `statement_timeout=2s`. These connections show up in
  the PostgreSQL log if `log_connections` is on.
- **Ping.** One ICMP packet per sample.
- **NIC check.** One `ethtool -S` call per sample (driver ioctl, a few ms).

---

## Operations

| Action | Command |
|---|---|
| Start / stop / restart | `systemctl start\|stop\|restart repl_netwatch` |
| Change options | Edit the unit, then `systemctl daemon-reload && systemctl restart repl_netwatch` |
| Upgrade the script | Replace `/usr/local/bin/repl_netwatch.pl`, then `systemctl restart repl_netwatch` |
| Reopen the log file | `systemctl reload repl_netwatch` (SIGHUP; does **not** reload the code) |

- **Stopping.** SIGTERM and SIGINT stop the script cleanly, with a final summary.
  A sample interrupted by the stop is ignored: it does not produce a false
  "connection closed".
- **One instance per node.** Stop any manual run (`pkill -f repl_netwatch.pl`)
  before starting the service, otherwise two instances will write to the same log.

### When an alert fires

1. **Read the diagnosis** (`=> …`): network, local process, remote process or
   standby?
2. **Compare both logs** (primary and standby) at the same time: do both nodes see
   the same thing?
3. **Look at the `[SNAP]` lines**:
   - `ss`: `timer:(on,…,N)` (retransmissions) or `timer:(persist,…)` (zero window);
   - `wchan` / `stack`: where the walsender/walreceiver is waiting (`ep_poll` =
     normal network wait, `fdatasync` / `folio_wait_bit` = disk write);
   - `state`: `S` (sleeping), `D` (disk wait), `T` (stopped).
4. **Check the `[END]` line**: duration, max level, reconnection.

---

## Testing

Tested against a real PostgreSQL 16 synchronous replication setup and against
simulated streams. Faults were injected with `iptables` (drops, random loss) and
`SIGSTOP`.

| Scenario | Result |
|---|---|
| Real PG 16 synchronous replication, stream cut with iptables | OUTAGE in 2 s, 8 s before PostgreSQL's own timeouts; reconnection tracked |
| Stream alone cut, ping OK | OUTAGE in 2 s, "stream-specific" diagnosis |
| IP path cut | OUTAGE in 1 s, "path down" diagnosis |
| walreceiver frozen | `SyncRep` wait and stalled `write_lsn` detected in 2 s, OUTAGE at 5 s, blockage located (`unwritten > 0`) |
| Frozen reader (SIGSTOP) | Detected in 4 s, `state: T` in the snapshot |
| 10 % data loss | DEGRADED after 9 s |
| Loss burst (50 % for 3 s) | DEGRADED for 5 s (instead of 62 s in 1.4), `real_retrans=41` in the `[END]` line |
| NIC receive drops (simulated vmxnet3 `ethtool -S` output, 8 queues) | +320 drops detected with per-queue breakdown; +10 below threshold only counted in the summary; Tx and `err`/`fcs` sub-counters ignored |
| 0.5 % loss; slow but alive reader; long autocommit statements; 3,000 processes | No false alert |
| Log rotation; Ctrl-C sent to the whole process group | OK |

---

## Known limitations

- **Silence thresholds.** They assume `wal_receiver_status_interval = 10s`;
  adapt them otherwise.
- **Ping.** Without ICMP (`--no-ping`), the distinction between "path down" and
  "stream alone blocked" is lost.
- **Peer TCP window full.** This case has only been verified on loopback, not on
  a real LAN.
- **NIC counters are driver specific.** The parser is validated on the vmxnet3
  format; for other drivers a generic heuristic sums receive counters named like
  drop/discard/miss/no-buffer/fifo, which may double count if a driver exposes
  both totals and per-queue values. Use `--no-nic` or tune `--nic-drop-warn` if
  needed. The NIC check is disabled automatically when no known counter exists
  (e.g. on loopback).
- **One peer, IPv4 only.**
- **Resolution limited by the interval.** A blockage shorter than the sampling
  interval is only seen if it overlaps a sample.

## Authors

- Gilles Darold.

## License

repl_netwatch is free software distributed under the PostgreSQL Licence.

Copyright (c) 2026, HexaCluster Corp.
