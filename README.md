# ConcurrentMessaging-Ada-Go-C

A concurrent message-passing system implemented in three languages — **Ada**, **Go**, and **C** — to compare each language's native concurrency model.

## Overview

N users send M messages each through a central server. The server delivers each message directly to the recipient (zero-buffer / rendezvous semantics) and ACKs the sender only after delivery is confirmed. The program prints a delivery log and a summary of totals per user.

```
[U1 SND] Sending msg #1 -> U3 | waiting for ACK...
[SERVER] U1 -> U3  (msg #1) | delivering...
[U3 RCV] Received from U1  (msg #1)
[SERVER] ACK U1 -> U3 msg #1 | total: 1
[U1 SND] ACK (msg #1).
```

## Architecture

Every implementation follows the same design:

```
  User 1 ──┐                     ┌── Receiver 1
  User 2 ──┤──► SERVER (FIFO) ───┤── Receiver 2
   ...      │                     │    ...
  User N ──┘                     └── Receiver N
```

Each user has two independent roles — **sender** and **receiver** — running concurrently so neither can block the other. The server is a single sequential bottleneck that guarantees ordered, acknowledged delivery.

## Language Comparison

| Concept | Go | Ada | C |
|---|---|---|---|
| Concurrency unit | goroutine | task | pthread |
| Server channel | unbuffered `chan` | `accept` rendezvous | mutex + condvar queue (Ticket FIFO) |
| Receiver channel | unbuffered `chan` | `accept Receive` entry | `RecvChan` (mutex + 2 condvars) |
| ACK mechanism | `chan struct{}` per request | implicit (rendezvous exits only after body completes) | `Ticket.acked` flag + condvar |
| Mutual exclusion | `sync.Mutex` | `protected` object | `pthread_mutex_t` |
| Barrier / WaitGroup | `sync.WaitGroup` | `protected Barrier` with guard | custom `Barrier` (mutex + condvar + broadcast) |
| Console safety | `sync.Mutex` | `protected Console` | `pthread_mutex_t` |
| Shutdown | `close(serverCh)` + finish channels | `terminate` alternative + `Finish` entry | `server_stop` flag + `finish` flag per channel |

### Key design notes

**Go** — The most concise implementation. Channels are first-class citizens; rendezvous is natural with unbuffered channels. Each user needs an inner goroutine for receiving because the outer goroutine blocks on `serverCh <-` and `<-deliveredCh`.

**Ada** — The most expressive for concurrency. Protected objects replace every mutex/condvar pair. Server rendezvous (`accept Send`) is a language primitive: the `accept` body executes atomously and the caller unblocks only when the body finishes, providing built-in ACK semantics.

**C** — The most explicit implementation. Every synchronisation mechanism is manual: a Ticket FIFO queue for the server (to preserve FIFO order), per-channel double condvar for zero-buffer delivery, and a reusable Barrier. No abstraction is implicit.

## Building & Running

### Go

```bash
go run main.go [N] [M]
# or
go build -o messaging && ./messaging [N] [M]
```

Requires Go 1.18+.

### Ada

```bash
gnatmake main.adb -o messaging_ada
./messaging_ada [N] [M]
```

Requires GNAT (e.g. `sudo apt install gnat` on Debian/Ubuntu).

### C

```bash
gcc -O2 -pthread -o messaging_c main.c
./messaging_c [N] [M]
```

Requires a POSIX-compliant system (Linux, macOS). On macOS replace `gcc` with `clang`.

### Arguments

| Argument | Default | Description |
|---|---|---|
| `N` | 5 | Number of users |
| `M` | 5 | Messages sent per user |

Total messages in flight: `N × M`.

## Example Output

```
$ go run main.go 3 2

[SERVER] Started.
[U1] Started.
[U2] Started.
[U3] Started.
...
=== SUMMARY ===
Users             : 3
Messages per user : 2
Total sent        : 6
Total delivered   : 6

  U1  received: 2
  U2  received: 3
  U3  received: 1
```

## File Structure

```
ConcurrentMessaging-Ada-Go-C/
├── go/
│   ├── main.go
├── c/
│   ├── main.c
├── ada/
│   ├── main.adb
└── README.md
```