# The `ntb` backend's protocol (layout version 4)

This page specifies what pushseg's `ntb` backend keeps in NTB memory and how
nodes use it, so that another implementation (another operating system, a
bare-metal program, an FPGA) can be a node on the same links. The reference
is `src/backends/ntb.cpp`. Underneath, each link follows ntb-lab's
[ntb_seg link protocol](https://github.com/oguzhankynk/ntb-lab/blob/main/docs/protocol.md):
a handshake, one memory window per direction, doorbells. This page starts
where that one ends: each node has a **local segment** its peers write, and
sees each peer's local segment as a **remote segment**.

Requirement words: **must** is needed to interoperate; **should** is what the
reference does.

## 1. Conventions

- A **word** is 64 bits, little-endian, 8-byte aligned (the reference uses
  the host's byte order, so it is little-endian on the x86 hosts it runs on). Every access to a
  remote segment by this protocol is one aligned 8-byte load or store.
- Offsets are in bytes from the start of a **partition** (section 2).
- **N** is the number of processes per node (`processes`, 1 to 16), the same
  on every node. **K** is the number of links of a node (1 to 8, one per
  peer node); it may differ between nodes.
- An **endpoint** is packed into a word as `node | app << 16 | inst << 24`
  (node 16 bits, app 8, inst 8).
- A **generation** is a 32-bit value, never 0.

## 2. Partitions

A node's local segment of size `S` is cut into N partitions of
`P = floor(S / N / 4096) * 4096` bytes; partition `p` starts at `p * P`. Each
process of the node owns one partition (it claims it with a node-local lock;
how is not part of the protocol). A node with several links has one local
segment behind all of them.

A writer computes the peer's partition size the same way from the **usable**
remote segment size (the size the peer announced, capped by the writer's own
outbound window; see the link protocol), and must find it in the partition
header (`PART`). If it differs, the nodes were set up with different segment
sizes or N, or the writer's window is smaller than the peer's segment, and
the writer must not use that peer.

## 3. Partition layout

| Offset | Size | Content |
|---|---|---|
| 0 | 4 KiB | Header |
| 4096 | 4 KiB | Directory: 128 entries of 32 bytes |
| 8192 | K × N × 2 KiB | Mailboxes |
| `HEAP` | to the end | Segment memory |

`HEAP = max(16384, round_up(8192 + K × N × 2048, 4096))`, with the owner's K.

### Header

| Word | Name | Content | Written by |
|---|---|---|---|
| 0 | MAGIC | `0x42544E4753555050`; 0 while the partition is not in use | owner |
| 1 | GEN | `4 << 32 \| process generation` (4 = layout version) | owner |
| 2 | OWNER | the owner's endpoint | owner |
| 3 | PROCS | N | owner |
| 4 | PART | P, the partition size | owner |
| 5 | LINKS | K | owner |
| 6–7 | — | 0 | |
| 8 + k (k < 8) | PEER[k] | node behind the owner's link k, plus 1; 0 = not known | owner |
| 16 + 16k + q | CREDIT[k][q] | `session generation << 32 \| read count` | partition q of the node in PEER[k]; the owner resets it when it starts a session (section 4) |

The **process generation** must differ between two starts of a process in the
same partition (the reference mixes the time and the process id, and sets bit
0).

### Directory entry `i` (at 4096 + 32 i)

| Word | Content |
|---|---|
| 0 | `key \| exported << 32` (key: the 32-bit segment key; exported: bit 32) |
| 1 | offset of the segment in the partition |
| 2 | size in bytes; 0 = entry unused |
| 3 | allocation number (counts up per allocation) |

### Mailbox `(k, j)` (at 8192 + (k × N + j) × 2048)

Filled by partition `j` of the node in PEER[k]: 64 slots of 32 bytes. Slot
`s` is at `+ 32 s`:

| Word | Content |
|---|---|
| 0 | sequence number `n` (1, 2, 3 … within a session); notice `n` is in slot `(n − 1) mod 64` |
| 1 | `key \| session generation << 32` |
| 2 | immediate value |
| 3 | `type \| sender endpoint << 8` (type: 1 interrupt, 2 connect, 3 disconnect; a receiver ignores other types, which a newer sender may use) |

## 4. Procedures

### Starting a process (owner)

1. Claim partition `p`. P must be at least `HEAP + 4096`; otherwise the
   segment is too small for N and K and the process does not start.
2. Write MAGIC = 0; then zero words 3 up to `HEAP` (header, directory,
   mailboxes).
3. Write PROCS, PART, LINKS, OWNER, then GEN with a new process generation,
   then MAGIC **last**.

### Learning the peer table (owner)

For each link `k` whose peer is ready (and whose usable remote size gives a
partition of at least 20 KiB), read any partition header of the remote
segment that has MAGIC set, take the node from its OWNER word and write
PEER[k] = node + 1. Every partition of a node is owned by that node, so any
one will do. Write PEER[k] = 0 when link `k` goes down; learn it again when it
is back.

### Allocating, exporting, freeing a segment (owner)

- Allocate: take memory at or after `HEAP` (the reference aligns to 4 KiB and
  zeroes it), take an unused directory entry, and write words 3, 1, 2, then
  0 (with exported = 0), in that order.
- Export: write word 0 with exported = 1. Unexport: exported = 0.
- Free: write word 0 = 0, then word 2 = 0. If a peer still imports the segment
  (a connect without a matching disconnect), the memory must not be reused
  until that peer disconnects or is lost.

### Importing a segment (writer)

1. Find the link to the owner's node: the first entry of **our** peer table
   that names it (`PEER[k] = node + 1`). Call it link `L`.
2. The peer must be ready on link `L`. On its remote segment, find the
   partition `q < N` whose MAGIC is set and whose OWNER is the owner's
   endpoint.
3. Check GEN's high word = 4, PROCS = our N, PART = the partition size we
   computed, and LINKS in 1 … 8.
4. Find our own node in **the owner's** peer table: the first `a` with
   PEER[a] = our node + 1. If there is none, the owner has not learnt us yet:
   try again later. `a` is our **mailbox area** at the owner.
5. Find the first directory entry whose word 0 has our key and a non-zero
   high word (exported). Read words 0, 3, 1, 2, then words 0 and 3 again; if
   either changed, the import fails for now and is tried again later. The
   segment must lie in `[HEAP, P)` (with the owner's K).
6. Send a **connect** notice (below) **before** writing into the segment.

The import belongs to a **session**: the owner's process generation (GEN's
low word, read in step 3) and the link generation of link `L` at that time.
The import is dead, and the writer stops using it and reports it
disconnected, when either changes, when the peer is no longer ready on `L`,
or when the owner partition's MAGIC is no longer set.

### Sending a notice (writer, process in partition `p`)

To partition `q` of the owner, through link `L`, into mailbox `(a, p)`:

1. **Session.** For each (link, owner partition) the writer keeps a sequence
   counter and a **session generation**. When the import's session differs
   from the last one used there, start a new session: counter = 0, a new
   session generation (32 bits, not 0, and different from the previous one
   with this owner partition; the reference hashes the process generation,
   the owner's generation and the link generation, so a repeat is possible
   but very unlikely), and write our own CREDIT[L][q] =
   `session generation << 32`.
2. **Flow control.** `read` = the low word of our CREDIT[L][q] if its high
   word is the current session generation, else 0. The number of unread
   notices is `counter − read` (32-bit arithmetic). While it is 64 or more,
   wait; the reference waits up to `interrupt_timeout_ms`, then fails the
   send (nothing is written, the caller sees it disconnected).
3. **Write the slot** `counter mod 64` of mailbox `(a, p)` in partition `q` of
   the remote segment: words 1, 2 and 3; then make them visible (drain
   write-combining buffers); then word 0 = `counter + 1`; increment the counter.
4. **Ring** doorbell bit `q` on link `L` (which orders the slot before the
   doorbell, see the link protocol).

Data written into the segment before an interrupt notice must be visible
before the notice's word 0 (the same ordering, plus completed DMA). A notice
is never overwritten before it is read: a send either writes its slot or
fails.

### Receiving notices (owner, process in partition `p`)

On any doorbell, any link event and at least every 200 ms (doorbells merge,
and one may be rung for another process of the node), for each link `k`:
first check the link (see "Link loss"), **then** look at its mailboxes, so a
bounce is handled before the notices of the sessions that follow it. For
every mailbox `(k, j)`, keep a sequence counter `c` and a session generation
`g` (both 0 at start):

1. **Take.** While slot `c mod 64` has word 0 = `c + 1` and word 1's high
   word = `g` (or `g` = 0 and it is not 0): take the notice, set `g` to its
   session generation, `c = c + 1`.
2. **New session.** Otherwise, if slot 0 has word 0 = 1 and a session
   generation not 0 and not `g`: the sender started a new session (it
   restarted, or the link bounced). If `g` was not 0, everything imported by
   the old session's sender is lost. Set `c = 0`, `g` = the new one, and go on
   taking.
3. **Credit**, before acting on the notices: in the remote segment of link
   `k`, partition `j`'s header, find our node in its peer table (`m`) and write
   CREDIT[m][p] = `g << 32 | c`. Write it when `c` changed since the last
   credit, and after a new session even if `c` is 0. If partition `j` has no
   MAGIC, skip it; if our node is not in its peer table yet, try again on a
   later pass.
4. **Deliver** in order: interrupt → the application's event; connect → the
   sender imports the key; disconnect → it no longer does. An endpoint lives in
   one partition of one node at a time: if a notice comes from an endpoint
   that used another mailbox before, its old process is gone and everything
   it imported is lost.

An owner should take all mailboxes and write all credit before it delivers
anything, so a handler that sends notices itself cannot hold back another
sender's credit.

### Link loss (owner)

When link `k` was up with the peer ready and is no longer, or its link
generation changed since it was last seen up (a down-and-up that may have
arrived as one event), or its device went away: every import by the node in
PEER[k] is lost; skip the slots still waiting in mailboxes `(k, *)` for the
current sessions (they belong to dead imports); set PEER[k] = 0. Mailboxes
are not cleared: the senders' next sessions start at slot 0 with new session
generations.

### Stopping (owner)

Write MAGIC = 0. Writers then fail their next notice; a new process in the
partition starts a new process generation.

## 5. Limits of version 4

- One link per peer node; at most 8 links and 16 processes per node.
- N and the segment size must be the same on all nodes.
- Every node needs at least N application doorbells per link.
- A partition must hold `HEAP + 4096` bytes; a peer whose usable remote size
  gives partitions under 20 KiB is not used.
- With several links per node, the reference's shared segment is at most
  4 MiB, so every node should use the same size (at most 4 MiB).
- No remote reads beyond the header and directory reads above; segment data is
  only ever written remotely and read locally.

## 6. Checking an implementation

Use ntb-lab's mesh tests against the reference: two-node `t-pushseg.sh` and
`t-psmulti.sh`, three-node `t-mesh-pushseg.sh` (every process notifies every
process on the other nodes, with data, and one node reloads while the others
talk).
