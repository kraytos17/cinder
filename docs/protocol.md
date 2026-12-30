# Cinder Wire Protocol v6

Binary, length-prefixed, request-response protocol over TCP. All multi-byte
integers on the wire are **big-endian** (network byte order). Persistence
formats use explicitly encoded little-endian integers.

## Frame Header

Every message begins with a fixed 7-byte header (`FrameHeaderSize` in the Go
codec; covered by byte-level tests).

| Offset | Size | Field         | Description |
|--------|------|---------------|--------------|
| 0      | 1    | `magic`       | `0xC1` — identifies a Cinder frame |
| 1      | 1    | `version`     | `0x06` |
| 2      | 1    | `opcode`      | Request: 1–20 (see [Opcodes](#opcodes)). Response: `0x00` |
| 3      | 4    | `payload_len` | Payload length in bytes, `uint32` |

**Limits and validation:**
- Max total message size: `K_MAX_MESSAGE_SIZE = 67,108,864` (64 MiB), enforced on
  both encode and decode. On decode, `payload_len` is checked against this
  bound before the body is read.
- `opcode` must fall in `1..22`; any other value is rejected as unknown.
  The range is contiguous with no gaps (asserted by test). Opcodes 21
  (`ADMIN_DRAIN`) and 22 (`COUNTER_ADJUST_RESULT`) were added after the v6
  freeze; servers that predate them reject those frames at parse time.

## Request Payload

All request opcodes share one field layout. `ttl_ms` and `expires_at_ms` are
only present when their corresponding flag bit is set, so byte offsets shift
depending on which flags are set.

| Field              | Size | Present when     |
|--------------------|------|-------------------|
| `flags`             | 1    | always |
| `ttl_ms`            | 4    | `flags & 0x01` |
| `expires_at_ms`     | 8    | `flags & 0x02` |
| `version`           | 8    | always |
| `writer_node_hash`  | 8    | always |
| `key_len`           | 4    | always |
| `key`               | N    | always (may be empty) |
| `val_len`           | 4    | always |
| `value`             | M    | always (may be empty) |
| `counter_delta`      | 8    | `COUNTER_ADJUST` only |
| `counter_decrement`  | 1    | `COUNTER_ADJUST` only (0 = increment, 1 = decrement) |
| `trace_id`          | 8    | `flags & 0x04` |
| `span_id`           | 8    | `flags & 0x04` |
| `auth_token`        | 32   | `flags & 0x08` |

- **`flags`** — bit 0: `has_ttl`; bit 1: `has_expires_at`; bit 2: `has_trace`; bit 3: `has_auth`; bit 4: `tombstone` (delete marker on `REPLICATE`/`HINT` — the value is empty and receivers apply a versioned delete).
- **`ttl_ms`** (`uint32`) — relative TTL in milliseconds. Sent by clients on
  `SET`; the server converts it to an absolute expiry using its own clock.
- **`expires_at_ms`** (`uint64`) — absolute wall-clock expiry (Unix epoch ms).
  Sent by the primary on `REPLICATE`/`HINT` so every replica expires the key
  at the same instant regardless of delivery delay. Go nodes retain the
  absolute expiry representation; expiry checks use the node's wall clock.

  Overflow guard: values above `MaxExpiresAtMs` (`MaxInt64 / 1,000,000`, about
  9.2 × 10¹² ms) are rejected before conversion to the implementation's
  nanosecond-resolution time representation.
- **`trace_id`** / **`span_id`** (`uint64` each) — correlation context, not
  tracing spans. TCP-server requests missing either ID receive a generated
  value; the response echoes the resulting context and replication fan-out
  propagates it. The decoder accepts the optional complete 16-byte trace tail
  and tolerates a truncated optional tail as described below. Do not use that
  tolerance as a mixed-version compatibility mechanism.
- **`auth_token`** (32 bytes) — HMAC-SHA256 authentication token. Both
  secrets require TLS at configure time (node tokens are replayable
  within their acceptance window). When
  `--shared-secret` is configured on the server, internal replication opcodes
  (REPLICATE, HINT, GOSSIP, ANTI_ENTROPY_*, COUNTER_MERGE, and
  COUNTER_ANTI_ENTROPY) must include a node token:
  `HMAC-SHA256(shared_secret, node_id + ":" + unix_seconds/10)`, truncated
  to 10-second windows for clock-skew tolerance. When `client_shared_secret`
  is configured, client opcodes (GET, SET, DEL, COUNTER_ADJUST, COUNTER_GET)
  and ADMIN_* must instead include a client token:
  `HMAC-SHA256(client_shared_secret, "cinder-client-v1")`. Two exceptions
  travel on the inter-node pool instead: PING probes also accept a node
  token from any known member, and GET_VERSIONED quorum votes also accept
  a node token from an alive or draining member. The wire field
  carries exactly one token; the opcode class selects which secret is
  verified. When secrets are not configured for an opcode class, the field is
  omitted and no authentication is performed for that class.
- **`version`** (`uint64`) — monotonic LWW version. Meaningful on
  `SET`/`REPLICATE`/`HINT`; `0` elsewhere.
- **`writer_node_hash`** (`uint64`) — stable per-node hash used to break LWW
  version ties. Meaningful on writes; `0` elsewhere.
- **`counter_delta`** (`uint64`) and **`counter_decrement`** (`uint8`) are
  appended after `value` on `COUNTER_ADJUST`; decrement must be 0 or 1.
  Counter state itself is encoded in `value` using the `CRDC` G/PN-Counter
  encoding. Counter adjustments are not safe to retry after a transport
  error: the owner may have applied the operation even if the response was
  lost. Replica state merge is safe to retry because it is idempotent.
- **`CAE1` bundle** (`COUNTER_ANTI_ENTROPY`) is `magic u32`, `entry_count u32`,
  then repeated `key_len u32`, key bytes, `state_len u32`, and serialized
  PN-Counter bytes. The complete bundle must fit `anti_entropy_fetch_bytes`;
  otherwise it is rejected/deferred intact to a later round. No LWW versions,
  tombstones, or cache values are included.

`ttl_ms` and `expires_at_ms` are mutually exclusive in practice: clients send
the former on writes, replication uses the latter.

## Opcodes

| Op | Name | Field usage |
|----|------|-------------|
| 1 | `GET` | `key` set; no `ttl`/`expires_at`; `value` empty |
| 2 | `SET` | `key` + `value` set; `ttl_ms` set for a relative TTL; `version`/`writer_node_hash` optionally carry LWW metadata |
| 3 | `DEL` | `key` set |
| 4 | `PING` | request: all fields empty/zero; response `value` = cluster config fingerprint (hex) when the server publishes one, empty for pre-fingerprint peers |
| 5 | `GOSSIP` | membership view in `value` — `;`-delimited `id@host:port:state:incarnation` entries, e.g. `node1@127.0.0.1:7000:alive:3;node2@127.0.0.1:7001:dead:7`, optionally followed by one `cfg:<fingerprint>` trailer entry (skipped by older parsers); `key` empty |
| 6 | `REPLICATE` | `key` + `value` set; `expires_at_ms` set when the primary computed an absolute expiry; `version` + `writer_node_hash` carry LWW metadata; `tombstone` flag set for versioned deletes (value empty) |
| 7 | `HINT` | same layout as `REPLICATE` (tombstone flag included) |
| 8 | `GET_VERSIONED` | `key` set; response carries `version` + `writer_node_hash` for LWW comparison (quorum reads, read repair) plus a `tombstone` flag when the key is deleted (no value) |
| 9 | `ANTI_ENTROPY_DIGEST` | initiator sends its group digest, later a bucket refinement for divergent groups (`key` = `bucket-refinement-v3`); see [Anti-Entropy Payloads](#anti-entropy-payloads) |
| 10 | `ANTI_ENTROPY_SYNC` | entries where the sender wins plus a needlist of key hashes where it loses (partner answers with entries); `key` empty |
| 11 | `ADMIN_INFO` | request: empty; response: `value` = JSON node info (node_id, port, capacity, store stats, config) |
| 12 | `ADMIN_CLUSTER` | request: empty; response: `value` = JSON membership array (id, host, port, state, incarnation); includes known dead/suspect nodes |
| 13 | `ADMIN_RING` | request: empty; response: `value` = JSON live ring stats (`self`, actual `vnodes_per_node`, live `nodes` with token/load stats, `rf`, `ring_version`, total load, load factor) |
| 14 | `ADMIN_COMPACT` | request: empty; response: `status` = OK on success |
| 15 | `ADMIN_CONFIG_RELOAD` | request: empty; response: `status` = OK on success |
| 16 | `ADMIN_SHUTDOWN` | request: empty; response: `status` = OK; the TCP server starts graceful shutdown after writing the response |
| 17 | `COUNTER_ADJUST` | client-only, owner-routed; `key`, `counter_delta`, `counter_decrement`; plain `OK` on success (read back with `COUNTER_GET`) |
| 18 | `COUNTER_MERGE` | internal-only; `key` + serialized PN-Counter state in `value`; receiver merges, never LWW-replaces |
| 19 | `COUNTER_GET` | client read; response `value` is serialized PN-Counter state, `NotFound` if absent |
| 20 | `COUNTER_ANTI_ENTROPY` | internal counter repair; request/response `value` uses a bounded `CAE1` bundle of `[key, PN-Counter state]` entries |
| 21 | `ADMIN_DRAIN` | request: empty (progress query) or JSON `{"timeout_ms": N}` to start; response: JSON `{"state": "idle|draining|drained|timed-out", "remaining_keys": N}`. Added after the v6 freeze; servers that predate it reject the frame at parse time. See [Graceful Drain](#graceful-drain) |
| 22 | `COUNTER_ADJUST_RESULT` | same request body as opcode 17; on success response `value` is the signed post-adjust `int64` encoded as 8 big-endian bytes. Opcode 17 remains bodyless. |
| 23 | `HELLO` | request: empty; response `value` = `[protocol_version u8][features u64BE][max_frame u32BE][node_id][cluster_fingerprint]` (length-prefixed strings). Capability negotiation for the additive opcodes below; pre-Phase-6 servers reject the frame at parse time |
| 24 | `MULTI_GET` | `value` = key list (`[u32BE len][key]` repeated); response `value` = `[u32BE count]` then per key `[status u8][u32BE len][value]`; `NotReady` items carry the owner id as value |
| 25 | `MULTI_SET` | `value` = entry list (`[u32BE klen][key][u32BE vlen][value]` repeated), `ttl_ms` applies to all; response `value` = `[u32BE count][status u8...]` per key |
| 26 | `MULTI_DEL` | `value` = key list as opcode 24; response `value` = status list as opcode 25 |
| 27 | `SET_IF_VERSION` | conditional write: lands only when the current stamp equals `version`/`writer_node_hash` (both zero = only-if-absent); success response carries the new stamp, mismatch is `PreconditionFailed`. Owner-serialized against other CAS ops |
| 28 | `EXPIRE` | `key` + `ttl_ms` > 0; sets expiry on a live key (replicates as a write); `NotFound` when absent |
| 29 | `TTL` | response `value` = remaining TTL as signed ms in 8 big-endian bytes (`-1` = no expiry); `NotFound` when absent |
| 30 | `PERSIST` | clears a live key's TTL; `NotFound` when absent |
| 31 | `SCAN` | node-local page: `key` = cursor (empty = start), `value` = `[u32BE prefixLen][prefix][u32BE limit]`; response `value` = `[u32BE cursorLen][cursor][u32BE count]` then `[u32BE len][key]` repeated; empty cursor = exhausted |

Counter opcodes (17–20, 22) reject `ttl_ms`, `expires_at_ms`, `tombstone`,
`version`, and `writer_node_hash` at parse time with `InvalidArgument`:
counters are CRDT state, not cache entries, so TTL would silently discard
increments and LWW metadata would confuse merge with version ordering.
There is no counter delete or TTL opcode; see `CONSISTENCY.md` deletes
section for the local-only remove and quiesced-reset procedure.

Admin opcodes (11-16, 21) bypass ring ownership checks. Authentication follows
the admin rule above.
`COUNTER_MERGE` and `COUNTER_ANTI_ENTROPY` are internal/authenticated like
replication; counter adjust/get are client-authenticated and owner-routed.
Counter state is asynchronously replicated as full PN-Counter snapshots.
Counter anti-entropy uses deterministic sorted-key batches, each bounded by
`anti_entropy_fetch_bytes`; a per-manager cursor advances over later rounds so
a large counter keyspace is not truncated or permanently starved.
Counter state remains outside the existing LWW WAL/snapshot durability path.

## Response Payload

The opcode byte on a response frame is always `0x00`.

| Field              | Size | Present when |
|--------------------|------|---------------|
| `status`            | 1    | always |
| `flags`             | 1    | always (bit 0: version metadata; bit 1: `expires_at`; bit 2: trace; bit 4: `tombstone`) |
| `version`           | 8    | `flags & 0x01` |
| `writer_node_hash`  | 8    | `flags & 0x01` |
| `expires_at`        | 8    | `flags & 0x02` |
| `has_val`           | 4    | always |
| `value`             | M    | `has_val != 0` |
| `trace_id`          | 8    | `flags & 0x04` |
| `span_id`           | 8    | `flags & 0x04` |

The `flags` byte has been present unconditionally since protocol v3. Bit 0
carries `version` + `writer_node_hash` (used by `GET_VERSIONED` responses for
LWW comparison in quorum reads and read repair). Bit 1 carries `expires_at`,
the absolute wall-clock expiry, so TTL semantics survive across nodes. Bit 2
carries `trace_id` + `span_id` for distributed tracing correlation — the
server echoes the client's trace context back and propagates it to replicas.
Bit 4 carries the `tombstone` marker: a `GET_VERSIONED` response for a deleted
key reports `OK` with no value, the delete's `(version, writer)`, and the
flag set, so quorum voters and read repair distinguish "deleted at version V"
from "absent". Plain `GET` on a tombstone returns `NotFound`.

## Status Codes

| Code | Name | Description |
|------|------|-------------|
| 0 | `OK` | Success |
| 1 | `NotFound` | Key not in cache |
| 2 | `CapacityExceeded` | Value exceeds capacity |
| 3 | `InvalidArgument` | Malformed request — truncated payload, opcode out of range, `expires_at` overflow, or a failed `mustRead` |
| 4 | `TtlExpired` | Key expired |
| 5 | `NotSupported` | Unsupported operation |
| 6 | `InternalError` | Server internal error |
| 7 | `Timeout` | Operation timed out |
| 8 | `NotReady` | Node not ready; body may carry `"moved to <node-id>[@<host>:<port>]"` |
| 9 | `PermissionDenied` | Auth failed — missing or invalid `auth_token` for the configured opcode class |
| 10 | `CorruptData` | Persisted data failed validation — bad snapshot magic/version or truncated snapshot entry |
| 11 | `PreconditionFailed` | Conditional write mismatch (`SET_IF_VERSION` expected stamp differs) |

`NotReady` covers two distinct cases: ownership redirects (value field carries
`"moved to <node-id>"`, with `@<host>:<port>` appended when the server knows a
reachable address for the owner so unconfigured clients can follow it) and
failed quorum writes.

## Decode Safety

Decoding goes through a bounded cursor that returns errors instead of
panicking. Truncated payloads, oversized integers, and corrupted headers
all surface as decode errors that the connection handler answers with
`InvalidArgument` (or drops the connection on framing violations) — never
as crashes or undefined behavior.

## Worked Example: `SET "foo" "bar"`, 30s TTL

Payload is 35 bytes (without trace) or 51 bytes (with trace). Without trace:

```
flags               0x01                        has_ttl, no expires_at
ttl_ms               00 00 00 1E                30,000
version              00 00 00 00 00 00 00 02     2
writer_node_hash     00 00 00 00 00 00 00 42     66
key_len               00 00 00 03                3
key                    66 6F 6F                  "foo"
val_len                00 00 00 03                3
value                   62 61 72                 "bar"
```

```
Request:
  C1 06 02 00 00 00 23     header: magic=0xC1, v=6, op=SET, len=35
  01                        flags: has_ttl=1
  00 00 00 1E              ttl_ms: 30,000
  00 00 00 00 00 00 00 02  version: 2
  00 00 00 00 00 00 00 42  writer_node_hash: 66
  00 00 00 03              key_len: 3
  66 6F 6F                 key: "foo"
  00 00 00 03              val_len: 3
  62 61 72                 value: "bar"

Response:
  C1 06 00 00 00 00 09     header: magic=0xC1, v=6, op=0, len=9
  00                        status: OK
  00                        flags: no version metadata, no expires_at
  00 00 00 01              has_val: 1
  62 61 72                 value: "bar"
```

With trace (flags = 0x05: has_ttl + has_trace), the request gains 16 bytes
(`trace_id` + `span_id` = 51 bytes total):

```
Request:
  C1 06 02 00 00 00 33     header: magic=0xC1, v=6, op=SET, len=51
  05                        flags: has_ttl=1, has_trace=1
  00 00 00 1E              ttl_ms: 30,000
  00 00 00 00 00 00 00 02  version: 2
  00 00 00 00 00 00 00 42  writer_node_hash: 66
  00 00 00 03              key_len: 3
  66 6F 6F                 key: "foo"
  00 00 00 03              val_len: 3
  62 61 72                 value: "bar"
  00 00 00 00 00 00 00 07  trace_id: 7
  00 00 00 00 00 00 00 0A  span_id: 10

Response:
  C1 06 00 00 00 00 19     header: magic=0xC1, v=6, op=0, len=25
  00                        status: OK
  04                        flags: has_trace=1
  00 00 00 01              has_val: 1
  62 61 72                 value: "bar"
  00 00 00 00 00 00 00 07  trace_id: 7 (echoed)
  00 00 00 00 00 00 00 0A  span_id: 10 (echoed)
```

A `GET_VERSIONED` response would instead set `flags = 0x01` and include the
16 bytes of version metadata between `flags` and `has_val`.

## Worked Example: Auth Token on `REPLICATE`

With trace + auth (flags = 0x0C: has_trace + has_auth), the request gains
16 bytes (trace) + 32 bytes (auth) = 48 extra bytes:

```
Request:
  C1 06 06 00 00 00 4F     header: magic=0xC1, v=6, op=REPLICATE, len=79
  0C                        flags: has_trace=1, has_auth=1
  00 00 00 00 00 00 00 02  version: 2
  00 00 00 00 00 00 00 42  writer_node_hash: 66
  00 00 00 03              key_len: 3
  66 6F 6F                 key: "foo"
  00 00 00 03              val_len: 3
  62 61 72                 value: "bar"
  00 00 00 00 00 00 00 07  trace_id: 7
  00 00 00 00 00 00 00 0A  span_id: 10
  AB AB AB AB AB AB AB AB  auth_token: 32-byte HMAC-SHA256
  AB AB AB AB AB AB AB AB
  AB AB AB AB AB AB AB AB
  AB AB AB AB AB AB AB AB
```

The auth token is appended after trace context at the end of the payload. The
server validates it against the configured `shared_secret` before processing
the request.

## Trace Context

When `flags & 0x04` is set, 16 bytes of trace context (`trace_id` + `span_id`,
both `uint64`) are appended at the end of the payload, after the `value`
field in requests and after `value` in responses. This placement ensures
backward compatibility: old nodes validate the fixed-layout prefix and reject
frames with unknown trailing data. The current v6 decoder recognizes trace
and auth tails; truncated optional trace/auth tails are tolerated by the
decoder. This is not a promise that arbitrary unknown trailing data is skipped.

Trace context enables end-to-end request correlation across the client, server,
and replication layer. The server generates a `trace_id` when one is not
provided (`trace_id == 0`), echoes it in the response, and propagates it to
replicas on `REPLICATE`/`HINT`.

## Node Authentication

When `flags & 0x08` is set, 32 bytes of authentication data (`auth_token`,
an HMAC-SHA256 digest) are appended at the end of the payload, after trace
context when present. Old nodes validate the fixed-layout prefix and reject
frames with unknown trailing data.

Authentication is enforced per opcode class (see the `auth_token` field
description). Internal replication opcodes (REPLICATE, HINT, GOSSIP,
ANTI_ENTROPY_DIGEST, ANTI_ENTROPY_SYNC, COUNTER_MERGE, and
COUNTER_ANTI_ENTROPY) require the node token when
`shared_secret` is configured. Client opcodes (GET, GET_VERSIONED, SET, DEL,
PING) require the client token when `client_shared_secret` is configured.
ADMIN_* requires the client token when client auth is enabled, otherwise the
node token when node auth is configured. Auth is checked before ring-ownership
redirects or any side effects; failures return `PermissionDenied` (9)
without revealing which check failed.

The node token is computed as:
```
node_token = HMAC-SHA256(shared_secret, node_id + ":" + (unix_seconds / 10))
```

The timestamp is truncated to 10-second windows. Verification checks the
current bucket and prior buckets covering a 30-second look-back plus one
bucket for boundary rounding; sender and receiver clocks still need to be
reasonably aligned.

The client token is static and domain-separated:
```
client_token = HMAC-SHA256(client_shared_secret, "cinder-client-v1")
```

The raw secret never goes on the wire. The token is replayable by design,
so client auth requires TLS. The gRPC gateway serves client-authenticated
RPCs only over TLS with the same bearer presented as hex in the
`authorization` metadata (`Bearer <hex>`), verified at every RPC entry point.

When a secret is empty or not configured, no authentication is performed
for its opcode class and the `auth_token` field is omitted from those
requests. Rotation in v1 requires a coordinated restart; there are no
per-user identities, ACLs, or revocation.

Configuration uses `cinderd` flags or its strict JSON `--config` file. For
example:
```json
{
  "shared-secret": "my-cluster-secret",
  "client-shared-secret": "my-client-secret",
  "tls": true,
  "tls-cert": "server.pem",
  "tls-key": "server-key.pem"
}
```
Flags override JSON values. Secrets may instead be provided with
`CINDER_SHARED_SECRET` and `CINDER_CLIENT_SECRET`; the client tools accept
`--client-secret` or `CINDER_CLIENT_SECRET`.

A node with `shared_secret` configured rejects protected internal requests
that lack a valid node `auth_token` with status `PermissionDenied` (9). A
client secret alone does not authenticate peer traffic.

### Version Bump

Protocol v6 adds counter opcodes 17–20 and the `COUNTER_ADJUST` suffix fields.
The frame version is checked for exact equality, so v6 nodes reject v5 frames
and v5 nodes reject v6 frames. Upgrade cluster nodes together; mixed protocol
versions cannot exchange frames.

Opcode 21 (`ADMIN_DRAIN`) was added after the v6 freeze without bumping the
frame version byte. Decoders accept opcodes 1–21; a server that predates the
addition rejects an opcode-21 frame at parse time (`unknown opcode`), so a
drain against it fails loudly instead of degrading. Clients should treat a
transport-level failure on `ADMIN_DRAIN` against a reachable node as "server
predates drain support".

## Graceful Drain

A draining node advertises the `leaving` membership state: rings exclude it
from new placement while it keeps serving reads from its local copy. The
node migrates every local key to the new replica sets (same idempotent
version-gated pushes as rebalance) and reports progress until its store is
empty. Draining requires RF>1 — a lone replica has nowhere safe to hand
off to, so the request is refused. Draining does not shut the node down;
when the status turns `drained`, finish with the regular admin shutdown.
A node that crashes mid-drain is covered like any crash (replicas hold the
copies); recommissioning with its old data directory requires the same
wipe-and-bootstrap procedure as any over-age replica (see
[OPERATIONS.md](OPERATIONS.md)).

## Anti-Entropy Payloads

Opcodes 9 and 10 carry custom binary payloads inside the `value` field. All
integers are little-endian, independent of host byte order.
Every AE payload starts with a schema magic (`uint32`): `0x41454D33`
("AEM3", group digest request), `0x41454D32` ("AEM2", legacy full digest —
accepted on decode for compatibility but no longer sent), `0x41454D53`
("AEMS", sync), `0x41454D4E` ("AEMN" — reserved), `0x41455236` ("AER6",
digest response), `0x41454235` ("AEB5", bucket refinement). Payloads
without a recognized magic are rejected, so old peers fail a round cleanly
and converge once the cluster is homogeneous. A new layout gets a new magic
and keeps its old decoder while any supported peer may send it; retirement
means deleting the old branch.

### Group Digest (`ANTI_ENTROPY_DIGEST` request, opcode 9)

The initiator sends one xxHash per *group* of 16 consecutive buckets
(`K_BUCKETS_PER_GROUP`), so a converged round costs 16 hashes (136 bytes)
instead of 256 bucket hashes:

| Field         | Size | Description |
|---------------|------|--------------|
| `magic`       | 4    | `0x41454D33` (`uint32`) |
| `group count` | 4    | `uint32` |
| `group[0..G-1]` | 8 each | XOR-fold of the group's bucket hashes |

### Digest Response (opcode 9 response)

The partner answers with its own group hashes only (no bucket data yet):

| Field         | Size | Description |
|---------------|------|--------------|
| `magic`       | 4    | `0x41455236` (`uint32`) |
| `group count` | 4    | `uint32` |
| `group[0..G-1]` | 8 each | XOR-fold of the group's bucket hashes |
| `bucket hash count` | 4 | always `0` in a phase-1 response |
| `covered count` | 4 | always `0` in a phase-1 response |
| `rows size`   | 4    | always `4` (empty metadata row list) |
| rows          | 0    | empty |
| `IBLT count`  | 4    | count of optional bucket sketches (`uint32`) |
| sketches      | var  | repeated `[bucket u32][size u32][IBLT blob]` |

### Bucket Refinement (opcode 9 with key `"bucket-refinement-v3"`)

For each divergent group, the initiator requests that group's bucket
hashes. The request lists the initiator's own hashes so the responder
returns metadata only for buckets that actually differ:

| Field           | Size | Description |
|-----------------|------|--------------|
| `magic`         | 4    | `0x41454235` (`uint32`) |
| `flags`         | 4    | bit 0 forces P2 metadata fallback; other bits invalid |
| `bucket count`  | 4    | `uint32` |
| entries         | 12 each | `[bucket u32][hash u64]` (initiator's view) |

The refinement response reuses the digest-response envelope, this time
populated: the responder's bucket hashes for the requested buckets,
the covered-bucket set, and the metadata rows:

| Field         | Size | Description |
|---------------|------|--------------|
| `magic`       | 4    | `0x41455236` (`uint32`) |
| `group count` | 4    | `uint32` (full group vector, for validation) |
| `group[0..G-1]` | 8 each | responder's group hashes |
| `bucket hash count` | 4 | number of bucket hashes, `uint32` |
| `bucket hashes` | 12 each | `[bucket u32][hash u64]` |
| `covered count` | 4  | number of covered buckets, `uint32` |
| `covered`     | 4 each | `uint32` bucket ids with complete metadata |
| `rows size`   | 4    | metadata bytes that follow, `uint32` |
| rows          | var  | metadata rows (see below) |
| `IBLT count`  | 4    | count of optional bucket sketches (`uint32`) |
| sketches      | var  | repeated `[bucket u32][size u32][IBLT blob]` |

An IBLT blob starts with `0x41454934` (`AEI4`), a cell count, then fixed
48-byte cells: signed count (`i64`, two's-complement), key-hash XOR (`u64`),
version XOR (`u64`), writer XOR (`u64`), tombstone XOR (`u64`), and
item-checksum XOR (`u64`). Three distinct cells are selected per
`(key_hash, version, writer, tombstone)` tuple — the tombstone bit is part of
the item identity, so a live write and its delete never cancel each other
during peeling; the enclosing refinement identifies the bucket. The initiator
subtracts a local sketch and peels pure cells.
Successful peeling yields the exact symmetric difference of LWW identities;
failure triggers an explicit P2 metadata retry for that bucket. The current
threshold is 32 rows per bucket with 64 cells. Smaller buckets carry metadata
rows directly. Sketches are an optimization only; P2 remains the fallback.

A metadata row is `[bucket u32][key_hash u64][version u64][writer u64][tombstone u8]`:
identity plus recency plus the delete marker, no value. Tombstoned rows
participate in LWW with the same `(version, writer)` order as live rows, so
deletes heal through the same diff path as writes. Rows are bucket-atomic (a
bucket's rows are all included or the bucket is deferred to a later round),
so truncation delays but never stalls convergence. Covered buckets with no
rows are explicitly empty — the initiator must not treat omission as absence.

### Sync (`ANTI_ENTROPY_SYNC`, opcode 10)

One format for requests and responses: entries to apply, then a needlist of
key hashes the sender is missing. Responses always carry an empty needlist.

| Field         | Size | Description |
|---------------|------|--------------|
| `magic`       | 4    | `0x41454D53` (`uint32`) |
| `entry count` | 4    | number of entries, `uint32` |
| entries       | var  | variable-length entries (see below) |
| `need count`  | 4    | number of key hashes, `uint32` |
| `need hashes` | 8 each | `uint64` key hashes to fetch |

The initiator sends entries where it wins plus a needlist where it loses
(both byte-budgeted); the partner applies the entries and answers with the
requested entries. Full entries cross only for true deltas.

### Entry (variable-length, inside sync payloads)

| Field              | Size | Description |
|--------------------|------|--------------|
| `key_len`           | 4    | `uint32` |
| `key`               | N    | |
| `version`           | 8    | LWW version, `uint64` |
| `writer_node_hash`  | 8    | `uint64` |
| `entry_flags`       | 1    | bitfield: bit 0 = `has_ttl`, bit 1 = `tombstone`; other bits invalid |
| `expires_at_ms`     | 8    | only if `has_ttl` is set |
| `val_len`           | 4    | `uint32` |
| `value`             | M    | empty for tombstones |

Tombstone entries carry no value and no TTL of their own; instead
`expires_at_ms` holds the GC deadline (reused TTL wheel machinery — see
[Deletes](#deletes) in `rebalance.md`), so replicas reap the marker at the
same instant.

## Implementation Reference

Defined in `internal/net/protocol` (`protocol.go`, byte-exact vectors in
`protocol_test.go`, fixed-point fuzz targets in `fuzz_test.go`):

- `EncodeRequest(req, authToken) / EncodeRequestInto` (buffer reuse)
- `DecodeRequest(frame) -> (DecodedRequest, error)`
- `EncodeResponse(res) / EncodeResponseInto`
- `DecodeResponse(frame) -> (Response, error)`

Decoded requests are dispatched by opcode to the corresponding store,
replication, gossip, or anti-entropy handler. Each connection serves one
request-response exchange at a time, so concurrent requests on the same
connection never interleave.

## Go implementation notes

- **Counters** (opcodes 17–20) are live: `internal/counter` holds the
  sharded PN-counter store (byte-exact `CRDC`/`CAE1` codecs), adjust/get
  are owner-routed client opcodes, merge fans out best-effort with no
  hints, and a cursor-batched counter AE round rides the AE tick. One
  deliberate deviation: `COUNTER_MERGE` is classified as replication
  (node token, no ownership redirect) — C++ leaves it client-classed,
  which would redirect every merge sent to a non-owner replica and
  silently break replication; the C++ TLS suite states the intent
  ("Counter state merge is internal replication traffic"). Counter state
  stays outside the LWW WAL/snapshot path.
- **Auth** is enforced per the contract above: `ConfigureSecrets` installs
  the secrets (`cinderd --shared-secret` / `--client-shared-secret`, with
  `CINDER_SHARED_SECRET` / `CINDER_CLIENT_SECRET` env fallbacks), the client
  token gates client/admin opcodes and the node token gates replication
  opcodes, and failures answer `PermissionDenied` with no value. A node
  token minted by any known alive peer verifies (senders use their own id),
  which deliberately differs from the retired C++ server's self-only check
  — that check denied every cross-node replication and was never exercised
  by a C++ test. A client secret requires TLS (rejected at configure time
  otherwise); the gRPC bearer rule is enforced when the gateway's secret
  is set, and likewise refuses plaintext.
- **Trace context** is carried and echoed (`trace_id` minted when zero,
  propagated on fan-out) but not consumed: there is no tracing substrate,
  so the context is correlation metadata only. The gRPC gateway ignores
  request metadata, including the `cinder-trace-id` / `cinder-span-id`
  keys a tracing peer would send.
