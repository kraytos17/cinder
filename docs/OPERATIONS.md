# Operations runbook

## Replica offline longer than tombstone grace

Tombstones suppress stale values after a delete. By default, Cinder retains
them for 24 hours (`--tombstone-gc-ms` overrides this). If a replica stays
offline beyond that retention horizon, the rest of the cluster may have
already collected the marker. Reintroducing the replica's old data can then
resurrect a deleted value.

### Required procedure

1. **Do not restart an over-age replica with its old data directory attached.**
2. Stop it and preserve a copy of the directory if forensic recovery is needed.
3. Verify the directory with `cinderd --verify-data-dir <dir>` for diagnostics.
4. Move the old directory out of the configured path; start the node with a
   fresh data directory and the same stable `--node-id`.
5. Wait for membership to mark it alive and let normal rebalance/anti-entropy
   repopulate it from current replicas.

Membership tracks each member's real absence: leaving `Alive` stamps the
departure, and the revive that follows measures the outage. When that outage
exceeds this node's tombstone grace, the member is bootstrap-required and
the server refuses its writes and read votes — `REPLICATE`, `HINT`,
anti-entropy sync, counter merge/anti-entropy, and `GET_VERSIONED` — with
`NotReady`, incrementing `cinder_tombstone_resurrection_blocked_total`.
Local anti-entropy rounds also skip it as a partner. Digest requests still
pass, so the member can pull a resync rather than push stale state; inbound
rebalance migration from healthy members repopulates it the same way.

The flag is derived, not latched: it clears when the member next rejoins
after a restart whose preceding absence was within grace — the wipe-and-
restart above is exactly that signal. Two limits remain. Absence is tracked
in this process's membership table, so it needs the member's departure and
revive to be observed here; a member first discovered long after an outage
(cluster-wide restart, fresh table) is not flagged. And the fence keys on
the authenticated node identity, so it requires `--shared-secret`;
unauthenticated clusters cannot attribute senders. Set
`--tombstone-gc-ms` consistently across replicas and above the maximum
supported outage when that recovery window is required, and wipe/bootstrap
whenever outage duration is uncertain.

Verification evidence: `internal/net/tcp/tombstone_resurrection_test.go`
reproduces resurrection after tombstone GC and checks the anti-entropy fence;
`TestTombstoneGraceDefaultIsTwentyFourHours` pins the default.

## Rolling restarts

Restart nodes one at a time. After each restart, wait for the node to
report ready before moving on: poll `cinder-admin info` until it shows
`"ready":true`. Ready means the node recovered its data, rejoined gossip,
cleared its rejoin warming window (`--quarantine-interval-ms`, default
10 s), and is not draining. A node inside its warming window still serves
traffic but may read-repair from an incompletely refilled store; waiting
for ready keeps quorum reads on fully warmed replicas. The cluster-aware
client also avoids bare-`NotReady` owners for idempotent reads during this
window, retrying the next replica instead of hammering the warming node;
writes stay owner-routed.

Order of operations per node:

1. If the node holds data the cluster cannot afford to lose, drain it
   first (`cinder-admin drain`, then `shutdown` once drained).
2. Otherwise stop the process (`SIGTERM` or `cinder-admin shutdown`).
3. Start it again with the same stable `--node-id` (and the same data
   directory for crash recovery, or a fresh one to force bootstrap).
4. Poll `cinder-admin info` until `"ready":true`.
5. Confirm the cluster is healthy (`cinder-admin cluster` shows all
   members alive) before restarting the next node.
