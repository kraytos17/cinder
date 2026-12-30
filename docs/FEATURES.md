# Feature matrix

Phase 6 additive opcodes (23–31) extend v6 without a version bump:
older servers reject the new frames at decode time, so clients gate
every additive opcode on the `OpHello` capability bits below and fall
back to the legacy opcodes. Capability state is per connection
(`client.Client.Capabilities`, cached); a server that does not answer
`HELLO` (or answers with an empty/malformed value) is treated as
legacy: all bits clear.

Opcodes are listed in `docs/protocol.md`; this table is the
compatibility contract.

| Feature bit | Opcodes | Since | Fallback when absent |
|---|---|---|---|
| `FeatureCounterAdjustResult` | 22 `COUNTER_ADJUST_RESULT` | pre-Phase-6 additive | `COUNTER_ADJUST` + `COUNTER_GET` readback (not atomic) |
| `FeatureFingerprint` | — (`PING` reply value, gossip `cfg:` trailer) | Step 5.5 | Empty value / no trailer; probes accept |
| `FeatureHello` | 23 `HELLO` | Phase 6.1 | Assume legacy (all bits clear) |
| `FeatureMultiKey` | 24 `MULTI_GET`, 25 `MULTI_SET`, 26 `MULTI_DEL` | Phase 6.3 | Per-key Get/Set/Del loops |
| `FeatureCAS` | 27 `SET_IF_VERSION` | Phase 6.4 | `GetVersioned` check + Set (not atomic) |
| `FeatureTTLOps` | 28 `EXPIRE`, 29 `TTL`, 30 `PERSIST` | Phase 6.5 | Read-modify-write via `GET_VERSIONED`+`SET` |
| `FeatureScan` | 31 `SCAN` | Phase 6.7 | No fallback (`client` returns an error) |
| `FeaturePipeline` | — (ordered sends on one connection) | Phase 6.8 | Sequential `Do` calls |

## Size limits (Step 6.2)

| Flag | Default | Enforcement |
|---|---|---|
| `--max-frame-bytes` | 1 MiB | Frame payload over the cap is refused by header with `InvalidArgument`, then the connection closes deliberately. Payloads over the 64 MiB protocol ceiling close silently. |
| `--max-key-bytes` | 0 (no cap) | Decoded key over the cap answers `InvalidArgument` on TCP and gRPC (shared dispatch). |
| `--max-value-bytes` | 0 (no cap) | Decoded value over the cap answers `InvalidArgument`; `MULTI_SET` reports it per key. |

## Compatibility

There are no release tags yet, so the previous-tag-vs-HEAD gate runs
against a fake legacy server instead: `TestLegacyServerFallback`
(`internal/net/tcp/features_test.go`) speaks to a stub that rejects
`HELLO` and serves only the legacy counter opcodes, proving the
capability cache reports legacy-zero and the counter fallback yields
the correct result. When the first tag exists, replace/augment it
with a real old-binary interop run (the harness in
`internal/net/tcp/interop_test.go` already supports an external
binary via `CINDER_TEST_CINDERD_PATH`).

Mixed-version notes:

- New client → old server: additive opcodes are never sent without
  the feature bit (hello fails closed to legacy).
- New server → old client: legacy opcodes keep frozen semantics
  (`COUNTER_ADJUST` stays bodyless; `PING` gained a reply value old
  clients ignore; oversize frames now get an `InvalidArgument` frame
  before close instead of a bare close at the default limit).
- New node → old node: gossip views gain a `cfg:` trailer old
  parsers skip; fingerprint enforcement is mutual only between
  Phase-6+ nodes (old nodes ignore trailers and reply to probes
  with no value, which new detectors accept).
