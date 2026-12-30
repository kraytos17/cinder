package repl

import (
	"bytes"

	"github.com/kraytos17/cinder/internal/expiry"
	"github.com/kraytos17/cinder/internal/metrics"
	"github.com/kraytos17/cinder/internal/net/protocol"
	"github.com/kraytos17/cinder/internal/obs"
)

// ReplicateCounter sends full PN-Counter state as OpCounterMerge to every
// replica except self. Duplicate or reordered delivery is safe because
// merge is idempotent. Failed sends queue an in-memory hint (30s TTL):
// replay resends the OpCounterMerge request as-is, and a newer queued
// state supersedes an older one for the same (target, key). Hints are
// deliberately not journaled — journal records recover as OpReplicate,
// which would corrupt the KV store with counter bytes; anti-entropy
// repairs the durable gap after a restart.
func (m *Manager) ReplicateCounter(key string, encodedState []byte, replicas []string, traceID, spanID uint64) {
	if len(encodedState) == 0 || len(replicas) == 0 {
		return
	}

	req := protocol.Request{
		Opcode: protocol.OpCounterMerge, Key: []byte(key),
		Value:   bytes.Clone(encodedState),
		TraceID: traceID,
		SpanID:  spanID,
	}
	for _, node := range replicas {
		if node == m.self {
			continue
		}
		go func(node string) {
			// Best-effort: the next adjustment resends full state, and
			// anti-entropy repairs any remaining divergence.
			res, err := m.transport.Send(node, req)
			if err != nil || res.Status != protocol.StatusOK {
				m.hints.Push(Hint{
					Target:    node,
					Req:       req,
					ExpiresAt: expiry.At(m.clock.Now().Add(HintTTL)),
				})
				obs.IfPresent(&m.met, func(c *metrics.Collector) {
					c.ReplicaUnreach.Add(1)
					c.HintsEnqueued.Add(1)
				})
			}
		}(node)
	}
}
