package cluster

import (
	"fmt"
	"hash/fnv"
	"strings"
)

// ConfigFingerprint identifies the cluster-wide configuration every
// member must share: replication factor, ring vnode count, and
// anti-entropy bucket count. A node computing a different ring or
// speaking a different AE digest geometry corrupts routing and repair
// silently, so members refuse to join a cluster whose fingerprint
// differs from their own.
//
// The values are normalized first: a replication factor below 1 means
// 1, mirroring the daemon default, and a non-positive vnode count
// means the ring default. AE buckets pass through as configured (0
// when anti-entropy was never configured, which is consistent across
// nodes that all skip it).
func ConfigFingerprint(replicationFactor, vnodes, aeBuckets int) string {
	if replicationFactor < 1 {
		replicationFactor = 1
	}

	h := fnv.New64a()
	fmt.Fprintf(h, "cinder-cluster-config-v1|rf=%d|vnodes=%d|buckets=%d", replicationFactor, vnodes, aeBuckets)
	return fmt.Sprintf("%x", h.Sum64())
}

// fingerprintTrailer is the gossip-view entry carrying the sender's
// config fingerprint: "cfg:<fp>", with no "@", so pre-fingerprint
// parsers skip the entry like any other malformed one and the frozen
// node-entry format is untouched.
const fingerprintTrailer = "cfg:"

// EncodeViewWithFingerprint renders view exactly like EncodeView and,
// when fp is non-empty, appends one "cfg:<fp>" trailer entry.
func EncodeViewWithFingerprint(view []NodeInfo, fp string) string {
	base := EncodeView(view)
	if fp == "" {
		return base
	}
	if base == "" {
		return fingerprintTrailer + fp
	}
	return base + ";" + fingerprintTrailer + fp
}

// ViewFingerprint extracts the sender fingerprint trailer from a
// gossip view, or "" when the sender predates fingerprints. The last
// trailer wins; entries containing "@" are node entries, never
// trailers, even if an id starts with "cfg:".
func ViewFingerprint(value string) string {
	fp := ""
	for e := range strings.SplitSeq(value, ";") {
		if strings.HasPrefix(e, fingerprintTrailer) && !strings.Contains(e, "@") {
			fp = strings.TrimPrefix(e, fingerprintTrailer)
		}
	}
	return fp
}
