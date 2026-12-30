package tcp

import (
	"bytes"
	"encoding/binary"
	"time"

	"github.com/kraytos17/cinder/internal/auth"
	"github.com/kraytos17/cinder/internal/expiry"
	"github.com/kraytos17/cinder/internal/net/protocol"
	"github.com/kraytos17/cinder/internal/store"
)

// serverFeatures is the capability bitmask this build advertises.
const serverFeatures = protocol.FeatureCounterAdjustResult |
	protocol.FeatureFingerprint |
	protocol.FeatureHello |
	protocol.FeatureMultiKey |
	protocol.FeatureCAS |
	protocol.FeatureTTLOps |
	protocol.FeatureScan |
	protocol.FeaturePipeline

func (s *Server) handleHello(_ protocol.Request) protocol.Response {
	fp, _ := s.clusterFP.Load().(string)
	info := protocol.HelloInfo{
		ProtocolVersion: protocol.Version,
		Features:        serverFeatures,
		MaxFrameBytes:   s.maxFrameBytes,
		NodeID:          s.nodeID,
		Fingerprint:     fp,
	}
	return protocol.Response{
		Status:   protocol.StatusOK,
		Value:    protocol.EncodeHelloInfo(info),
		HasValue: true,
	}
}

// resolveNodeTokenID returns the node id a node token was minted for
// (self or any alive/leaving member), or "" when it verifies for no
// known member. Used to attribute fenced client-class opcodes.
func (s *Server) resolveNodeTokenID(token []byte) string {
	if len(token) != protocol.AuthTokenLen {
		return ""
	}

	s.authMu.RLock()
	secrets := []string{s.sharedSecret, s.sharedSecretPrev}
	s.authMu.RUnlock()
	now := s.clock.Now()
	for _, secret := range secrets {
		if secret != "" && auth.VerifyNodeToken(secret, s.nodeID, token, now) {
			return s.nodeID
		}
	}

	s.ringMu.RLock()
	table := s.table
	s.ringMu.RUnlock()
	if table == nil {
		return ""
	}

	var sender string
	table.MatchAliveID(s.nodeID, func(id string) bool {
		for _, secret := range secrets {
			if secret != "" && auth.VerifyNodeToken(secret, id, token, now) {
				sender = id
				return true
			}
		}
		return false
	})
	return sender
}

// handleMultiGet serves a key-list read locally. Keys owned elsewhere
// return NotReady with the owner id in the item value; cluster-aware
// clients partition by owner before sending, so that is the
// direct-client path.
func (s *Server) handleMultiGet(req protocol.Request) protocol.Response {
	keys, err := protocol.DecodeKeyList(req.Value)
	if err != nil || len(keys) == 0 {
		return protocol.Response{Status: protocol.StatusInvalidArgument}
	}

	items := make([]protocol.MultiGetItem, len(keys))
	for i, k := range keys {
		if owner := s.ownerOf(string(k)); owner != s.nodeID {
			items[i] = protocol.MultiGetItem{Status: protocol.StatusNotReady, Value: []byte(owner)}
			continue
		}

		e, ok := s.store.GetVersioned(string(k))
		if !ok || e.Tombstone {
			items[i] = protocol.MultiGetItem{Status: protocol.StatusNotFound}
			continue
		}
		items[i] = protocol.MultiGetItem{Status: protocol.StatusOK, Value: e.Value}
	}
	return protocol.Response{Status: protocol.StatusOK, Value: protocol.EncodeMultiGetResult(items), HasValue: true}
}

// handleMultiSet applies each entry with ordinary SET semantics
// (owner-gated, replicated when configured) and reports per-key
// statuses, including per-key size rejections.
func (s *Server) handleMultiSet(req protocol.Request) protocol.Response {
	kvs, err := protocol.DecodeKVList(req.Value)
	if err != nil || len(kvs) == 0 {
		return protocol.Response{Status: protocol.StatusInvalidArgument}
	}

	statuses := make([]protocol.Status, len(kvs))
	for i, kv := range kvs {
		switch {
		case s.maxKeyBytes > 0 && uint32(len(kv.Key)) > s.maxKeyBytes:
			statuses[i] = protocol.StatusInvalidArgument
		case s.maxValueBytes > 0 && uint32(len(kv.Value)) > s.maxValueBytes:
			statuses[i] = protocol.StatusInvalidArgument
		case s.ownerOf(string(kv.Key)) != s.nodeID:
			statuses[i] = protocol.StatusNotReady
		default:
			statuses[i] = s.applySet(string(kv.Key), kv.Value, req.TTL, req.TraceID, req.SpanID).Status
		}
	}
	return protocol.Response{Status: protocol.StatusOK, Value: protocol.EncodeStatusList(statuses), HasValue: true}
}

// handleMultiDel deletes each key with ordinary DEL semantics and
// reports per-key statuses.
func (s *Server) handleMultiDel(req protocol.Request) protocol.Response {
	keys, err := protocol.DecodeKeyList(req.Value)
	if err != nil || len(keys) == 0 {
		return protocol.Response{Status: protocol.StatusInvalidArgument}
	}

	statuses := make([]protocol.Status, len(keys))
	for i, k := range keys {
		if s.ownerOf(string(k)) != s.nodeID {
			statuses[i] = protocol.StatusNotReady
			continue
		}
		statuses[i] = s.handleDelete(protocol.Request{
			Opcode: protocol.OpDel, Key: k, TraceID: req.TraceID, SpanID: req.SpanID,
		}).Status
	}
	return protocol.Response{Status: protocol.StatusOK, Value: protocol.EncodeStatusList(statuses), HasValue: true}
}

// applySet is handleSet without its owner check (callers checked).
func (s *Server) applySet(key string, value []byte, ttl time.Duration, traceID, spanID uint64) protocol.Response {
	if m, rf, mode := s.replication(); m != nil && rf > 1 {
		return writeResult(m.Write(key, value, ttl, s.replicaNodes(key), mode, traceID, spanID))
	}

	var err error
	if ttl > 0 {
		err = s.store.PutWithTTL(key, value, ttl)
	} else {
		err = s.store.Put(key, value)
	}
	if err != nil {
		return protocol.Response{Status: statusOf(err)}
	}
	return protocol.Response{Status: protocol.StatusOK}
}

// handleSetIfVersion is the conditional write (Step 6.4): the write
// lands only when the owner's current stamp equals the expected
// (Version, WriterNodeHash) in the request, or — with both zero —
// when the key is absent (never written or tombstoned). The check
// and write are serialized against other CAS ops at the owner
// (casMu); plain SETs racing a CAS resolve by LWW as usual. On
// success the response carries the new entry's stamp.
func (s *Server) handleSetIfVersion(req protocol.Request) protocol.Response {
	if owner := s.ownerOf(string(req.Key)); owner != s.nodeID {
		return s.notReady(owner)
	}

	s.casMu.Lock()
	defer s.casMu.Unlock()

	cur, ok := s.store.GetVersioned(string(req.Key))
	expectAbsent := req.Version == 0 && req.WriterNodeHash == 0
	var matched bool
	if expectAbsent {
		matched = !ok || cur.Tombstone
	} else {
		matched = ok && !cur.Tombstone &&
			cur.Version == req.Version && cur.WriterNodeHash == req.WriterNodeHash
	}
	if !matched {
		return protocol.Response{Status: protocol.StatusPreconditionFailed}
	}

	if m, rf, mode := s.replication(); m != nil && rf > 1 {
		if err := m.Write(string(req.Key), req.Value, req.TTL, s.replicaNodes(string(req.Key)), mode, req.TraceID, req.SpanID); err != nil {
			return writeResult(err)
		}
	} else {
		e := store.Entry{
			Value:   bytes.Clone(req.Value),
			Version: s.store.MintVersion(),
		}
		if req.TTL > 0 {
			e.Expiry = expiry.At(s.clockNow().Add(req.TTL))
		}
		if err := s.store.PutVersioned(string(req.Key), e); err != nil {
			return protocol.Response{Status: statusOf(err)}
		}
	}

	got, ok := s.store.GetVersioned(string(req.Key))
	if !ok {
		return protocol.Response{Status: protocol.StatusInternalError}
	}
	return protocol.Response{
		Status:         protocol.StatusOK,
		Version:        got.Version,
		WriterNodeHash: got.WriterNodeHash,
	}
}

// handleExpire sets a relative TTL on an existing live key. The new
// expiry replicates as an ordinary write (absolute ExpiresAt), so
// repair and hints carry it uniformly.
func (s *Server) handleExpire(req protocol.Request) protocol.Response {
	if req.TTL <= 0 {
		return protocol.Response{Status: protocol.StatusInvalidArgument}
	}
	return s.retimeKey(req, req.TTL)
}

// handlePersist clears a key's TTL.
func (s *Server) handlePersist(req protocol.Request) protocol.Response {
	return s.retimeKey(req, 0)
}

func (s *Server) retimeKey(req protocol.Request, ttl time.Duration) protocol.Response {
	if owner := s.ownerOf(string(req.Key)); owner != s.nodeID {
		return s.notReady(owner)
	}

	cur, ok := s.store.GetVersioned(string(req.Key))
	if !ok || cur.Tombstone {
		return protocol.Response{Status: protocol.StatusNotFound}
	}
	return s.applySet(string(req.Key), cur.Value, ttl, req.TraceID, req.SpanID)
}

// handleTTL reports the remaining TTL of a live key as signed
// milliseconds in an 8-byte big-endian value (-1 = no expiry).
func (s *Server) handleTTL(req protocol.Request) protocol.Response {
	e, ok := s.store.GetVersioned(string(req.Key))
	if !ok || e.Tombstone {
		if owner := s.ownerOf(string(req.Key)); owner != s.nodeID {
			return s.notReady(owner)
		}
		return protocol.Response{Status: protocol.StatusNotFound}
	}

	remaining := int64(-1)
	if !e.Expiry.IsNone() {
		remaining = max(e.Expiry.UnixMilli()-s.clockNow().UnixMilli(), 0)
	}

	var body [8]byte
	binary.BigEndian.PutUint64(body[:], uint64(remaining))
	return protocol.Response{Status: protocol.StatusOK, Value: body[:], HasValue: true}
}

// handleScan serves one node-local page: cursor in the request Key,
// prefix+limit in the request Value (see protocol.EncodeScanRequest).
func (s *Server) handleScan(req protocol.Request) protocol.Response {
	prefix, limit, err := protocol.DecodeScanRequest(req.Value)
	if err != nil {
		return protocol.Response{Status: protocol.StatusInvalidArgument}
	}
	if limit == 0 {
		limit = 100
	}
	if limit > protocol.MaxBatchKeys {
		limit = protocol.MaxBatchKeys
	}

	keys, more := s.store.ScanKeys(string(req.Key), string(prefix), int(limit))
	var cursor []byte
	if more && len(keys) > 0 {
		cursor = []byte(keys[len(keys)-1])
	}

	encoded := make([][]byte, len(keys))
	for i, k := range keys {
		encoded[i] = []byte(k)
	}
	return protocol.Response{
		Status:   protocol.StatusOK,
		Value:    protocol.EncodeScanResponse(cursor, encoded),
		HasValue: true,
	}
}
