package client

import (
	"encoding/binary"
	"errors"
	"time"

	"github.com/kraytos17/cinder/internal/net/protocol"
)

// Capabilities returns the server's OpHello handshake result, fetched
// once and cached for this connection. A server that predates OpHello
// (decode error, non-OK status, empty or malformed value) yields the
// legacy zero capabilities: every feature bit clear, so callers take
// their pre-Phase-6 fallback paths.
func (c *Client) Capabilities() protocol.HelloInfo {
	c.mu.Lock()
	if c.helloDone {
		info := *c.hello
		c.mu.Unlock()
		return info
	}

	c.mu.Unlock()
	info := protocol.HelloInfo{ProtocolVersion: protocol.Version}
	if res, err := c.Do(protocol.Request{Opcode: protocol.OpHello}); err == nil && res.Status == protocol.StatusOK && res.HasValue {
		if hi, derr := protocol.DecodeHelloInfo(res.Value); derr == nil {
			info = hi
		}
	}

	c.mu.Lock()
	if !c.helloDone {
		c.hello = &info
		c.helloDone = true
	}

	info = *c.hello
	c.mu.Unlock()
	return info
}

// Pipeline sends all requests before reading any response (ordered
// pipelining: responses arrive in request order, no request ids).
// The per-RPC deadline covers the whole batch. On transport error
// the connection is closed and the batch outcome is unknown for the
// requests already sent.
func (c *Client) Pipeline(reqs []protocol.Request) ([]protocol.Response, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.conn == nil {
		return nil, errors.New("client: connection closed")
	}

	var out []byte
	for _, req := range reqs {
		frame, err := protocol.EncodeRequestInto(req, tokenFor(c.secrets, time.Now()), nil)
		if err != nil {
			return nil, err
		}
		out = append(out, frame...)
	}
	if err := c.setDeadline(); err != nil {
		return nil, c.fail(err)
	}
	for len(out) > 0 {
		n, err := c.conn.Write(out)
		if err != nil {
			return nil, c.fail(err)
		}
		out = out[n:]
	}

	res := make([]protocol.Response, len(reqs))
	for i := range reqs {
		r, err := c.readResponseLocked()
		if err != nil {
			return nil, err
		}
		res[i] = r
	}
	return res, nil
}

// MultiGet fetches keys from this node with one OpMultiGet when the
// server advertises it, else one Get per key.
func (c *Client) MultiGet(keys []string) ([]protocol.MultiGetItem, error) {
	if !c.Capabilities().Features.Has(protocol.FeatureMultiKey) {
		items := make([]protocol.MultiGetItem, len(keys))
		for i, k := range keys {
			res, err := c.Get(k)
			if err != nil {
				return nil, err
			}
			items[i] = protocol.MultiGetItem{Status: res.Status, Value: res.Value}
		}
		return items, nil
	}

	encoded := make([][]byte, len(keys))
	for i, k := range keys {
		encoded[i] = []byte(k)
	}

	res, err := c.Do(protocol.Request{Opcode: protocol.OpMultiGet, Value: protocol.EncodeKeyList(encoded)})
	if err != nil {
		return nil, err
	}
	if res.Status != protocol.StatusOK {
		return nil, errors.New("client: multi-get failed with status " + res.Status.String())
	}
	return protocol.DecodeMultiGetResult(res.Value)
}

// KV is one key/value pair for MultiSet.
type KV struct {
	Key   string
	Value []byte
}

// MultiSet stores pairs on this node with one OpMultiSet when
// advertised, else one Set per pair. Returns per-key statuses.
func (c *Client) MultiSet(kvs []KV) ([]protocol.Status, error) {
	if !c.Capabilities().Features.Has(protocol.FeatureMultiKey) {
		statuses := make([]protocol.Status, len(kvs))
		for i, kv := range kvs {
			res, err := c.Set(kv.Key, kv.Value)
			if err != nil {
				return nil, err
			}
			statuses[i] = res.Status
		}
		return statuses, nil
	}

	encoded := make([]protocol.KeyValue, len(kvs))
	for i, kv := range kvs {
		encoded[i] = protocol.KeyValue{Key: []byte(kv.Key), Value: kv.Value}
	}

	res, err := c.Do(protocol.Request{Opcode: protocol.OpMultiSet, Value: protocol.EncodeKVList(encoded)})
	if err != nil {
		return nil, err
	}
	if res.Status != protocol.StatusOK {
		return nil, errors.New("client: multi-set failed with status " + res.Status.String())
	}
	return protocol.DecodeStatusList(res.Value)
}

// MultiDel deletes keys on this node with one OpMultiDel when
// advertised, else one Del per key. Returns per-key statuses.
func (c *Client) MultiDel(keys []string) ([]protocol.Status, error) {
	if !c.Capabilities().Features.Has(protocol.FeatureMultiKey) {
		statuses := make([]protocol.Status, len(keys))
		for i, k := range keys {
			res, err := c.Del(k)
			if err != nil {
				return nil, err
			}
			statuses[i] = res.Status
		}
		return statuses, nil
	}

	encoded := make([][]byte, len(keys))
	for i, k := range keys {
		encoded[i] = []byte(k)
	}

	res, err := c.Do(protocol.Request{Opcode: protocol.OpMultiDel, Value: protocol.EncodeKeyList(encoded)})
	if err != nil {
		return nil, err
	}
	if res.Status != protocol.StatusOK {
		return nil, errors.New("client: multi-del failed with status " + res.Status.String())
	}
	return protocol.DecodeStatusList(res.Value)
}

// SetIfVersion is the conditional write: it lands only when the
// current stamp equals (version, writerHash); both zero means
// only-if-absent. Success carries the new stamp; mismatch is
// StatusPreconditionFailed. Without the capability it emulates
// check-then-set with GetVersioned+Set (not atomic).
func (c *Client) SetIfVersion(key string, value []byte, version, writerHash uint64, ttl time.Duration) (protocol.Response, error) {
	if c.Capabilities().Features.Has(protocol.FeatureCAS) {
		return c.Do(protocol.Request{
			Opcode: protocol.OpSetIfVersion, Key: []byte(key), Value: value,
			Version: version, WriterNodeHash: writerHash, TTL: ttl,
		})
	}

	cur, err := c.GetVersioned(key)
	if err != nil {
		return cur, err
	}

	expectAbsent := version == 0 && writerHash == 0
	var matched bool
	if expectAbsent {
		matched = cur.Status == protocol.StatusNotFound
	} else {
		matched = cur.Status == protocol.StatusOK && cur.Version == version && cur.WriterNodeHash == writerHash
	}
	if !matched {
		return protocol.Response{Status: protocol.StatusPreconditionFailed}, nil
	}
	if ttl > 0 {
		return c.SetWithTTL(key, value, ttl)
	}
	return c.Set(key, value)
}

// Expire sets a relative TTL on an existing key.
func (c *Client) Expire(key string, ttl time.Duration) (protocol.Response, error) {
	if c.Capabilities().Features.Has(protocol.FeatureTTLOps) {
		return c.Do(protocol.Request{Opcode: protocol.OpExpire, Key: []byte(key), TTL: ttl})
	}

	cur, err := c.GetVersioned(key)
	if err != nil || cur.Status != protocol.StatusOK {
		return cur, err
	}
	return c.SetWithTTL(key, cur.Value, ttl)
}

// Persist clears a key's TTL.
func (c *Client) Persist(key string) (protocol.Response, error) {
	if c.Capabilities().Features.Has(protocol.FeatureTTLOps) {
		return c.Do(protocol.Request{Opcode: protocol.OpPersist, Key: []byte(key)})
	}

	cur, err := c.GetVersioned(key)
	if err != nil || cur.Status != protocol.StatusOK {
		return cur, err
	}
	return c.Set(key, cur.Value)
}

// TTL returns the remaining TTL in milliseconds (-1 = no expiry).
// NotFound when the key is absent.
func (c *Client) TTL(key string) (int64, protocol.Status, error) {
	if c.Capabilities().Features.Has(protocol.FeatureTTLOps) {
		res, err := c.Do(protocol.Request{Opcode: protocol.OpTTL, Key: []byte(key)})
		if err != nil || res.Status != protocol.StatusOK {
			return 0, res.Status, err
		}
		if len(res.Value) != 8 {
			return 0, protocol.StatusInternalError, errors.New("client: short ttl response")
		}
		return int64(binary.BigEndian.Uint64(res.Value)), res.Status, nil
	}

	res, err := c.GetVersioned(key)
	if err != nil || res.Status != protocol.StatusOK {
		return 0, res.Status, err
	}
	if res.ExpiresAt.IsNone() {
		return -1, res.Status, nil
	}

	remaining := max(res.ExpiresAt.UnixMilli()-time.Now().UnixMilli(), 0)
	return remaining, res.Status, nil
}

// Scan returns one node-local page: up to limit live keys with prefix
// strictly after cursor, plus the cursor for the next page (empty
// when exhausted). Requires FeatureScan.
func (c *Client) Scan(cursor, prefix string, limit uint32) ([]byte, [][]byte, error) {
	if !c.Capabilities().Features.Has(protocol.FeatureScan) {
		return nil, nil, errors.New("client: server does not support scan")
	}
	res, err := c.Do(protocol.Request{
		Opcode: protocol.OpScan, Key: []byte(cursor),
		Value: protocol.EncodeScanRequest([]byte(prefix), limit),
	})
	if err != nil {
		return nil, nil, err
	}
	if res.Status != protocol.StatusOK {
		return nil, nil, errors.New("client: scan failed with status " + res.Status.String())
	}
	return protocol.DecodeScanResponse(res.Value)
}
