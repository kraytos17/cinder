package client

import (
	"crypto/tls"
	"encoding/binary"
	"encoding/json/v2"
	"math"
	"math/rand/v2"
	"slices"
	"sync"
	"time"

	"github.com/kraytos17/cinder/internal/counter"
	"github.com/kraytos17/cinder/internal/hashring"
	"github.com/kraytos17/cinder/internal/net/protocol"
)

// Routing bounds limit the number of cached owner overrides and redirect
// hops per call. A redirect loop therefore terminates instead of
// repeatedly spending the retry budget.
const (
	maxLearnedOwners = 4096
	maxRedirectHops  = 4
)

// ClusterConfig configures a multi-node client.
type ClusterConfig struct {
	Nodes        []NodeAddr
	MaxRetries   int           // attempts beyond the first (0 = no retry)
	BaseBackoff  time.Duration // exponential: base * 2^attempt, ±20% jitter
	RPCTimeout   time.Duration // per-RPC deadline (0 = no timeout)
	TLS          *tls.Config   // nil = plaintext; tlscfg.Client otherwise
	ClientSecret string        // client auth credential (empty = open)
}

// Cluster routes requests to ring owners, follows ownership redirects,
// and retries Timeout/NotReady responses with backoff. Reads route around
// bare-NotReady owners (warming/quorum-blocked with no redirect) via the
// next ring-ordered replica within the hop budget; writes stay
// owner-routed. It is safe for concurrent use. Redirects and read
// alternates share the retry budget and are bounded by a hop limit and
// visited-node set. Transport failures discard the learned owner so the
// next attempt resolves through the ring.
type Cluster struct {
	ring        *hashring.Ring
	pool        *Pool
	addrs       map[string]NodeAddr
	maxRetries  int
	baseBackoff time.Duration

	mu      sync.Mutex
	learned map[string]string
	// unready tracks owners that recently answered bare NotReady (warming
	// miss or quorum failure with no redirect) or transport errors. Reads
	// route around them until the cooldown expires; writes stay
	// owner-routed and ignore this cache.
	unready map[string]time.Time
}

// NewCluster builds a client over nodes. The ring contains every supplied
// node ID; unknown IDs fail at the pool and follow the configured retry
// behavior.
func NewCluster(cfg ClusterConfig) (*Cluster, error) {
	ring, err := hashring.New(hashring.DefaultVNodes, 0)
	if err != nil {
		return nil, err
	}

	addrs := make(map[string]NodeAddr, len(cfg.Nodes))
	ids := make([]string, 0, len(cfg.Nodes))
	for _, n := range cfg.Nodes {
		addrs[n.ID] = n
		ids = append(ids, n.ID)
	}
	if err := ring.SetNodes(ids); err != nil {
		return nil, err
	}

	pool := newPoolTLS(cfg.Nodes, cfg.RPCTimeout, cfg.TLS)
	if cfg.ClientSecret != "" {
		pool.SetSecrets(Secrets{Client: cfg.ClientSecret})
	}
	return &Cluster{
		ring:        ring,
		pool:        pool,
		addrs:       addrs,
		maxRetries:  cfg.MaxRetries,
		baseBackoff: cfg.BaseBackoff,
		learned:     make(map[string]string),
		unready:     make(map[string]time.Time),
	}, nil
}

// Close drops all pooled connections.
func (c *Cluster) Close() {
	c.pool.Close()
}

func (c *Cluster) preferredNode(key string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if node, ok := c.learned[key]; ok {
		return node
	}
	return c.ring.GetNode(key)
}

func (c *Cluster) learnOwner(key, node string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.learned) >= maxLearnedOwners {
		clear(c.learned)
	}
	c.learned[key] = node
}

func (c *Cluster) forgetOwner(key string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.learned, key)
}

// unreadyTTL bounds how long a bare-NotReady owner is avoided by reads.
// It reuses the retry backoff so orchestrated restarts
// avoid the warming owner across attempts, while a zero
// backoff still yields a short cooldown instead of hammering.
func (c *Cluster) unreadyTTL() time.Duration {
	if c.baseBackoff <= 0 {
		return 200 * time.Millisecond
	}
	return c.baseBackoff
}

func (c *Cluster) markUnready(node string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.unready[node] = time.Now().Add(c.unreadyTTL())
}

func (c *Cluster) isUnready(node string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	until, ok := c.unready[node]
	if !ok {
		return false
	}
	if time.Now().After(until) {
		delete(c.unready, node)
		return false
	}
	return true
}

// replicaCandidates returns the ring-ordered replica set for key, capped
// to the known nodes. Without an explicit replica factor the client tries
// every known node in ring order; visited/unready filtering bounds the
// actual fan-out per operation.
func (c *Cluster) replicaCandidates(key string) []string {
	n := min(len(c.addrs), int(hashring.MaxReplicas))
	if n < 1 {
		return nil
	}

	nodes, err := c.ring.GetNodes(key, hashring.ReplicaCount(n))
	if err != nil || len(nodes) == 0 {
		if owner := c.ring.GetNode(key); owner != "" {
			return []string{owner}
		}
		return nil
	}
	return nodes
}

// pickAlternate returns the first replica candidate not yet visited,
// preferring nodes not in unready cooldown. The second pass accepts an
// unready-but-unvisited candidate so a fully warming set still makes
// progress instead of stalling.
func (c *Cluster) pickAlternate(key string, visited []string) (string, bool) {
	cands := c.replicaCandidates(key)
	for _, cand := range cands {
		if slices.Contains(visited, cand) {
			continue
		}
		if !c.isUnready(cand) {
			return cand, true
		}
	}
	for _, cand := range cands {
		if !slices.Contains(visited, cand) {
			return cand, true
		}
	}
	return "", false
}

// refreshTopology asks reachable configured members for their membership
// view after an RPC transport failure. A stale learned owner may have been
// gracefully drained and stopped; forgetting only the per-key override is
// insufficient because the static client ring still includes that node.
// Replace the ring with the union of Alive IDs reported by healthy peers,
// and clear learned overrides so subsequent attempts use the refreshed
// ring. If no peer answers, leave the existing view unchanged.
func (c *Cluster) refreshTopology(failed string) bool {
	type member struct {
		ID    string `json:"id"`
		State string `json:"state"`
	}
	alive := make([]string, 0, len(c.addrs))
	seen := make(map[string]struct{}, len(c.addrs))
	for id := range c.addrs {
		if id == failed {
			continue
		}

		res, err := c.pool.Send(id, protocol.Request{Opcode: protocol.OpAdminCluster})
		if err != nil || res.Status != protocol.StatusOK || !res.HasValue {
			continue
		}

		var members []member
		if err := json.Unmarshal(res.Value, &members); err != nil {
			continue
		}
		for _, m := range members {
			if m.ID == "" || m.State != "alive" {
				continue
			}
			if _, ok := c.addrs[m.ID]; !ok {
				continue
			}
			seen[m.ID] = struct{}{}
		}
	}
	for id := range seen {
		alive = append(alive, id)
	}
	if len(alive) == 0 {
		return false
	}
	if err := c.ring.SetNodes(alive); err != nil {
		return false
	}

	c.mu.Lock()
	clear(c.learned)
	c.mu.Unlock()
	return true
}

// tryFollowRedirect registers a followable ownership redirect: the target
// must be fresh (not the node just asked, not already visited) and the
// hop budget must hold. Learned addresses register first so nodes outside
// the client config stay reachable.
func (c *Cluster) tryFollowRedirect(key string, res protocol.Response, node string, visited []string, hops int) (string, bool) {
	if res.Status != protocol.StatusNotReady {
		return "", false
	}

	target, ok := ParseRedirectTarget(string(res.Value))
	if !ok || target.ID == node || hops >= maxRedirectHops {
		return "", false
	}
	if slices.Contains(visited, target.ID) {
		return "", false
	}
	if target.HasAddress() {
		c.pool.AddAddr(target.ID, target.Host, target.Port)
	}

	c.learnOwner(key, target.ID)
	return target.ID, true
}

func retryBackoff(attempt int, base time.Duration) time.Duration {
	if base <= 0 {
		return 0
	}

	delay := int64(base)
	for range attempt {
		if delay > int64(time.Duration(math.MaxInt64))/2 {
			return time.Duration(math.MaxInt64)
		}
		delay *= 2
	}
	return time.Duration(delay)
}

func jitterBackoff(delay time.Duration) time.Duration {
	if delay <= 0 {
		return delay
	}

	jitter := 0.8 + rand.Float64()*0.4
	maxDuration := time.Duration(math.MaxInt64)
	if float64(delay) >= float64(maxDuration)/jitter {
		return maxDuration
	}

	d := time.Duration(float64(delay) * jitter)
	return max(d, time.Nanosecond)
}

// sendToOwner routes one request, following redirects within the hop
// budget and retrying Timeout/NotReady/transport errors with backoff.
// Transport errors forget the learned owner so the next attempt
// re-resolves via the ring. When allowAlternate is set (idempotent reads),
// a bare NotReady with no redirect target marks the owner unready and the
// operation tries the next ring-ordered replica within the hop budget
// instead of hammering the same warming owner; writes stay owner-routed.
func (c *Cluster) sendToOwner(key string, req protocol.Request, allowAlternate bool) (protocol.Response, error) {
	node := c.preferredNode(key)
	if allowAlternate && c.isUnready(node) {
		if alt, ok := c.pickAlternate(key, []string{node}); ok {
			node = alt
		}
	}

	var visited []string
	hops := 0
	var lastErr error
	for attempt := 0; attempt <= c.maxRetries; attempt++ {
		res, err := c.pool.Send(node, req)
		if err == nil {
			if next, ok := c.tryFollowRedirect(key, res, node, visited, hops); ok {
				visited = append(visited, node)
				node = next
				hops++
				attempt-- // follows reuse this attempt's budget
				continue
			}
			if res.Status == protocol.StatusTimeout || res.Status == protocol.StatusNotReady {
				if allowAlternate && res.Status == protocol.StatusNotReady && hops < maxRedirectHops {
					c.markUnready(node)
					visited = append(visited, node)
					if alt, ok := c.pickAlternate(key, visited); ok {
						node = alt
						hops++
						attempt-- // alternates reuse this attempt's budget
						continue
					}
				}
				if attempt == c.maxRetries {
					return res, nil
				}

				time.Sleep(jitterBackoff(retryBackoff(attempt, c.baseBackoff)))
				continue
			}
			return res, nil
		}

		lastErr = err
		if allowAlternate {
			c.markUnready(node)
		}

		c.refreshTopology(node)
		if allowAlternate && hops < maxRedirectHops {
			visited = append(visited, node)
			if alt, ok := c.pickAlternate(key, visited); ok {
				node = alt
				// Forget the stale override so a later redirect can
				// re-teach the owner; the alternate is tried now.
				c.forgetOwner(key)
				hops++
				attempt-- // alternates reuse this attempt's budget
				continue
			}
		}

		node = c.preferredNodeAfterForget(key)
		if attempt == c.maxRetries {
			break
		}
		time.Sleep(jitterBackoff(retryBackoff(attempt, c.baseBackoff)))
	}
	return protocol.Response{}, lastErr
}

func (c *Cluster) preferredNodeAfterForget(key string) string {
	c.forgetOwner(key)
	return c.preferredNode(key)
}

// Set stores value under key at its ring owner.
func (c *Cluster) Set(key string, value []byte) (protocol.Response, error) {
	return c.sendToOwner(key, protocol.Request{Opcode: protocol.OpSet, Key: []byte(key), Value: value}, false)
}

// SetWithTTL stores value with a relative TTL at its ring owner.
func (c *Cluster) SetWithTTL(key string, value []byte, ttl time.Duration) (protocol.Response, error) {
	return c.sendToOwner(key, protocol.Request{Opcode: protocol.OpSet, Key: []byte(key), Value: value, TTL: ttl}, false)
}

// Get fetches the live value from its ring owner.
func (c *Cluster) Get(key string) (protocol.Response, error) {
	return c.sendToOwner(key, protocol.Request{Opcode: protocol.OpGet, Key: []byte(key)}, true)
}

// Del deletes key at its ring owner via a versioned tombstone.
func (c *Cluster) Del(key string) (protocol.Response, error) {
	return c.sendToOwner(key, protocol.Request{Opcode: protocol.OpDel, Key: []byte(key)}, false)
}

// GetVersioned fetches the entry with LWW metadata.
func (c *Cluster) GetVersioned(key string) (protocol.Response, error) {
	return c.sendToOwner(key, protocol.Request{Opcode: protocol.OpGetVersioned, Key: []byte(key)}, true)
}

// CounterAdjust increments/decrements key's PN-counter at its ring owner
// (redirect-following comes free: adjusts are owner-routed NotReady
// redirects, exactly like writes).
func (c *Cluster) CounterAdjust(key string, delta uint64, decrement bool) (protocol.Response, error) {
	return c.sendToOwner(key, protocol.Request{Opcode: protocol.OpCounterAdjust, Key: []byte(key), CounterDelta: delta, CounterDecrement: decrement}, false)
}

// CounterAdjustResult is the owner-routed result-bearing form of
// CounterAdjust. When the owner advertises the capability it uses
// OpCounterAdjustResult (atomic at the owner); otherwise it falls
// back to OpCounterAdjust plus a CounterGet readback.
func (c *Cluster) CounterAdjustResult(key string, delta uint64, decrement bool) (protocol.Response, error) {
	owner := c.preferredNode(key)
	if caps, err := c.pool.Capabilities(owner); err == nil && caps.Features.Has(protocol.FeatureCounterAdjustResult) {
		return c.sendToOwner(key, protocol.Request{Opcode: protocol.OpCounterAdjustResult, Key: []byte(key), CounterDelta: delta, CounterDecrement: decrement}, false)
	}

	res, err := c.CounterAdjust(key, delta, decrement)
	if err != nil || res.Status != protocol.StatusOK {
		return res, err
	}

	get, err := c.CounterGet(key)
	if err != nil {
		return protocol.Response{}, err
	}
	if get.Status != protocol.StatusOK {
		return get, nil
	}

	st, err := counter.DecodePNCounter(get.Value)
	if err != nil {
		return protocol.Response{}, err
	}

	var body [8]byte
	binary.BigEndian.PutUint64(body[:], uint64(st.Value()))
	res.Value = body[:]
	res.HasValue = true
	return res, nil
}

// CounterGet fetches key's PN-counter state via the owner (served from any
// local copy when present, redirected on miss, like reads).
func (c *Cluster) CounterGet(key string) (protocol.Response, error) {
	return c.sendToOwner(key, protocol.Request{Opcode: protocol.OpCounterGet, Key: []byte(key)}, true)
}

// Ping pings a specific node by id (no routing).
func (c *Cluster) Ping(node string) (protocol.Response, error) {
	return c.pool.Send(node, protocol.Request{Opcode: protocol.OpPing})
}

// groupByOwner partitions indexes by preferred ring owner.
func (c *Cluster) groupByOwner(keys []string) map[string][]int {
	groups := make(map[string][]int)
	for i, k := range keys {
		n := c.preferredNode(k)
		groups[n] = append(groups[n], i)
	}
	return groups
}

// MultiGet fetches keys partitioned by ring owner: one OpMultiGet per
// owner when advertised, per-key Get fallback for legacy owners and
// for keys the batch could not serve. Results align with keys.
func (c *Cluster) MultiGet(keys []string) ([]protocol.MultiGetItem, error) {
	items := make([]protocol.MultiGetItem, len(keys))
	for node, idxs := range c.groupByOwner(keys) {
		pending := idxs
		if caps, err := c.pool.Capabilities(node); err == nil && caps.Features.Has(protocol.FeatureMultiKey) {
			encoded := make([][]byte, len(idxs))
			for j, i := range idxs {
				encoded[j] = []byte(keys[i])
			}

			res, err := c.pool.Send(node, protocol.Request{Opcode: protocol.OpMultiGet, Value: protocol.EncodeKeyList(encoded)})
			if err == nil && res.Status == protocol.StatusOK {
				if decoded, derr := protocol.DecodeMultiGetResult(res.Value); derr == nil && len(decoded) == len(idxs) {
					pending = pending[:0]
					for j, i := range idxs {
						if decoded[j].Status == protocol.StatusNotReady {
							pending = append(pending, i)
							continue
						}
						items[i] = decoded[j]
					}
				}
			}
		}
		for _, i := range pending {
			res, err := c.Get(keys[i])
			if err != nil {
				return nil, err
			}
			items[i] = protocol.MultiGetItem{Status: res.Status, Value: res.Value}
		}
	}
	return items, nil
}

// MultiSet stores pairs partitioned by ring owner with per-key
// statuses; legacy owners and unserved keys fall back to per-key Set.
func (c *Cluster) MultiSet(kvs []KV) ([]protocol.Status, error) {
	statuses := make([]protocol.Status, len(kvs))
	keys := make([]string, len(kvs))
	for i, kv := range kvs {
		keys[i] = kv.Key
	}
	for node, idxs := range c.groupByOwner(keys) {
		pending := idxs
		if caps, err := c.pool.Capabilities(node); err == nil && caps.Features.Has(protocol.FeatureMultiKey) {
			encoded := make([]protocol.KeyValue, len(idxs))
			for j, i := range idxs {
				encoded[j] = protocol.KeyValue{Key: []byte(kvs[i].Key), Value: kvs[i].Value}
			}

			res, err := c.pool.Send(node, protocol.Request{Opcode: protocol.OpMultiSet, Value: protocol.EncodeKVList(encoded)})
			if err == nil && res.Status == protocol.StatusOK {
				if decoded, derr := protocol.DecodeStatusList(res.Value); derr == nil && len(decoded) == len(idxs) {
					pending = pending[:0]
					for j, i := range idxs {
						if decoded[j] == protocol.StatusNotReady {
							pending = append(pending, i)
							continue
						}
						statuses[i] = decoded[j]
					}
				}
			}
		}
		for _, i := range pending {
			res, err := c.Set(kvs[i].Key, kvs[i].Value)
			if err != nil {
				return nil, err
			}
			statuses[i] = res.Status
		}
	}
	return statuses, nil
}

// MultiDel deletes keys partitioned by ring owner with per-key
// statuses; legacy owners and unserved keys fall back to per-key Del.
func (c *Cluster) MultiDel(keys []string) ([]protocol.Status, error) {
	statuses := make([]protocol.Status, len(keys))
	for node, idxs := range c.groupByOwner(keys) {
		pending := idxs
		if caps, err := c.pool.Capabilities(node); err == nil && caps.Features.Has(protocol.FeatureMultiKey) {
			encoded := make([][]byte, len(idxs))
			for j, i := range idxs {
				encoded[j] = []byte(keys[i])
			}

			res, err := c.pool.Send(node, protocol.Request{Opcode: protocol.OpMultiDel, Value: protocol.EncodeKeyList(encoded)})
			if err == nil && res.Status == protocol.StatusOK {
				if decoded, derr := protocol.DecodeStatusList(res.Value); derr == nil && len(decoded) == len(idxs) {
					pending = pending[:0]
					for j, i := range idxs {
						if decoded[j] == protocol.StatusNotReady {
							pending = append(pending, i)
							continue
						}
						statuses[i] = decoded[j]
					}
				}
			}
		}
		for _, i := range pending {
			res, err := c.Del(keys[i])
			if err != nil {
				return nil, err
			}
			statuses[i] = res.Status
		}
	}
	return statuses, nil
}

// ScanAll enumerates every live key with prefix across all known
// nodes: it pages each node's local scan to exhaustion, dedups
// (replicas share keys under RF>1), and returns keys sorted. Cost is
// O(cluster size); use Client.Scan for one node's page.
func (c *Cluster) ScanAll(prefix string) ([]string, error) {
	seen := make(map[string]bool)
	for node := range c.addrs {
		cl, err := c.pool.connFor(node)
		if err != nil {
			continue // unreachable node: its keys surface from replicas
		}

		cursor := ""
		for {
			next, keys, err := cl.Scan(cursor, prefix, protocol.MaxBatchKeys)
			if err != nil {
				break
			}
			for _, k := range keys {
				seen[string(k)] = true
			}
			if len(next) == 0 {
				break
			}
			cursor = string(next)
		}
	}

	out := make([]string, 0, len(seen))
	for k := range seen {
		out = append(out, k)
	}

	slices.Sort(out)
	return out, nil
}
