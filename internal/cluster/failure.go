package cluster

import (
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rs/zerolog"

	"github.com/kraytos17/cinder/internal/log"
	"github.com/kraytos17/cinder/internal/metrics"
	"github.com/kraytos17/cinder/internal/net/protocol"
	"github.com/kraytos17/cinder/internal/obs"
)

// FailureDetector probes peers round-robin with Ping: consecutive failed
// probes (or a reply missing past the timeout) mark Suspect, and a Suspect
// persisting past the timeout escalates to Dead. A single transient
// failure never flaps the ring: suspicion needs SuspectThreshold
// consecutive failures, and success resets the streak.
type FailureDetector struct {
	clock     func() time.Time
	transport Sender
	table     *MembershipTable
	self      string
	timeout   atomic.Int64 // nanoseconds; SetSuspectTimeout is race-safe

	mu     sync.Mutex
	peers  []string
	next   int
	state  map[string]*peerState
	met    atomic.Pointer[metrics.Collector]
	logger atomic.Pointer[zerolog.Logger]
	// clusterFP is this node's expected cluster config fingerprint
	// ("" until published). Probe replies carry the peer's.
	clusterFP atomic.Value // string
}

type peerState struct {
	pending   bool
	sentAt    time.Time
	suspected bool
	since     time.Time
	failures  int
}

// SuspectThreshold is the consecutive-failure streak that marks Suspect.
const SuspectThreshold = 2

// NewFailureDetector builds a detector over table.
func NewFailureDetector(clock func() time.Time, t Sender, table *MembershipTable, self string, suspectTimeout time.Duration) *FailureDetector {
	if clock == nil {
		clock = time.Now
	}

	fd := &FailureDetector{clock: clock, transport: t, table: table, self: self, state: map[string]*peerState{}}
	fd.timeout.Store(int64(suspectTimeout))
	fd.clusterFP.Store("")
	return fd
}

// SetClusterFingerprint publishes the expected cluster config
// fingerprint probe replies are checked against. Empty disables the
// check (standalone, or peers predating fingerprints, whose replies
// carry no value and are accepted as before).
func (f *FailureDetector) SetClusterFingerprint(fp string) { f.clusterFP.Store(fp) }

// Start loads peers and rebuilds them on every membership change.
func (f *FailureDetector) Start() {
	f.mu.Lock()
	f.rebuildLocked()
	f.mu.Unlock()
	f.table.OnChange(func() {
		f.mu.Lock()
		defer f.mu.Unlock()
		f.rebuildLocked()
	})
}

// SetSuspectTimeout changes the timeout at runtime.
func (f *FailureDetector) SetSuspectTimeout(d time.Duration) { f.timeout.Store(int64(d)) }

// SetMetrics wires the observability collector (nil disables).
func (f *FailureDetector) SetMetrics(m *metrics.Collector) {
	f.met.Store(m)
}

// SetLogger installs the operational logger (nil selects Nop).
func (f *FailureDetector) SetLogger(l *zerolog.Logger) {
	if l == nil {
		nop := log.Nop()
		l = &nop
	}
	f.logger.Store(l)
}

func (f *FailureDetector) log() *zerolog.Logger {
	if l := f.logger.Load(); l != nil {
		return l
	}
	return &nopLogger
}

func (f *FailureDetector) suspectTimeout() time.Duration {
	return time.Duration(f.timeout.Load())
}

// Tick sweeps timed-out probes, escalates stale suspects, then probes the
// next eligible peer (not self, no pending probe, not dead). Dead peers
// are excluded at rebuild time, so the pick loop needs no table lookup:
// every candidate is a known non-dead member. A peer that dies between
// rebuild and pick may take one wasted probe; MarkSuspect is a no-op on
// Dead and revival arrives via gossip (which rebuilds the peer list).
func (f *FailureDetector) Tick() {
	now := f.clock()
	timeout := f.suspectTimeout()

	var timedOut, dead []string
	var target string
	f.mu.Lock()
	for peer, st := range f.state {
		if st.pending && now.Sub(st.sentAt) > timeout {
			st.pending = false
			timedOut = append(timedOut, peer)
		}
	}

	dead = f.escalateLocked(now, timeout)
	if len(f.peers) > 0 {
		for range f.peers {
			peer := f.peers[f.next%len(f.peers)]
			f.next = (f.next + 1) % len(f.peers)
			if peer == f.self {
				continue
			}
			if st, ok := f.state[peer]; ok && st.pending {
				continue
			}

			st := f.state[peer]
			if st == nil {
				st = &peerState{}
				f.state[peer] = st
			}

			st.pending = true
			st.sentAt = now
			target = peer
			break
		}
	}

	f.mu.Unlock()
	for _, peer := range timedOut {
		f.table.MarkSuspect(peer)
	}
	for _, peer := range dead {
		f.table.MarkDead(peer)
	}
	if target == "" {
		return
	}

	obs.IfPresent(&f.met, func(m *metrics.Collector) { m.ProbeSent.Add(1) })
	if e := f.log().Debug(); e != nil {
		e.Str("target", target).Msg("probing")
	}

	res, err := f.transport.Send(target, protocol.Request{Opcode: protocol.OpPing})
	acked := err == nil && res.Status == protocol.StatusOK
	fp := ""
	if acked && res.HasValue {
		fp = string(res.Value)
	}
	f.onProbeResult(target, acked, fp)
}

func (f *FailureDetector) onProbeResult(peer string, acked bool, fp string) {
	f.mu.Lock()
	st, ok := f.state[peer]
	if !ok {
		f.mu.Unlock()
		return
	}

	st.pending = false
	if acked {
		st.suspected = false
		st.failures = 0
	}

	var failures int
	if !acked {
		st.failures++
		failures = st.failures
		if !st.suspected {
			st.suspected = true
			st.since = f.clock()
		}
	}

	f.mu.Unlock()
	if acked {
		want, _ := f.clusterFP.Load().(string)
		if want != "" && fp != "" && fp != want {
			// Reachable but running a different cluster config:
			// refuse it (table holds it Dead; its gossip is
			// ignored) instead of reviving it into the ring.
			obs.IfPresent(&f.met, func(m *metrics.Collector) { m.ConfigMismatch.Add(1) })
			f.table.SetMemberFingerprint(peer, fp)
			f.table.MarkDead(peer)
			return
		}
		if fp != "" {
			f.table.SetMemberFingerprint(peer, fp)
		}

		info, _ := f.table.Get(peer)
		f.table.MarkAlive(peer, info.Incarnation)
		obs.IfPresent(&f.met, func(m *metrics.Collector) { m.ProbeReceived.Add(1) })
		return
	}
	// Sustained unreachable: suspect once the streak crosses the threshold;
	// a lone transient failure is tolerated without flapping the ring.
	if failures >= SuspectThreshold {
		f.table.MarkSuspect(peer)
	}
}

// escalateLocked returns suspects older than the timeout for Dead marking
// and clears their local streak. Caller holds mu; table mutations happen
// outside the lock.
func (f *FailureDetector) escalateLocked(now time.Time, timeout time.Duration) []string {
	var dead []string
	for peer, st := range f.state {
		if !st.suspected {
			continue
		}
		if info, ok := f.table.Get(peer); !ok || info.State != Suspect {
			continue
		}
		if now.Sub(st.since) > timeout {
			dead = append(dead, peer)
		}
	}
	for _, peer := range dead {
		if st, ok := f.state[peer]; ok {
			st.suspected = false
			st.failures = 0
		}
	}

	slices.Sort(dead)
	return dead
}

func (f *FailureDetector) rebuildLocked() {
	f.peers = f.peers[:0]
	for _, m := range f.table.Snapshot() {
		// Dead peers are never probed (MarkSuspect is a no-op on Dead and
		// revival arrives via gossip, which rebuilds this list), so keep
		// them out of the rotation instead of skipping them per tick.
		// Leaving peers are skipped the same way: drain intent is sticky,
		// the ring already excludes them, and their data is covered by
		// replicas, so there is nothing for the detector to decide.
		if m.ID != f.self && m.State != Dead && m.State != Leaving {
			f.peers = append(f.peers, m.ID)
		}
	}
	slices.Sort(f.peers)
}
