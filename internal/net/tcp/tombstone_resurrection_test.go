package tcp_test

import (
	"testing"
	"time"

	"github.com/kraytos17/cinder/internal/ae"
	"github.com/kraytos17/cinder/internal/cluster"
	"github.com/kraytos17/cinder/internal/counter"
	"github.com/kraytos17/cinder/internal/net/protocol"
	"github.com/kraytos17/cinder/internal/net/tcp"
	"github.com/kraytos17/cinder/internal/netport"
	"github.com/kraytos17/cinder/internal/store"
)

func TestAntiEntropyRejectsReplicaPastTombstoneGrace(t *testing.T) {
	clock := store.NewManualClock(time.Now())
	st := store.NewLRUStore(1<<20, clock)
	st.SetTombstoneGCInterval(time.Hour)
	if err := st.RemoveVersioned("k", 2, 1); err != nil {
		t.Fatal(err)
	}
	srv := tcp.NewServer(tcp.ServerConfig{
		NodeID: "node-a", Port: netport.Port(7001), Store: st,
		Clock: clock, ClockNow: clock.Now,
	})
	if err := srv.ConfigureCluster([]tcp.Peer{{ID: "node-b", Host: "127.0.0.1", Port: netport.Port(7002)}}); err != nil {
		t.Fatal(err)
	}
	srv.ConfigureAntiEntropy(16, 1<<20)

	// The tombstone expires while the old replica is offline.
	srv.Table().MarkAlive("node-b", 1)
	srv.Table().MarkDead("node-b")
	clock.Advance(2 * time.Hour)
	st.EvictExpired()
	if _, ok := st.GetVersioned("k"); ok {
		t.Fatal("tombstone should have expired before stale replica returns")
	}
	// The stale replica revives after a 2h absence: its outage exceeds
	// the 1h tombstone grace, so it is flagged bootstrap-required.
	srv.Table().ApplyRumor(cluster.NodeInfo{ID: "node-b", State: cluster.Alive, Incarnation: 2})
	stale := store.Entry{Value: []byte("old-value"), Version: 1, WriterNodeHash: 9}
	syncBytes, err := (ae.SyncMessage{Entries: []ae.SyncItem{{Key: "k", Entry: stale}}}).Encode()
	if err != nil {
		t.Fatal(err)
	}
	res := srv.Dispatch(protocol.Request{
		Opcode: protocol.OpAntiEntropySync, Value: syncBytes,
		AuthenticatedNode: "node-b",
	})
	if res.Status != protocol.StatusNotReady {
		t.Fatalf("stale peer AE status=%v, want NotReady", res.Status)
	}
	if got := srv.Metrics().TombstoneResurrectionBlocked.Load(); got != 1 {
		t.Fatalf("blocked metric=%d, want 1", got)
	}
	if e, ok := st.GetVersioned("k"); ok {
		t.Fatalf("stale value was applied: %+v", e)
	}

	// A peer that leaves and rejoins inside the retention window is
	// accepted normally: the short outage replaces the flagged one.
	srv.Table().MarkDead("node-b")
	clock.Advance(30 * time.Minute)
	srv.Table().ApplyRumor(cluster.NodeInfo{ID: "node-b", State: cluster.Alive, Incarnation: 3})
	res = srv.Dispatch(protocol.Request{
		Opcode: protocol.OpAntiEntropySync, Value: syncBytes,
		AuthenticatedNode: "node-b",
	})
	if res.Status != protocol.StatusOK {
		t.Fatalf("within-grace peer AE status=%v, want OK", res.Status)
	}
}

func TestTombstoneResurrectionReproducedAfterGC(t *testing.T) {
	clock := store.NewManualClock(time.Unix(100, 0))
	staleReplica := store.NewLRUStore(1<<20, clock)
	primary := store.NewLRUStore(1<<20, clock)
	staleReplica.SetTombstoneGCInterval(time.Second)
	primary.SetTombstoneGCInterval(time.Second)
	if err := staleReplica.PutVersioned("k", store.Entry{Value: []byte("old"), Version: 1, WriterNodeHash: 9}); err != nil {
		t.Fatal(err)
	}
	if err := primary.RemoveVersioned("k", 2, 1); err != nil {
		t.Fatal(err)
	}
	clock.Advance(2 * time.Second)
	if n := primary.EvictExpired(); n != 1 {
		t.Fatalf("expired tombstones=%d, want 1", n)
	}
	if err := primary.PutVersioned("k", staleReplicaEntry(t, staleReplica, "k")); err != nil {
		t.Fatal(err)
	}
	if got, ok := primary.Get("k"); !ok || string(got) != "old" {
		t.Fatalf("resurrection reproduction failed: value=%q present=%v", got, ok)
	}
}

func TestTombstoneGraceDefaultIsTwentyFourHours(t *testing.T) {
	st := store.NewLRUStore(1<<20, nil)
	if got := st.TombstoneGCInterval(); got != 24*time.Hour {
		t.Fatalf("default tombstone GC=%v, want 24h", got)
	}
}

// bootstrapTestServer builds a node-a with a 1h tombstone grace whose
// peer node-b either revived after a 2h absence (absent=true, flagged
// bootstrap-required) or stayed continuously alive (absent=false).
func bootstrapTestServer(t *testing.T, absent bool) (*tcp.Server, *store.Store, *store.ManualClock) {
	t.Helper()
	clock := store.NewManualClock(time.Now())
	st := store.NewLRUStore(1<<20, clock)
	st.SetTombstoneGCInterval(time.Hour)
	if err := st.RemoveVersioned("k", 2, 1); err != nil {
		t.Fatal(err)
	}
	srv := tcp.NewServer(tcp.ServerConfig{
		NodeID: "node-a", Port: netport.Port(7001), Store: st,
		Clock: clock, ClockNow: clock.Now,
	})
	if err := srv.ConfigureCluster([]tcp.Peer{{ID: "node-b", Host: "127.0.0.1", Port: netport.Port(7002)}}); err != nil {
		t.Fatal(err)
	}
	srv.ConfigureAntiEntropy(16, 1<<20)
	if absent {
		srv.Table().MarkDead("node-b")
		clock.Advance(2 * time.Hour)
		st.EvictExpired()
		srv.Table().ApplyRumor(cluster.NodeInfo{ID: "node-b", State: cluster.Alive, Incarnation: 2})
	} else {
		clock.Advance(3 * time.Hour)
	}
	return srv, st, clock
}

// TestBootstrapFenceCoversAllIngressPaths pins the Step 3.5 fence: a
// member revived after an over-grace absence cannot push stale state
// through any ingress path, while digest pull still passes.
func TestBootstrapFenceCoversAllIngressPaths(t *testing.T) {
	srv, st, _ := bootstrapTestServer(t, true)
	cs := counter.NewStore(1 << 20)
	if _, err := cs.AdjustValue("ctr", "node-b", 5, false); err != nil {
		t.Fatal(err)
	}
	cst, ok := cs.Get("ctr")
	if !ok {
		t.Fatal("counter bundle missing")
	}
	bundle := cst.Encode()

	blocked := []protocol.Request{
		{Opcode: protocol.OpReplicate, Key: []byte("rk"), Value: []byte("old"), Version: 1, WriterNodeHash: 9},
		{Opcode: protocol.OpHint, Key: []byte("hk"), Value: []byte("old"), Version: 1, WriterNodeHash: 9},
		{Opcode: protocol.OpCounterMerge, Key: []byte("ctr"), Value: bundle},
		{Opcode: protocol.OpCounterAntiEntropy, Value: bundle},
		{Opcode: protocol.OpGetVersioned, Key: []byte("k")},
	}
	for i, req := range blocked {
		req.AuthenticatedNode = "node-b"
		if res := srv.Dispatch(req); res.Status != protocol.StatusNotReady {
			t.Fatalf("path %d opcode %d: status=%v, want NotReady", i, req.Opcode, res.Status)
		}
	}
	if got := srv.Metrics().TombstoneResurrectionBlocked.Load(); got != uint64(len(blocked)) {
		t.Fatalf("blocked metric=%d, want %d", got, len(blocked))
	}
	for _, key := range []string{"rk", "hk"} {
		if _, ok := st.GetVersioned(key); ok {
			t.Fatalf("fenced write for %q was applied", key)
		}
	}

	// Digest requests are the pull resync path and still pass the fence.
	res := srv.Dispatch(protocol.Request{Opcode: protocol.OpAntiEntropyDigest, AuthenticatedNode: "node-b"})
	if res.Status == protocol.StatusNotReady {
		t.Fatal("digest from flagged peer must pass the fence (pull resync)")
	}

	// Unauthenticated senders cannot be attributed to a member, so the
	// fence does not apply (documented limitation; requires
	// --shared-secret to close).
	res = srv.Dispatch(protocol.Request{
		Opcode: protocol.OpReplicate, Key: []byte("rk"), Value: []byte("old"), Version: 1, WriterNodeHash: 9,
	})
	if res.Status == protocol.StatusPermissionDenied {
		t.Fatalf("unauthenticated replicate status=%v (open auth expected OK)", res.Status)
	}
}

// TestBootstrapFenceIgnoresContinuousMembership pins the false
// positive the old JoinedAt-age fence had: a member alive continuously
// far longer than the tombstone grace is never flagged.
func TestBootstrapFenceIgnoresContinuousMembership(t *testing.T) {
	srv, _, _ := bootstrapTestServer(t, false)
	res := srv.Dispatch(protocol.Request{
		Opcode: protocol.OpReplicate, Key: []byte("rk"), Value: []byte("v"),
		Version: 1, WriterNodeHash: 9, AuthenticatedNode: "node-b",
	})
	if res.Status != protocol.StatusOK {
		t.Fatalf("continuous member replicate status=%v, want OK", res.Status)
	}
	if got := srv.Metrics().TombstoneResurrectionBlocked.Load(); got != 0 {
		t.Fatalf("blocked metric=%d, want 0", got)
	}
}

func staleReplicaEntry(t *testing.T, st *store.Store, key string) store.Entry {
	t.Helper()
	e, ok := st.GetVersioned(key)
	if !ok {
		t.Fatalf("stale replica missing %q", key)
	}
	return e
}
