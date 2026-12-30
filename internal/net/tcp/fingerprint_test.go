package tcp_test

import (
	"net"
	"testing"
	"time"

	"github.com/kraytos17/cinder/internal/cluster"
	"github.com/kraytos17/cinder/internal/net/tcp"
	"github.com/kraytos17/cinder/internal/netport"
	"github.com/kraytos17/cinder/internal/store"
)

// TestFingerprintMismatchRefusesJoin runs two real nodes whose AE
// bucket counts differ: each must refuse the other at probe time
// (peer held Dead, mismatch counted) instead of silently forming a
// corrupt cluster.
func TestFingerprintMismatchRefusesJoin(t *testing.T) {
	ids := []string{"node1", "node2"}
	buckets := map[string]uint32{"node1": 256, "node2": 128}
	listeners := make(map[string]net.Listener, len(ids))
	ports := make(map[string]int, len(ids))
	for _, id := range ids {
		l := listenTCP(t)
		listeners[id] = l
		ports[id] = l.Addr().(*net.TCPAddr).Port
	}
	nodes := make(map[string]*tcp.Server, len(ids))
	for _, id := range ids {
		other := "node2"
		if id == "node2" {
			other = "node1"
		}
		srv := tcp.NewServer(tcp.ServerConfig{
			NodeID: id, Port: netport.Port(ports[id]),
			Store: store.NewLRUStore(1<<20, nil),
		})
		peers := []tcp.Peer{{ID: other, Host: "127.0.0.1", Port: netport.Port(ports[other])}}
		if err := srv.ConfigureCluster(peers); err != nil {
			t.Fatal(err)
		}
		srv.ConfigureAntiEntropy(buckets[id], 1<<20)
		srv.SetProbeInterval(50 * time.Millisecond)
		srv.SetSuspectTimeout(300 * time.Millisecond)
		go srv.Serve(listeners[id])
		t.Cleanup(srv.Shutdown)
		nodes[id] = srv
	}

	deadline := time.Now().Add(10 * time.Second)
	for {
		done := true
		for _, id := range ids {
			other := "node2"
			if id == "node2" {
				other = "node1"
			}
			if info, ok := nodes[id].Table().Get(other); !ok || info.State != cluster.Dead {
				done = false
			}
			if nodes[id].Metrics().ConfigMismatch.Load() < 1 {
				done = false
			}
		}
		if done {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("mismatched nodes never refused each other: "+
				"node1 peer=%v mismatches=%d, node2 peer=%v mismatches=%d",
				peerState(nodes["node1"], "node2"), nodes["node1"].Metrics().ConfigMismatch.Load(),
				peerState(nodes["node2"], "node1"), nodes["node2"].Metrics().ConfigMismatch.Load())
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func peerState(srv *tcp.Server, id string) cluster.NodeState {
	info, _ := srv.Table().Get(id)
	return info.State
}
