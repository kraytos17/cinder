package cluster

import (
	"reflect"
	"testing"
	"time"

	"github.com/kraytos17/cinder/internal/metrics"
	"github.com/kraytos17/cinder/internal/net/protocol"
	"github.com/kraytos17/cinder/internal/testkit"
)

func TestConfigFingerprint(t *testing.T) {
	base := ConfigFingerprint(2, 150, 256)
	if again := ConfigFingerprint(2, 150, 256); again != base {
		t.Fatalf("not deterministic: %q vs %q", again, base)
	}
	if ConfigFingerprint(0, 150, 256) != ConfigFingerprint(1, 150, 256) {
		t.Fatal("rf<=0 must normalize to 1")
	}
	for name, fp := range map[string]string{
		"rf":      ConfigFingerprint(3, 150, 256),
		"vnodes":  ConfigFingerprint(2, 151, 256),
		"buckets": ConfigFingerprint(2, 150, 128),
	} {
		if fp == base {
			t.Errorf("%s change must change fingerprint", name)
		}
	}
}

func TestFingerprintTrailerCompat(t *testing.T) {
	view := []NodeInfo{
		{ID: "n1", Host: "127.0.0.1", Port: 7000, State: Alive, Incarnation: 3},
		{ID: "n2", Host: "127.0.0.1", Port: 7001, State: Leaving, Incarnation: 7},
	}
	enc := EncodeViewWithFingerprint(view, "abc123")
	if fp := ViewFingerprint(enc); fp != "abc123" {
		t.Fatalf("ViewFingerprint=%q, want abc123", fp)
	}
	// Pre-fingerprint decoders skip the trailer and see the same view.
	if got := DecodeView(enc); !reflect.DeepEqual(got, view) {
		t.Fatalf("DecodeView with trailer = %+v, want %+v", got, view)
	}
	if fp := ViewFingerprint(EncodeView(view)); fp != "" {
		t.Fatalf("legacy view fingerprint=%q, want empty", fp)
	}
	if got := EncodeViewWithFingerprint(nil, "x"); got != "cfg:x" || ViewFingerprint(got) != "x" {
		t.Fatalf("empty view trailer = %q", got)
	}
	// A node id literally starting cfg: is a node entry, not a trailer.
	tricky := EncodeView([]NodeInfo{{ID: "cfg:9", Host: "h", Port: 1, State: Alive}})
	if fp := ViewFingerprint(tricky); fp != "" {
		t.Fatalf("node id cfg:9 misread as trailer %q", fp)
	}
}

func TestTableRefusesMismatchedMember(t *testing.T) {
	clk := time.Now
	tb := NewMembershipTable("n1", clk)
	tb.Seed([]NodeInfo{{ID: "n2", Host: "h2", Port: 7001}})
	tb.SetExpectedFingerprint("mine")

	if !tb.SetMemberFingerprint("n2", "other") {
		t.Fatal("first mismatch report must change the table")
	}
	if n, _ := tb.Get("n2"); n.State != Dead {
		t.Fatalf("mismatched member state=%v, want Dead", n.State)
	}
	// Gossip and probe-acks from the refused member must not revive it.
	tb.ApplyRumor(NodeInfo{ID: "n2", Host: "h2", Port: 7001, State: Alive, Incarnation: 99})
	tb.MarkAlive("n2", 99)
	if n, _ := tb.Get("n2"); n.State != Dead {
		t.Fatalf("refused member revived: %+v", n)
	}
	// Reporting the matching fingerprint un-refuses it; the next ack
	// revives it through the normal path.
	tb.SetMemberFingerprint("n2", "mine")
	tb.MarkAlive("n2", 99)
	if n, _ := tb.Get("n2"); n.State != Alive {
		t.Fatalf("matching member not revivable: %+v", n)
	}
}

func TestGossipDropsMismatchedTrailer(t *testing.T) {
	clk := time.Now
	tb := NewMembershipTable("n1", clk)
	tb.SetExpectedFingerprint("mine")
	gm := NewGossipManager(clk, testkit.Func(func(string, protocol.Request) (protocol.Response, error) {
		return protocol.Response{Status: protocol.StatusOK}, nil
	}), tb, "n1", time.Second)

	bad := EncodeViewWithFingerprint([]NodeInfo{{ID: "n9", Host: "h9", Port: 7009, State: Alive}}, "other")
	gm.HandleMessage("n9", []byte(bad))
	if _, ok := tb.Get("n9"); ok {
		t.Fatal("mismatched sender's view was applied")
	}
	good := EncodeViewWithFingerprint([]NodeInfo{{ID: "n9", Host: "h9", Port: 7009, State: Alive}}, "mine")
	gm.HandleMessage("n9", []byte(good))
	if _, ok := tb.Get("n9"); !ok {
		t.Fatal("matching sender's view was dropped")
	}
}

func TestProbeFingerprintMismatchRefused(t *testing.T) {
	clk := time.Now

	// Mismatched reply value: refused, counted, never revived.
	tb := NewMembershipTable("n1", clk)
	tb.Seed([]NodeInfo{{ID: "n2"}})
	tb.SetExpectedFingerprint("mine")
	met := metrics.NewCollector()
	fd := NewFailureDetector(clk, testkit.Func(func(string, protocol.Request) (protocol.Response, error) {
		return protocol.Response{Status: protocol.StatusOK, Value: []byte("other"), HasValue: true}, nil
	}), tb, "n1", 30*time.Second)
	fd.SetMetrics(met)
	fd.SetClusterFingerprint("mine")
	fd.Start()
	fd.Tick()
	if n, _ := tb.Get("n2"); n.State != Dead {
		t.Fatalf("mismatched probe peer state=%v, want Dead", n.State)
	}
	if got := met.ConfigMismatch.Load(); got != 1 {
		t.Fatalf("ConfigMismatch=%d, want 1", got)
	}

	// Legacy reply with no value: accepted as before (rolling upgrade).
	tb2 := NewMembershipTable("n1", clk)
	tb2.Seed([]NodeInfo{{ID: "n2"}})
	tb2.SetExpectedFingerprint("mine")
	fd2 := NewFailureDetector(clk, testkit.NewScript(), tb2, "n1", 30*time.Second)
	fd2.SetClusterFingerprint("mine")
	fd2.Start()
	fd2.Tick()
	if n, _ := tb2.Get("n2"); n.State != Alive {
		t.Fatalf("legacy probe peer state=%v, want Alive", n.State)
	}
	if n, _ := tb2.Get("n2"); n.ConfigFP != "" {
		t.Fatalf("legacy peer fingerprint=%q, want empty", n.ConfigFP)
	}
}
