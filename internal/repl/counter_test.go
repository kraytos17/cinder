package repl

import (
	"testing"
	"testing/synctest"

	"github.com/kraytos17/cinder/internal/store"
	"github.com/kraytos17/cinder/internal/testkit"
)

// ReplicateCounter fans out OpCounterMerge to every replica except self,
// best-effort: failures queue no hints (counter merges are not LWW).
func TestReplicateCounterFansOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ft := testkit.NewStores("n1", "n2")
		local := store.NewLRUStore(1<<20, nil)
		m := NewManager(Config{Local: local, Self: "n1", Clock: nil, Transport: ft})
		m.ReplicateCounter("k", []byte("state"), []string{"n1", "n2"}, 0, 0)
		// The fan-out is fire-and-forget goroutines; Wait parks until
		// they all finish instead of sleeping a fixed 200ms.
		synctest.Wait()
		n2sends := ft.SendCount("n2")
		n1sends := ft.SendCount("n1")
		if n2sends != 1 {
			t.Fatalf("sends to n2 = %d, want 1", n2sends)
		}
		if n1sends != 0 {
			t.Fatalf("sends to self = %d, want 0", n1sends)
		}
		if got := m.HintCount(); got != 0 {
			t.Fatalf("hints = %d, want 0", got)
		}
	})
}

// Failed counter sends queue an in-memory hint; once the replica
// heals, ReplayHints delivers the merge.
func TestReplicateCounterFailureHintsAndReplays(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ft := testkit.NewStores("n1", "n2")
		ft.Fail["n2"] = true
		local := store.NewLRUStore(1<<20, nil)
		m := NewManager(Config{Local: local, Self: "n1", Clock: nil, Transport: ft})
		m.ReplicateCounter("k", []byte("state"), []string{"n2"}, 0, 0)
		synctest.Wait()
		if got := m.HintCount(); got != 1 {
			t.Fatalf("hints = %d, want 1", got)
		}
		if got := m.HintsDropped(); got != 0 {
			t.Fatalf("dropped = %d, want 0", got)
		}
		before := ft.SendCount("n2")
		delete(ft.Fail, "n2")
		if n := m.ReplayHints(); n != 1 {
			t.Fatalf("replayed = %d, want 1", n)
		}
		if got := ft.SendCount("n2"); got != before+1 {
			t.Fatalf("sends to n2 = %d, want %d after replay", got, before+1)
		}
		if got := m.HintCount(); got != 0 {
			t.Fatalf("hints after replay = %d, want 0", got)
		}
	})
}

// Empty state sends nothing.
func TestReplicateCounterEmptyNoSend(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ft := testkit.NewStores("n1", "n2")
		local := store.NewLRUStore(1<<20, nil)
		m := NewManager(Config{Local: local, Self: "n1", Clock: nil, Transport: ft})
		m.ReplicateCounter("k", nil, []string{"n2"}, 0, 0)
		synctest.Wait()
		if ft.SendCount("n2") != 0 {
			t.Fatal("empty state sent")
		}
	})
}
