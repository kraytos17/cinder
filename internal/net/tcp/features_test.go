package tcp_test

import (
	"bytes"
	"encoding/binary"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/kraytos17/cinder/internal/client"
	"github.com/kraytos17/cinder/internal/counter"
	"github.com/kraytos17/cinder/internal/net/protocol"
	"github.com/kraytos17/cinder/internal/net/tcp"
	"github.com/kraytos17/cinder/internal/netport"
	"github.com/kraytos17/cinder/internal/store"
)

func TestHelloAdvertisesCapabilities(t *testing.T) {
	srv := tcp.NewServer(tcp.ServerConfig{NodeID: "node1", Store: store.NewLRUStore(1<<20, nil)})
	res := srv.Dispatch(protocol.Request{Opcode: protocol.OpHello})
	if res.Status != protocol.StatusOK || !res.HasValue {
		t.Fatalf("hello status=%v hasValue=%v", res.Status, res.HasValue)
	}
	info, err := protocol.DecodeHelloInfo(res.Value)
	if err != nil {
		t.Fatal(err)
	}
	if info.ProtocolVersion != protocol.Version || info.NodeID != "node1" {
		t.Fatalf("hello = %+v", info)
	}
	if info.MaxFrameBytes != (1<<20)-protocol.FrameHeaderSize {
		t.Fatalf("max frame = %d, want default", info.MaxFrameBytes)
	}
	for _, f := range []protocol.Feature{
		protocol.FeatureCounterAdjustResult, protocol.FeatureFingerprint,
		protocol.FeatureHello, protocol.FeatureMultiKey, protocol.FeatureCAS,
		protocol.FeatureTTLOps, protocol.FeatureScan, protocol.FeaturePipeline,
	} {
		if !info.Features.Has(f) {
			t.Errorf("feature %d not advertised", f)
		}
	}
}

func TestKeyValueSizeLimitsBoundary(t *testing.T) {
	srv := tcp.NewServer(tcp.ServerConfig{
		NodeID: "node1", Store: store.NewLRUStore(1<<20, nil),
		MaxKeyBytes: 4, MaxValueBytes: 4,
	})
	cases := []struct {
		name string
		req  protocol.Request
		want protocol.Status
	}{
		{"key at limit", protocol.Request{Opcode: protocol.OpSet, Key: []byte("kkkk"), Value: []byte("v")}, protocol.StatusOK},
		{"key over limit", protocol.Request{Opcode: protocol.OpSet, Key: []byte("kkkkk"), Value: []byte("v")}, protocol.StatusInvalidArgument},
		{"value at limit", protocol.Request{Opcode: protocol.OpSet, Key: []byte("k"), Value: []byte("vvvv")}, protocol.StatusOK},
		{"value over limit", protocol.Request{Opcode: protocol.OpSet, Key: []byte("k"), Value: []byte("vvvvv")}, protocol.StatusInvalidArgument},
		{"get key over limit", protocol.Request{Opcode: protocol.OpGet, Key: []byte("kkkkk")}, protocol.StatusInvalidArgument},
	}
	for _, tc := range cases {
		if res := srv.Dispatch(tc.req); res.Status != tc.want {
			t.Errorf("%s: status=%v want %v", tc.name, res.Status, tc.want)
		}
	}
}

func TestFrameLimitRefusedByHeader(t *testing.T) {
	l := listenTCP(t)
	srv := tcp.NewServer(tcp.ServerConfig{
		NodeID: "node1", Port: netport.Port(l.Addr().(*net.TCPAddr).Port),
		Store: store.NewLRUStore(1<<20, nil), MaxFrameBytes: 64,
	})
	go srv.Serve(l)
	t.Cleanup(srv.Shutdown)
	c, err := client.Dial(l.Addr().String(), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	res, err := c.Set("k", bytes.Repeat([]byte("v"), 200))
	if err != nil {
		t.Fatalf("oversize frame should be answered, not dropped: %v", err)
	}
	if res.Status != protocol.StatusInvalidArgument {
		t.Fatalf("oversize status=%v, want InvalidArgument", res.Status)
	}
	// The connection closes deliberately after the refusal.
	if _, err := c.Ping(); err == nil {
		t.Fatal("connection must close after frame-limit refusal")
	}
}

func TestMultiKeyOps(t *testing.T) {
	srv := tcp.NewServer(tcp.ServerConfig{NodeID: "node1", Store: store.NewLRUStore(1<<20, nil)})
	setRes := srv.Dispatch(protocol.Request{
		Opcode: protocol.OpMultiSet,
		Value: protocol.EncodeKVList([]protocol.KeyValue{
			{Key: []byte("a"), Value: []byte("1")},
			{Key: []byte("b"), Value: []byte("2")},
		}),
	})
	if setRes.Status != protocol.StatusOK {
		t.Fatalf("multi-set status=%v", setRes.Status)
	}
	statuses, err := protocol.DecodeStatusList(setRes.Value)
	if err != nil || len(statuses) != 2 || statuses[0] != protocol.StatusOK || statuses[1] != protocol.StatusOK {
		t.Fatalf("multi-set statuses=%v err=%v", statuses, err)
	}

	getRes := srv.Dispatch(protocol.Request{
		Opcode: protocol.OpMultiGet,
		Value:  protocol.EncodeKeyList([][]byte{[]byte("a"), []byte("missing")}),
	})
	items, err := protocol.DecodeMultiGetResult(getRes.Value)
	if err != nil || len(items) != 2 {
		t.Fatalf("multi-get items=%+v err=%v", items, err)
	}
	if items[0].Status != protocol.StatusOK || string(items[0].Value) != "1" {
		t.Fatalf("multi-get[0]=%+v", items[0])
	}
	if items[1].Status != protocol.StatusNotFound {
		t.Fatalf("multi-get[1]=%+v, want NotFound", items[1])
	}

	delRes := srv.Dispatch(protocol.Request{
		Opcode: protocol.OpMultiDel,
		Value:  protocol.EncodeKeyList([][]byte{[]byte("a")}),
	})
	statuses, err = protocol.DecodeStatusList(delRes.Value)
	if err != nil || len(statuses) != 1 || statuses[0] != protocol.StatusOK {
		t.Fatalf("multi-del statuses=%v err=%v", statuses, err)
	}
	if _, ok := srv.Store().GetVersioned("a"); ok {
		if e, _ := srv.Store().GetVersioned("a"); !e.Tombstone {
			t.Fatal("multi-del left live value for a")
		}
	}

	// Malformed payloads are whole-request InvalidArgument.
	bad := srv.Dispatch(protocol.Request{Opcode: protocol.OpMultiGet, Value: []byte{0, 0, 0, 9, 'x'}})
	if bad.Status != protocol.StatusInvalidArgument {
		t.Fatalf("malformed multi-get status=%v", bad.Status)
	}
}

func TestSetIfVersionCAS(t *testing.T) {
	srv := tcp.NewServer(tcp.ServerConfig{NodeID: "node1", Store: store.NewLRUStore(1<<20, nil)})

	// Set-if-absent wins once.
	res := srv.Dispatch(protocol.Request{Opcode: protocol.OpSetIfVersion, Key: []byte("k"), Value: []byte("v1")})
	if res.Status != protocol.StatusOK {
		t.Fatalf("setnx status=%v", res.Status)
	}
	res2 := srv.Dispatch(protocol.Request{Opcode: protocol.OpSetIfVersion, Key: []byte("k"), Value: []byte("v2")})
	if res2.Status != protocol.StatusPreconditionFailed {
		t.Fatalf("second setnx status=%v, want PreconditionFailed", res2.Status)
	}

	// CAS on the current stamp wins and advances it.
	res3 := srv.Dispatch(protocol.Request{
		Opcode: protocol.OpSetIfVersion, Key: []byte("k"), Value: []byte("v2"),
		Version: res.Version, WriterNodeHash: res.WriterNodeHash,
	})
	if res3.Status != protocol.StatusOK || res3.Version == res.Version {
		t.Fatalf("cas status=%v version=%d (was %d)", res3.Status, res3.Version, res.Version)
	}
	// The old stamp is now stale.
	res4 := srv.Dispatch(protocol.Request{
		Opcode: protocol.OpSetIfVersion, Key: []byte("k"), Value: []byte("v3"),
		Version: res.Version, WriterNodeHash: res.WriterNodeHash,
	})
	if res4.Status != protocol.StatusPreconditionFailed {
		t.Fatalf("stale cas status=%v", res4.Status)
	}
	if got, _ := srv.Store().Get("k"); string(got) != "v2" {
		t.Fatalf("value=%q, want v2", got)
	}
}

func TestSetIfVersionConcurrentExactlyOneWinner(t *testing.T) {
	srv := tcp.NewServer(tcp.ServerConfig{NodeID: "node1", Store: store.NewLRUStore(1<<20, nil)})
	seed := srv.Dispatch(protocol.Request{Opcode: protocol.OpSet, Key: []byte("k"), Value: []byte("v0")})
	if seed.Status != protocol.StatusOK {
		t.Fatalf("seed status=%v", seed.Status)
	}
	cur, ok := srv.Store().GetVersioned("k")
	if !ok {
		t.Fatal("seeded key missing")
	}
	const racers = 16
	var wg sync.WaitGroup
	var mu sync.Mutex
	wins := 0
	for range racers {
		wg.Go(func() {
			res := srv.Dispatch(protocol.Request{
				Opcode: protocol.OpSetIfVersion, Key: []byte("k"), Value: []byte("winner"),
				Version: cur.Version, WriterNodeHash: cur.WriterNodeHash,
			})
			mu.Lock()
			if res.Status == protocol.StatusOK {
				wins++
			}
			mu.Unlock()
		})
	}
	wg.Wait()
	if wins != 1 {
		t.Fatalf("CAS winners=%d, want exactly 1", wins)
	}
}

func TestTTLOps(t *testing.T) {
	clock := store.NewManualClock(time.Now())
	st := store.NewLRUStore(1<<20, clock)
	srv := tcp.NewServer(tcp.ServerConfig{
		NodeID: "node1", Store: st, Clock: clock, ClockNow: clock.Now,
	})
	set := srv.Dispatch(protocol.Request{Opcode: protocol.OpSet, Key: []byte("k"), Value: []byte("v"), TTL: time.Hour})
	if set.Status != protocol.StatusOK {
		t.Fatalf("set status=%v", set.Status)
	}
	ttlRes := srv.Dispatch(protocol.Request{Opcode: protocol.OpTTL, Key: []byte("k")})
	if ttlRes.Status != protocol.StatusOK || len(ttlRes.Value) != 8 {
		t.Fatalf("ttl status=%v len=%d", ttlRes.Status, len(ttlRes.Value))
	}
	if rem := int64(binary.BigEndian.Uint64(ttlRes.Value)); rem != int64(time.Hour/time.Millisecond) {
		t.Fatalf("ttl remaining=%dms, want 3600000", rem)
	}
	persist := srv.Dispatch(protocol.Request{Opcode: protocol.OpPersist, Key: []byte("k")})
	if persist.Status != protocol.StatusOK {
		t.Fatalf("persist status=%v", persist.Status)
	}
	ttlRes = srv.Dispatch(protocol.Request{Opcode: protocol.OpTTL, Key: []byte("k")})
	if rem := int64(binary.BigEndian.Uint64(ttlRes.Value)); rem != -1 {
		t.Fatalf("ttl after persist=%d, want -1", rem)
	}
	if res := srv.Dispatch(protocol.Request{Opcode: protocol.OpExpire, Key: []byte("k"), TTL: 30 * time.Minute}); res.Status != protocol.StatusOK {
		t.Fatalf("expire status=%v", res.Status)
	}
	clock.Advance(31 * time.Minute)
	if _, ok := st.GetVersioned("k"); ok {
		t.Fatal("key survived its expire deadline")
	}
	if res := srv.Dispatch(protocol.Request{Opcode: protocol.OpTTL, Key: []byte("missing")}); res.Status != protocol.StatusNotFound {
		t.Fatalf("ttl missing status=%v, want NotFound", res.Status)
	}
	if res := srv.Dispatch(protocol.Request{Opcode: protocol.OpExpire, Key: []byte("missing"), TTL: time.Minute}); res.Status != protocol.StatusNotFound {
		t.Fatalf("expire missing status=%v, want NotFound", res.Status)
	}
}

func TestScanPaging(t *testing.T) {
	srv := tcp.NewServer(tcp.ServerConfig{NodeID: "node1", Store: store.NewLRUStore(1<<20, nil)})
	for _, k := range []string{"a1", "a2", "b1"} {
		if res := srv.Dispatch(protocol.Request{Opcode: protocol.OpSet, Key: []byte(k), Value: []byte("v")}); res.Status != protocol.StatusOK {
			t.Fatalf("seed %s status=%v", k, res.Status)
		}
	}
	scan := func(cursor string) ([]byte, [][]byte, protocol.Status) {
		res := srv.Dispatch(protocol.Request{
			Opcode: protocol.OpScan, Key: []byte(cursor),
			Value: protocol.EncodeScanRequest([]byte("a"), 1),
		})
		if res.Status != protocol.StatusOK {
			return nil, nil, res.Status
		}
		next, keys, err := protocol.DecodeScanResponse(res.Value)
		if err != nil {
			t.Fatal(err)
		}
		return next, keys, res.Status
	}
	next, keys, _ := scan("")
	if len(keys) != 1 || string(keys[0]) != "a1" || string(next) != "a1" {
		t.Fatalf("page1 keys=%q cursor=%q", keys, next)
	}
	next, keys, _ = scan(string(next))
	if len(keys) != 1 || string(keys[0]) != "a2" || len(next) != 0 {
		t.Fatalf("page2 keys=%q cursor=%q, want exhausted", keys, next)
	}
}

func TestPipelineOrdered(t *testing.T) {
	l := listenTCP(t)
	srv := tcp.NewServer(tcp.ServerConfig{
		NodeID: "node1", Port: netport.Port(l.Addr().(*net.TCPAddr).Port),
		Store: store.NewLRUStore(1<<20, nil),
	})
	go srv.Serve(l)
	t.Cleanup(srv.Shutdown)
	c, err := client.Dial(l.Addr().String(), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	res, err := c.Pipeline([]protocol.Request{
		{Opcode: protocol.OpSet, Key: []byte("x"), Value: []byte("1")},
		{Opcode: protocol.OpSet, Key: []byte("y"), Value: []byte("2")},
		{Opcode: protocol.OpGet, Key: []byte("x")},
		{Opcode: protocol.OpGet, Key: []byte("y")},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(res) != 4 {
		t.Fatalf("pipeline responses=%d, want 4", len(res))
	}
	if string(res[2].Value) != "1" || string(res[3].Value) != "2" {
		t.Fatalf("pipeline order broken: %q %q", res[2].Value, res[3].Value)
	}
}

func TestClusterMultiAndScanAll(t *testing.T) {
	addrs, stop := goCluster(t)
	defer stop()
	cl, err := client.NewCluster(client.ClusterConfig{
		Nodes: []client.NodeAddr{
			{ID: "node1", Host: "127.0.0.1", Port: netport.Port(portOf(t, addrs["node1"]))},
			{ID: "node2", Host: "127.0.0.1", Port: netport.Port(portOf(t, addrs["node2"]))},
		},
		RPCTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()

	kvs := []client.KV{
		{Key: "mk1", Value: []byte("v1")},
		{Key: "mk2", Value: []byte("v2")},
		{Key: "mk3", Value: []byte("v3")},
	}
	statuses, err := cl.MultiSet(kvs)
	if err != nil {
		t.Fatal(err)
	}
	for i, st := range statuses {
		if st != protocol.StatusOK {
			t.Fatalf("multi-set[%d]=%v", i, st)
		}
	}
	items, err := cl.MultiGet([]string{"mk1", "mk2", "missing"})
	if err != nil {
		t.Fatal(err)
	}
	if string(items[0].Value) != "v1" || string(items[1].Value) != "v2" || items[2].Status != protocol.StatusNotFound {
		t.Fatalf("multi-get=%+v", items)
	}
	keys, err := cl.ScanAll("mk")
	if err != nil {
		t.Fatal(err)
	}
	if len(keys) != 3 {
		t.Fatalf("scan-all=%v, want 3 mk keys", keys)
	}
	statuses, err = cl.MultiDel([]string{"mk1", "mk3"})
	if err != nil {
		t.Fatal(err)
	}
	for i, st := range statuses {
		if st != protocol.StatusOK {
			t.Fatalf("multi-del[%d]=%v", i, st)
		}
	}
	items, err = cl.MultiGet([]string{"mk1"})
	if err != nil {
		t.Fatal(err)
	}
	if items[0].Status != protocol.StatusNotFound {
		t.Fatalf("deleted key still readable: %+v", items[0])
	}
}

// TestLegacyServerFallback drives the client against a fake
// pre-Phase-6 server that rejects OpHello (and would reject every
// additive opcode): capabilities come back legacy-zero and the
// counter-adjust-result falls back to adjust+readback.
func TestLegacyServerFallback(t *testing.T) {
	cs := counter.NewStore(1 << 20)
	if _, err := cs.AdjustValue("ctr", "node1", 7, false); err != nil {
		t.Fatal(err)
	}
	cst, _ := cs.Get("ctr")
	counterBytes := cst.Encode()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		buf := make([]byte, protocol.FrameHeaderSize)
		for {
			if _, err := io.ReadFull(conn, buf); err != nil {
				return
			}
			n := int(binary.BigEndian.Uint32(buf[3:7]))
			payload := make([]byte, n)
			if _, err := io.ReadFull(conn, payload); err != nil {
				return
			}
			var res protocol.Response
			switch protocol.Opcode(buf[2]) {
			case protocol.OpCounterGet:
				res = protocol.Response{Status: protocol.StatusOK, Value: counterBytes, HasValue: true}
			case protocol.OpCounterAdjust:
				res = protocol.Response{Status: protocol.StatusOK}
			default:
				// Pre-Phase-6 servers reject unknown opcodes at
				// decode time; OpHello lands in this bucket.
				res = protocol.Response{Status: protocol.StatusInvalidArgument}
			}
			out, err := protocol.EncodeResponse(res)
			if err != nil {
				return
			}
			if _, err := conn.Write(out); err != nil {
				return
			}
		}
	}()

	c, err := client.Dial(ln.Addr().String(), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if got := c.Capabilities(); got.Features != 0 {
		t.Fatalf("legacy capabilities features=%d, want 0", got.Features)
	}
	res, err := c.CounterAdjustResult("ctr", 0, false)
	if err != nil {
		t.Fatal(err)
	}
	v, err := protocol.DecodeCounterAdjustResult(res)
	if err != nil {
		t.Fatal(err)
	}
	if v != 7 {
		t.Fatalf("fallback adjust-result=%d, want 7", v)
	}
}
