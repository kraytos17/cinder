package protocol

import (
	"bytes"
	"reflect"
	"testing"
)

func TestHelloGoldenBytes(t *testing.T) {
	info := HelloInfo{ProtocolVersion: 6, Features: Feature(0b101), MaxFrameBytes: 1024, NodeID: "n1", Fingerprint: "fp"}
	want := []byte{6, 0, 0, 0, 0, 0, 0, 0, 5, 0, 0, 4, 0, 0, 2, 'n', '1', 0, 2, 'f', 'p'}
	if got := EncodeHelloInfo(info); !bytes.Equal(got, want) {
		t.Fatalf("encode = %v, want %v", got, want)
	}
	got, err := DecodeHelloInfo(want)
	if err != nil {
		t.Fatal(err)
	}
	if got != info {
		t.Fatalf("decode = %+v, want %+v", got, info)
	}
	for _, bad := range [][]byte{
		want[:10],
		append(append([]byte{}, want...), 0),
		{},
	} {
		if _, err := DecodeHelloInfo(bad); err == nil {
			t.Fatalf("malformed hello %v accepted", bad)
		}
	}
}

func TestMultiCodecsRoundTrip(t *testing.T) {
	keys := [][]byte{[]byte("a"), []byte(""), []byte("longer-key")}
	decoded, err := DecodeKeyList(EncodeKeyList(keys))
	if err != nil || len(decoded) != len(keys) {
		t.Fatalf("key list = %q err=%v", decoded, err)
	}
	for i := range keys {
		if !bytes.Equal(decoded[i], keys[i]) {
			t.Fatalf("key list[%d] = %q, want %q", i, decoded[i], keys[i])
		}
	}
	kvs := []KeyValue{{Key: []byte("k1"), Value: []byte("v1")}, {Key: []byte("k2"), Value: nil}}
	decodedKV, err := DecodeKVList(EncodeKVList(kvs))
	if err != nil || len(decodedKV) != 2 || string(decodedKV[0].Value) != "v1" || len(decodedKV[1].Value) != 0 {
		t.Fatalf("kv list = %+v err=%v", decodedKV, err)
	}
	items := []MultiGetItem{{Status: StatusOK, Value: []byte("v")}, {Status: StatusNotFound}, {Status: StatusNotReady, Value: []byte("node2")}}
	decodedItems, err := DecodeMultiGetResult(EncodeMultiGetResult(items))
	if err != nil || len(decodedItems) != 3 || decodedItems[1].Status != StatusNotFound || string(decodedItems[2].Value) != "node2" {
		t.Fatalf("multi-get = %+v err=%v", decodedItems, err)
	}
	statuses := []Status{StatusOK, StatusInvalidArgument}
	decodedStatuses, err := DecodeStatusList(EncodeStatusList(statuses))
	if err != nil || !reflect.DeepEqual(decodedStatuses, statuses) {
		t.Fatalf("statuses = %v err=%v", decodedStatuses, err)
	}
}

func TestMultiCodecsMalformed(t *testing.T) {
	if _, err := DecodeKeyList([]byte{0, 0, 0, 5, 'a'}); err == nil {
		t.Fatal("truncated key list accepted")
	}
	if _, err := DecodeKVList([]byte{0, 0, 0, 1, 'k'}); err == nil {
		t.Fatal("truncated kv list accepted")
	}
	if _, err := DecodeMultiGetResult([]byte{0, 0, 0, 2, 0}); err == nil {
		t.Fatal("short multi-get result accepted")
	}
	if _, err := DecodeMultiGetResult(append(EncodeMultiGetResult(nil), 9)); err == nil {
		t.Fatal("trailing bytes accepted")
	}
	if _, err := DecodeStatusList([]byte{0, 0, 0, 3, 0}); err == nil {
		t.Fatal("short status list accepted")
	}
	// Count claiming more than the cap is rejected before allocation.
	big := []byte{0x00, 0x10, 0x01, 0x00} // 1_048_832 > MaxBatchKeys
	if _, err := DecodeStatusList(big); err == nil {
		t.Fatal("over-cap status list accepted")
	}
}

func TestScanCodecRoundTrip(t *testing.T) {
	prefix, limit, err := DecodeScanRequest(EncodeScanRequest([]byte("ab"), 7))
	if err != nil || string(prefix) != "ab" || limit != 7 {
		t.Fatalf("scan request = %q %d err=%v", prefix, limit, err)
	}
	cursor, keys, err := DecodeScanResponse(EncodeScanResponse([]byte("a2"), [][]byte{[]byte("a1"), []byte("a2")}))
	if err != nil || string(cursor) != "a2" || len(keys) != 2 || string(keys[1]) != "a2" {
		t.Fatalf("scan response = %q %q err=%v", cursor, keys, err)
	}
	if _, _, err := DecodeScanRequest([]byte{0, 0}); err == nil {
		t.Fatal("short scan request accepted")
	}
}

func FuzzDecodeHelloInfo(f *testing.F) {
	f.Add(EncodeHelloInfo(HelloInfo{ProtocolVersion: 6, Features: 5, MaxFrameBytes: 1024, NodeID: "n1", Fingerprint: "fp"}))
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, b []byte) {
		info, err := DecodeHelloInfo(b)
		if err != nil {
			return
		}
		again, err := DecodeHelloInfo(EncodeHelloInfo(info))
		if err != nil || again != info {
			t.Fatalf("not a fixed point: %+v -> %+v err=%v", info, again, err)
		}
	})
}

func FuzzDecodeMultiPayloads(f *testing.F) {
	f.Add(EncodeKeyList([][]byte{[]byte("k")}))
	f.Add(EncodeKVList([]KeyValue{{Key: []byte("k"), Value: []byte("v")}}))
	f.Add(EncodeMultiGetResult([]MultiGetItem{{Status: StatusOK, Value: []byte("v")}}))
	f.Add(EncodeStatusList([]Status{StatusOK}))
	f.Add(EncodeScanResponse([]byte("c"), [][]byte{[]byte("k")}))
	f.Fuzz(func(t *testing.T, b []byte) {
		// Every decoder must reject or round-trip without panicking.
		if keys, err := DecodeKeyList(b); err == nil {
			again, err := DecodeKeyList(EncodeKeyList(keys))
			if err != nil || !reflect.DeepEqual(again, keys) {
				t.Fatalf("key list not fixed point: %v", err)
			}
		}
		if items, err := DecodeMultiGetResult(b); err == nil {
			again, err := DecodeMultiGetResult(EncodeMultiGetResult(items))
			if err != nil || len(again) != len(items) {
				t.Fatalf("multi-get not fixed point: %v", err)
			}
		}
		if cursor, keys, err := DecodeScanResponse(b); err == nil {
			c2, k2, err := DecodeScanResponse(EncodeScanResponse(cursor, keys))
			if err != nil || !bytes.Equal(c2, cursor) || !reflect.DeepEqual(k2, keys) {
				t.Fatalf("scan response not fixed point: %v", err)
			}
		}
	})
}
