package protocol

import (
	"encoding/binary"
	"fmt"
)

// Feature bits advertised in OpHello responses.
// Clients gate additive opcodes on these bits and fall
// back to the legacy v6 opcodes when a bit is absent (pre-Phase-6
// servers answer OpHello with a decode error or an empty value).
type Feature uint64

const (
	// FeatureCounterAdjustResult: OpCounterAdjustResult (22).
	FeatureCounterAdjustResult Feature = 1 << iota
	// FeatureFingerprint: PING replies and gossip views carry the
	// cluster config fingerprint.
	FeatureFingerprint
	// FeatureHello: OpHello (23) itself.
	FeatureHello
	// FeatureMultiKey: OpMultiGet/MultiSet/MultiDel (24-26).
	FeatureMultiKey
	// FeatureCAS: OpSetIfVersion (27).
	FeatureCAS
	// FeatureTTLOps: OpExpire/OpTTL/OpPersist (28-30).
	FeatureTTLOps
	// FeatureScan: OpScan (31).
	FeatureScan
	// FeaturePipeline: ordered pipelining on one connection.
	FeaturePipeline
)

// Has reports whether the feature bit is set.
func (f Feature) Has(o Feature) bool { return f&o == o }

// HelloInfo is the OpHello response payload: the answering server's
// protocol version, feature bitmask, frame ceiling, node id, and
// cluster config fingerprint (empty until published).
type HelloInfo struct {
	ProtocolVersion uint8
	Features        Feature
	MaxFrameBytes   uint32
	NodeID          string
	Fingerprint     string
}

// EncodeHelloInfo serializes info as
// [version u8][features u64BE][maxFrame u32BE][nodeLen u16BE][node]
// [fpLen u16BE][fingerprint], all integers big-endian.
func EncodeHelloInfo(info HelloInfo) []byte {
	out := make([]byte, 0, 17+len(info.NodeID)+len(info.Fingerprint))
	out = append(out, info.ProtocolVersion)
	out = binary.BigEndian.AppendUint64(out, uint64(info.Features))
	out = binary.BigEndian.AppendUint32(out, info.MaxFrameBytes)
	out = binary.BigEndian.AppendUint16(out, uint16(len(info.NodeID)))
	out = append(out, info.NodeID...)
	out = binary.BigEndian.AppendUint16(out, uint16(len(info.Fingerprint)))
	out = append(out, info.Fingerprint...)
	return out
}

// DecodeHelloInfo parses EncodeHelloInfo output strictly: truncated
// or trailing bytes are an error.
func DecodeHelloInfo(b []byte) (HelloInfo, error) {
	var info HelloInfo
	if len(b) < 17 {
		return info, fmt.Errorf("hello: short payload %d bytes", len(b))
	}

	info.ProtocolVersion = b[0]
	info.Features = Feature(binary.BigEndian.Uint64(b[1:9]))
	info.MaxFrameBytes = binary.BigEndian.Uint32(b[9:13])
	rest := b[13:]
	nodeLen := int(binary.BigEndian.Uint16(rest))
	rest = rest[2:]
	if len(rest) < nodeLen+2 {
		return info, fmt.Errorf("hello: truncated node id")
	}

	info.NodeID = string(rest[:nodeLen])
	rest = rest[nodeLen:]
	fpLen := int(binary.BigEndian.Uint16(rest))
	rest = rest[2:]
	if len(rest) != fpLen {
		return info, fmt.Errorf("hello: fingerprint length %d, %d bytes left", fpLen, len(rest))
	}

	info.Fingerprint = string(rest)
	return info, nil
}

// MaxBatchKeys bounds multi-key payloads on both sides of the wire.
const MaxBatchKeys = 4096

func appendU32Bytes(out, b []byte) []byte {
	out = binary.BigEndian.AppendUint32(out, uint32(len(b)))
	return append(out, b...)
}

type byteReader struct {
	b []byte
}

func (r *byteReader) bytes() ([]byte, bool) {
	if len(r.b) < 4 {
		return nil, false
	}

	n := int(binary.BigEndian.Uint32(r.b))
	r.b = r.b[4:]
	if n < 0 || n > len(r.b) {
		return nil, false
	}

	out := r.b[:n]
	r.b = r.b[n:]
	return out, true
}

// EncodeKeyList serializes keys as repeated [u32BE len][bytes].
func EncodeKeyList(keys [][]byte) []byte {
	var out []byte
	for _, k := range keys {
		out = appendU32Bytes(out, k)
	}
	return out
}

// DecodeKeyList parses EncodeKeyList output strictly.
func DecodeKeyList(b []byte) ([][]byte, error) {
	r := byteReader{b: b}
	var keys [][]byte
	for len(r.b) > 0 {
		k, ok := r.bytes()
		if !ok {
			return nil, fmt.Errorf("key list: truncated entry")
		}

		keys = append(keys, append([]byte(nil), k...))
		if len(keys) > MaxBatchKeys {
			return nil, fmt.Errorf("key list: more than %d keys", MaxBatchKeys)
		}
	}
	return keys, nil
}

// KeyValue is one MultiSet entry.
type KeyValue struct {
	Key   []byte
	Value []byte
}

// EncodeKVList serializes entries as repeated
// [u32BE keyLen][key][u32BE valLen][value].
func EncodeKVList(kvs []KeyValue) []byte {
	var out []byte
	for _, kv := range kvs {
		out = appendU32Bytes(out, kv.Key)
		out = appendU32Bytes(out, kv.Value)
	}
	return out
}

// DecodeKVList parses EncodeKVList output strictly.
func DecodeKVList(b []byte) ([]KeyValue, error) {
	r := byteReader{b: b}
	var kvs []KeyValue
	for len(r.b) > 0 {
		k, ok := r.bytes()
		if !ok {
			return nil, fmt.Errorf("kv list: truncated key")
		}

		v, ok := r.bytes()
		if !ok {
			return nil, fmt.Errorf("kv list: truncated value")
		}
		kvs = append(kvs, KeyValue{
			Key:   append([]byte(nil), k...),
			Value: append([]byte(nil), v...),
		})
		if len(kvs) > MaxBatchKeys {
			return nil, fmt.Errorf("kv list: more than %d entries", MaxBatchKeys)
		}
	}
	return kvs, nil
}

// MultiGetItem is one MultiGet result: a per-key status and, on OK,
// the value.
type MultiGetItem struct {
	Status Status
	Value  []byte
}

// EncodeMultiGetResult serializes items as [u32BE count] then per item
// [status u8][u32BE valLen][value].
func EncodeMultiGetResult(items []MultiGetItem) []byte {
	out := binary.BigEndian.AppendUint32(nil, uint32(len(items)))
	for _, it := range items {
		out = append(out, uint8(it.Status))
		out = appendU32Bytes(out, it.Value)
	}
	return out
}

// DecodeMultiGetResult parses EncodeMultiGetResult output strictly.
func DecodeMultiGetResult(b []byte) ([]MultiGetItem, error) {
	if len(b) < 4 {
		return nil, fmt.Errorf("multi-get result: short payload")
	}

	n := int(binary.BigEndian.Uint32(b))
	if n > MaxBatchKeys {
		return nil, fmt.Errorf("multi-get result: count %d over cap", n)
	}

	r := byteReader{b: b[4:]}
	items := make([]MultiGetItem, 0, n)
	for range n {
		if len(r.b) < 1 {
			return nil, fmt.Errorf("multi-get result: truncated status")
		}

		st := Status(r.b[0])
		r.b = r.b[1:]
		v, ok := r.bytes()
		if !ok {
			return nil, fmt.Errorf("multi-get result: truncated value")
		}
		items = append(items, MultiGetItem{Status: st, Value: append([]byte(nil), v...)})
	}
	if len(r.b) != 0 {
		return nil, fmt.Errorf("multi-get result: %d trailing bytes", len(r.b))
	}
	return items, nil
}

// EncodeStatusList serializes per-key statuses as [u32BE count][status u8...].
func EncodeStatusList(statuses []Status) []byte {
	out := binary.BigEndian.AppendUint32(nil, uint32(len(statuses)))
	for _, st := range statuses {
		out = append(out, uint8(st))
	}
	return out
}

// DecodeStatusList parses EncodeStatusList output strictly.
func DecodeStatusList(b []byte) ([]Status, error) {
	if len(b) < 4 {
		return nil, fmt.Errorf("status list: short payload")
	}

	n := int(binary.BigEndian.Uint32(b))
	if n > MaxBatchKeys {
		return nil, fmt.Errorf("status list: count %d over cap", n)
	}
	if len(b) != 4+n {
		return nil, fmt.Errorf("status list: %d bytes for count %d", len(b), n)
	}

	statuses := make([]Status, n)
	for i, sb := range b[4:] {
		statuses[i] = Status(sb)
	}
	return statuses, nil
}

// EncodeScanRequest serializes an OpScan request value:
// [u32BE prefixLen][prefix][u32BE limit]. The scan cursor travels in
// the request Key field (empty starts at the first matching key).
func EncodeScanRequest(prefix []byte, limit uint32) []byte {
	out := appendU32Bytes(nil, prefix)
	return binary.BigEndian.AppendUint32(out, limit)
}

// DecodeScanRequest parses EncodeScanRequest output strictly.
func DecodeScanRequest(b []byte) (prefix []byte, limit uint32, err error) {
	r := byteReader{b: b}
	p, ok := r.bytes()
	if !ok || len(r.b) != 4 {
		return nil, 0, fmt.Errorf("scan request: malformed payload")
	}
	return append([]byte(nil), p...), binary.BigEndian.Uint32(r.b), nil
}

// EncodeScanResponse serializes an OpScan response value:
// [u32BE cursorLen][cursor][u32BE count] then repeated
// [u32BE len][key]. An empty cursor marks exhaustion.
func EncodeScanResponse(cursor []byte, keys [][]byte) []byte {
	out := appendU32Bytes(nil, cursor)
	out = binary.BigEndian.AppendUint32(out, uint32(len(keys)))
	for _, k := range keys {
		out = appendU32Bytes(out, k)
	}
	return out
}

// DecodeScanResponse parses EncodeScanResponse output strictly.
func DecodeScanResponse(b []byte) (cursor []byte, keys [][]byte, err error) {
	r := byteReader{b: b}
	c, ok := r.bytes()
	if !ok || len(r.b) < 4 {
		return nil, nil, fmt.Errorf("scan response: malformed cursor")
	}

	cursor = append([]byte(nil), c...)
	n := int(binary.BigEndian.Uint32(r.b))
	r.b = r.b[4:]
	if n > MaxBatchKeys {
		return nil, nil, fmt.Errorf("scan response: count %d over cap", n)
	}
	for range n {
		k, ok := r.bytes()
		if !ok {
			return nil, nil, fmt.Errorf("scan response: truncated key")
		}
		keys = append(keys, append([]byte(nil), k...))
	}
	if len(r.b) != 0 {
		return nil, nil, fmt.Errorf("scan response: trailing bytes")
	}
	return cursor, keys, nil
}
