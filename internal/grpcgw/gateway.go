// Package grpcgw exposes cache operations through the generated gRPC
// service. Cache and counter operations use the TCP server's dispatch path
// where applicable; admin RPCs return the JSON documents produced by the
// admin protocol operations. Operation outcomes are carried in response
// status fields. Client bearer authentication is optional; configuring a
// client secret requires TLS.
package grpcgw

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"

	"github.com/kraytos17/cinder/internal/counter"
	gen "github.com/kraytos17/cinder/internal/grpcgw/gen"
	"github.com/kraytos17/cinder/internal/net/protocol"
	"github.com/kraytos17/cinder/internal/net/tcp"
)

// toProtoStatus maps an internal protocol status to its public protobuf
// status code. Success maps to the proto's UNSPECIFIED zero value.
func toProtoStatus(s protocol.Status) gen.StatusCode {
	switch s {
	case protocol.StatusOK:
		return gen.StatusCode_STATUS_CODE_UNSPECIFIED
	case protocol.StatusNotFound:
		return gen.StatusCode_STATUS_CODE_NOT_FOUND
	case protocol.StatusCapacityExceeded:
		return gen.StatusCode_STATUS_CODE_CAPACITY_EXCEEDED
	case protocol.StatusInvalidArgument:
		return gen.StatusCode_STATUS_CODE_INVALID_ARGUMENT
	case protocol.StatusTTLExpired:
		return gen.StatusCode_STATUS_CODE_TTL_EXPIRED
	case protocol.StatusNotSupported:
		return gen.StatusCode_STATUS_CODE_NOT_SUPPORTED
	case protocol.StatusInternalError:
		return gen.StatusCode_STATUS_CODE_INTERNAL_ERROR
	case protocol.StatusTimeout:
		return gen.StatusCode_STATUS_CODE_TIMEOUT
	case protocol.StatusNotReady:
		return gen.StatusCode_STATUS_CODE_NOT_READY
	case protocol.StatusPermissionDenied:
		return gen.StatusCode_STATUS_CODE_PERMISSION_DENIED
	case protocol.StatusCorruptData:
		return gen.StatusCode_STATUS_CODE_CORRUPT_DATA
	default:
		return gen.StatusCode_STATUS_CODE_INTERNAL_ERROR
	}
}

// service implements CinderCacheService over one TCP server node.
type service struct {
	gen.UnimplementedCinderCacheServiceServer

	node         *tcp.Server
	clientSecret atomic.Value // string; set via SetClientSecret before Serve
	adminSecret  atomic.Value // string; set via SetAdminSecret before Serve
	// Previous-rotation secrets and their precomputed bearers.
	clientSecretPrev atomic.Value // string
	adminSecretPrev  atomic.Value // string
	// bearer is the precomputed bearer credential, refreshed with the
	// secret. The header comparison and the raw token forwarded to
	// DispatchWithAuth both come from here, so the per-RPC HMAC + hex
	// encoding happens once per secret, not once per request.
	bearer atomic.Pointer[bearerAuth]
	// adminBearer is the precomputed admin-role bearer. Data RPCs accept
	// either bearer; mutating admin is enforced by the TCP layer.
	adminBearer      atomic.Pointer[bearerAuth]
	clientPrevBearer atomic.Pointer[bearerAuth]
	adminPrevBearer  atomic.Pointer[bearerAuth]
}

func (s *service) Get(ctx context.Context, req *gen.GetRequest) (*gen.GetResponse, error) {
	tok, err := s.checkAuth(ctx)
	if err != nil {
		return &gen.GetResponse{}, err
	}

	res := s.node.DispatchWithAuth(protocol.Request{Opcode: protocol.OpGet, Key: []byte(req.GetKey())}, tok)
	out := &gen.GetResponse{Status: toProtoStatus(res.Status)}
	if res.HasValue {
		out.Value = new(string(res.Value))
	}
	return out, nil
}

func (s *service) Set(ctx context.Context, req *gen.SetRequest) (*gen.SetResponse, error) {
	tok, err := s.checkAuth(ctx)
	if err != nil {
		return &gen.SetResponse{}, err
	}

	r := protocol.Request{Opcode: protocol.OpSet, Key: []byte(req.GetKey()), Value: []byte(req.GetValue())}
	if req.GetTtlMs() > 0 {
		r.TTL = time.Duration(req.GetTtlMs()) * time.Millisecond
	}

	res := s.node.DispatchWithAuth(r, tok)
	return &gen.SetResponse{Status: toProtoStatus(res.Status)}, nil
}

func (s *service) Delete(ctx context.Context, req *gen.DeleteRequest) (*gen.DeleteResponse, error) {
	if _, err := s.checkAuth(ctx); err != nil {
		return &gen.DeleteResponse{}, err
	}

	res := s.node.DeleteNoRedirect(req.GetKey())
	return &gen.DeleteResponse{Status: toProtoStatus(res.Status)}, nil
}

func (s *service) GetVersioned(ctx context.Context, req *gen.GetVersionedRequest) (*gen.GetVersionedResponse, error) {
	if _, err := s.checkAuth(ctx); err != nil {
		return &gen.GetVersionedResponse{}, err
	}

	out := &gen.GetVersionedResponse{}
	e, ok := s.node.Store().GetVersioned(req.GetKey())
	if !ok || e.Tombstone {
		// Absent or deleted: same client-visible NOT_FOUND. The tombstone
		// marker stays an internal concern, never exposed here.
		out.Status = gen.StatusCode_STATUS_CODE_NOT_FOUND
		return out, nil
	}

	out.Status = gen.StatusCode_STATUS_CODE_UNSPECIFIED
	out.Value = new(string(e.Value))
	out.Version = e.Version
	out.WriterNodeHash = e.WriterNodeHash
	// The protobuf response has no expiry field, so this RPC returns only
	// the value and LWW version metadata.
	return out, nil
}

func (s *service) Ping(ctx context.Context, _ *gen.PingRequest) (*gen.PingResponse, error) {
	tok, err := s.checkAuth(ctx)
	if err != nil {
		return &gen.PingResponse{}, err
	}

	res := s.node.DispatchWithAuth(protocol.Request{Opcode: protocol.OpPing}, tok)
	return &gen.PingResponse{Status: toProtoStatus(res.Status)}, nil
}

func (s *service) CounterAdjust(ctx context.Context, req *gen.CounterAdjustRequest) (*gen.CounterAdjustResponse, error) {
	tok, err := s.checkAuth(ctx)
	if err != nil {
		return &gen.CounterAdjustResponse{}, err
	}

	res := s.node.DispatchWithAuth(protocol.Request{
		Opcode: protocol.OpCounterAdjust, Key: []byte(req.GetKey()),
		CounterDelta: req.GetDelta(), CounterDecrement: req.GetDecrement(),
	}, tok)
	return &gen.CounterAdjustResponse{Status: toProtoStatus(res.Status)}, nil
}

func (s *service) CounterGet(ctx context.Context, req *gen.CounterGetRequest) (*gen.CounterGetResponse, error) {
	tok, err := s.checkAuth(ctx)
	if err != nil {
		return &gen.CounterGetResponse{}, err
	}

	res := s.node.DispatchWithAuth(protocol.Request{Opcode: protocol.OpCounterGet, Key: []byte(req.GetKey())}, tok)
	out := &gen.CounterGetResponse{Status: toProtoStatus(res.Status)}
	if res.Status == protocol.StatusOK && res.HasValue {
		if c, err := counter.DecodePNCounter(res.Value); err == nil {
			out.Value = new(c.Value())
		} else {
			// Unreachable in practice: the store only holds states this
			// codec produced. Reported, not hidden, via CORRUPT_DATA.
			out.Status = gen.StatusCode_STATUS_CODE_CORRUPT_DATA
		}
	}
	return out, nil
}

func (s *service) MultiGet(ctx context.Context, req *gen.MultiGetRequest) (*gen.MultiGetResponse, error) {
	if _, err := s.checkAuth(ctx); err != nil {
		return &gen.MultiGetResponse{}, err
	}

	out := &gen.MultiGetResponse{}
	for _, key := range req.GetKeys() {
		r := &gen.GetResponse{}
		if val, ok := s.node.Store().Get(key); ok {
			r.Status = gen.StatusCode_STATUS_CODE_UNSPECIFIED
			r.Value = new(string(val))
		} else {
			r.Status = gen.StatusCode_STATUS_CODE_NOT_FOUND
		}
		out.Responses = append(out.Responses, r)
	}
	return out, nil
}

func (s *service) MultiSet(ctx context.Context, req *gen.MultiSetRequest) (*gen.MultiSetResponse, error) {
	tok, err := s.checkAuth(ctx)
	if err != nil {
		return &gen.MultiSetResponse{}, err
	}

	out := &gen.MultiSetResponse{}
	self := s.node.ID()
	// Route through the TCP dispatch path so replication, size
	// limits, and the bootstrap fence apply exactly as for OpSet.
	// OpMultiSet carries one TTL for the batch; mixed per-entry TTLs
	// fall back to per-entry OpSet dispatches.
	sameTTL := true

	var batchTTL time.Duration
	for i, setReq := range req.GetRequests() {
		ttl := time.Duration(setReq.GetTtlMs()) * time.Millisecond
		if i == 0 {
			batchTTL = ttl
		} else if ttl != batchTTL {
			sameTTL = false
		}
	}
	if sameTTL && len(req.GetRequests()) > 0 {
		kvs := make([]protocol.KeyValue, len(req.GetRequests()))
		for i, setReq := range req.GetRequests() {
			kvs[i] = protocol.KeyValue{Key: []byte(setReq.GetKey()), Value: []byte(setReq.GetValue())}
		}
		res := s.node.DispatchWithAuth(protocol.Request{
			Opcode: protocol.OpMultiSet, Value: protocol.EncodeKVList(kvs), TTL: batchTTL,
		}, tok)

		statuses, derr := protocol.DecodeStatusList(res.Value)
		if res.Status != protocol.StatusOK || derr != nil || len(statuses) != len(kvs) {
			for range kvs {
				out.Responses = append(out.Responses, &gen.SetResponse{Status: toProtoStatus(res.Status)})
			}
			return out, nil
		}
		for _, st := range statuses {
			out.Responses = append(out.Responses, &gen.SetResponse{Status: toProtoStatus(st)})
		}
		return out, nil
	}
	for _, setReq := range req.GetRequests() {
		r := &gen.SetResponse{}
		if s.node.OwnerOf(setReq.GetKey()) != self {
			r.Status = gen.StatusCode_STATUS_CODE_NOT_READY
		} else {
			res := s.node.DispatchWithAuth(protocol.Request{
				Opcode: protocol.OpSet, Key: []byte(setReq.GetKey()), Value: []byte(setReq.GetValue()),
				TTL: time.Duration(setReq.GetTtlMs()) * time.Millisecond,
			}, tok)
			r.Status = toProtoStatus(res.Status)
		}
		out.Responses = append(out.Responses, r)
	}
	return out, nil
}

func (s *service) Info(ctx context.Context, _ *gen.InfoRequest) (*gen.InfoResponse, error) {
	tok, err := s.checkAuth(ctx)
	if err != nil {
		return &gen.InfoResponse{}, err
	}

	res := s.node.DispatchWithAuth(protocol.Request{Opcode: protocol.OpAdminInfo}, tok)
	return &gen.InfoResponse{Json: string(res.Value)}, nil
}

func (s *service) ClusterInfo(ctx context.Context, _ *gen.ClusterInfoRequest) (*gen.ClusterInfoResponse, error) {
	tok, err := s.checkAuth(ctx)
	if err != nil {
		return &gen.ClusterInfoResponse{}, err
	}

	res := s.node.DispatchWithAuth(protocol.Request{Opcode: protocol.OpAdminCluster}, tok)
	return &gen.ClusterInfoResponse{Json: string(res.Value)}, nil
}

func (s *service) RingInfo(ctx context.Context, _ *gen.RingInfoRequest) (*gen.RingInfoResponse, error) {
	tok, err := s.checkAuth(ctx)
	if err != nil {
		return &gen.RingInfoResponse{}, err
	}

	res := s.node.DispatchWithAuth(protocol.Request{Opcode: protocol.OpAdminRing}, tok)
	return &gen.RingInfoResponse{Json: string(res.Value)}, nil
}

// Gateway is a gRPC front for one cache node. Create it after the TCP
// server is configured and Serve it on its own listener; Stop halts it
// (cinderd calls both around the TCP server lifecycle).
type Gateway struct {
	mu        sync.Mutex
	srv       *grpc.Server
	svc       *service
	tlsConfig *tls.Config
	serving   bool
}

// New registers the cache service over node. The grpc.Server is built
// lazily in Serve so SetTLS/SetClientSecret can configure it first.
func New(node *tcp.Server) *Gateway {
	return &Gateway{svc: &service{node: node}}
}

// SetClientSecret enables bearer auth on every RPC (see checkAuth).
// Call before Serve.
func (g *Gateway) SetClientSecret(secret string) {
	g.svc.setClientSecret(secret)
}

// SetAdminSecret enables the admin-role bearer: data and read-only admin
// RPCs accept either bearer. Call before Serve.
func (g *Gateway) SetAdminSecret(secret string) {
	g.svc.setAdminSecret(secret)
}

// SetPreviousSecrets enables the previous-rotation bearers: data RPCs
// accept any configured bearer. Call before Serve.
func (g *Gateway) SetPreviousSecrets(clientPrev, adminPrev string) {
	g.svc.setPreviousSecrets(clientPrev, adminPrev)
}

// SetTLS serves gRPC over TLS using the given certificate chain and key.
// A configured client secret requires TLS because the bearer token is
// reusable. Call before Serve.
func (g *Gateway) SetTLS(certFile, keyFile string) error {
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return err
	}

	g.mu.Lock()
	defer g.mu.Unlock()
	if g.serving {
		return errors.New("grpcgw: SetTLS after Serve has no effect")
	}

	g.tlsConfig = &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
	return nil
}

// Serve blocks while serving the gateway. It refuses to serve over
// plaintext when client authentication is configured.
func (g *Gateway) Serve(lis net.Listener) error {
	g.mu.Lock()
	if g.serving {
		g.mu.Unlock()
		return errors.New("grpcgw: already serving")
	}

	g.serving = true
	tlsCfg := g.tlsConfig
	g.mu.Unlock()
	secret, _ := g.svc.clientSecret.Load().(string)
	adminSecret, _ := g.svc.adminSecret.Load().(string)
	clientPrev, _ := g.svc.clientSecretPrev.Load().(string)
	adminPrev, _ := g.svc.adminSecretPrev.Load().(string)

	var srv *grpc.Server
	if tlsCfg != nil {
		srv = grpc.NewServer(grpc.Creds(credentials.NewTLS(tlsCfg)))
	} else {
		if secret != "" || adminSecret != "" || clientPrev != "" || adminPrev != "" {
			g.mu.Lock()
			g.serving = false
			g.mu.Unlock()
			return errors.New("grpcgw: client auth requires TLS certificate and key")
		}
		srv = grpc.NewServer()
	}

	gen.RegisterCinderCacheServiceServer(srv, g.svc)
	g.mu.Lock()
	g.srv = srv
	g.mu.Unlock()
	return srv.Serve(lis)
}

// Stop halts the gateway immediately (in-flight RPCs are canceled).
// No-op before Serve.
func (g *Gateway) Stop() {
	g.mu.Lock()
	srv := g.srv
	g.mu.Unlock()
	if srv != nil {
		srv.Stop()
	}
}

// Shutdown gracefully stops accepting RPCs and waits for in-flight handlers.
// When ctx expires, Stop force-cancels remaining calls and the method returns
// the context error. No-op before Serve.
func (g *Gateway) Shutdown(ctx context.Context) error {
	g.mu.Lock()
	srv := g.srv
	g.mu.Unlock()
	if srv == nil {
		return nil
	}

	done := make(chan struct{})
	go func() {
		srv.GracefulStop()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		srv.Stop()
		<-done
		return ctx.Err()
	}
}
