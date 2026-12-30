package tcp

import (
	"bufio"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"strings"
	"time"

	"github.com/kraytos17/cinder/internal/auth"
	"github.com/kraytos17/cinder/internal/log"
	"github.com/kraytos17/cinder/internal/metrics"
	"github.com/kraytos17/cinder/internal/net/protocol"
)

func (s *Server) Dispatch(req protocol.Request) protocol.Response {
	return s.dispatch(req, nil)
}

// DispatchWithAuth routes like Dispatch but enforces the given credential
// instead of an absent one. The gRPC gateway authenticates the bearer
// itself (mapping failures to UNAUTHENTICATED), then forwards the decoded
// token so server-side policy — auth, ownership, replication fan-out,
// quorum — applies to gateway calls exactly as it does to TCP clients.
// Without this, any server-side client secret would deny every gateway
// call that routes through Dispatch.
func (s *Server) DispatchWithAuth(req protocol.Request, token []byte) protocol.Response {
	return s.dispatch(req, token)
}

// opcodeClass categorizes requests so authentication and ownership routing
// can depend on whether traffic is client, replication, or admin traffic.
type opcodeClass int

const (
	classClient opcodeClass = iota
	classReplication
	classAdmin
)

func classifyOpcode(op protocol.Opcode) opcodeClass {
	switch op {
	case protocol.OpReplicate, protocol.OpHint, protocol.OpGossip,
		protocol.OpAntiEntropyDigest, protocol.OpAntiEntropySync,
		protocol.OpCounterAntiEntropy, protocol.OpCounterMerge:
		// CounterMerge is full-state replication traffic: it requires the
		// node token and bypasses ownership redirects, so each replica can
		// accept the merge.
		return classReplication
	case protocol.OpAdminInfo, protocol.OpAdminCluster, protocol.OpAdminRing,
		protocol.OpAdminCompact, protocol.OpAdminConfigReload, protocol.OpAdminShutdown,
		protocol.OpAdminDrain:
		return classAdmin
	default:
		return classClient
	}
}

// checkAuth validates credentials according to opcode class and role.
// Internal replication requires a node token when node auth is configured.
// Data opcodes and read-only admin (info, cluster, ring) require a client
// token when client auth is configured, accepting the data or admin bearer
// (current or previous each). Mutating admin (compact, config-reload,
// shutdown, drain) requires the admin token when an admin secret is
// configured, otherwise the client token, otherwise the node token.
// During a rotation each class accepts the current or the previous secret.
// Unconfigured auth is open. Node tokens are accepted for this server or
// any alive member because a sender mints its token using its own node ID.
// Two client-class opcodes also accept a node token, because they travel
// on the inter-node pool: PING probes (from any known member, so mutual
// suspicion cannot latch) and GET_VERSIONED quorum votes (from alive or
// draining members, like replication traffic).
func (s *Server) checkAuth(op protocol.Opcode, token []byte) bool {
	s.authMu.RLock()
	shared, sharedPrev := s.sharedSecret, s.sharedSecretPrev
	clientSecret, clientPrev := s.clientSharedSecret, s.clientSharedSecretPrev
	adminSecret, adminPrev := s.clientAdminSecret, s.clientAdminSecretPrev
	s.authMu.RUnlock()
	if shared == "" && sharedPrev == "" && clientSecret == "" && clientPrev == "" && adminSecret == "" && adminPrev == "" {
		return true
	}

	now := s.clock.Now()
	switch classifyOpcode(op) {
	case classReplication:
		if shared == "" && sharedPrev == "" {
			return true
		}
		return len(token) == protocol.AuthTokenLen && s.verifyNodeTokenAnyOf([]string{shared, sharedPrev}, token, now)
	case classAdmin:
		if isMutatingAdmin(op) {
			if adminSecret != "" || adminPrev != "" {
				return auth.VerifyClientToken(adminSecret, token) || auth.VerifyClientToken(adminPrev, token)
			}
			if clientSecret != "" || clientPrev != "" {
				return auth.VerifyClientToken(clientSecret, token) || auth.VerifyClientToken(clientPrev, token)
			}
			if shared != "" || sharedPrev != "" {
				return len(token) == protocol.AuthTokenLen && s.verifyNodeTokenAnyOf([]string{shared, sharedPrev}, token, now)
			}
			return true
		}
		if clientSecret != "" || clientPrev != "" || adminSecret != "" || adminPrev != "" {
			return auth.VerifyClientToken(clientSecret, token) || auth.VerifyClientToken(clientPrev, token) ||
				auth.VerifyClientToken(adminSecret, token) || auth.VerifyClientToken(adminPrev, token)
		}
		if shared != "" || sharedPrev != "" {
			return len(token) == protocol.AuthTokenLen && s.verifyNodeTokenAnyOf([]string{shared, sharedPrev}, token, now)
		}
		return true
	default: // classClient
		if clientSecret != "" || clientPrev != "" || adminSecret != "" || adminPrev != "" {
			if auth.VerifyClientToken(clientSecret, token) || auth.VerifyClientToken(clientPrev, token) ||
				auth.VerifyClientToken(adminSecret, token) || auth.VerifyClientToken(adminPrev, token) {
				return true
			}
			if (shared != "" || sharedPrev != "") && len(token) == protocol.AuthTokenLen {
				secrets := []string{shared, sharedPrev}
				switch op {
				case protocol.OpPing, protocol.OpHello:
					return s.verifyNodeTokenAnyMember(secrets, token, now)
				case protocol.OpGetVersioned:
					return s.verifyNodeTokenAnyOf(secrets, token, now)
				default:
					// Every other client opcode stays bearer-only.
				}
			}
			return false
		}
		return true
	}
}

// isMutatingAdmin reports whether op changes server state. Read-only admin
// (info, cluster, ring) stays data-readable so monitoring keeps working on
// a data credential; the mutating set requires the admin role.
func isMutatingAdmin(op protocol.Opcode) bool {
	switch op {
	case protocol.OpAdminCompact, protocol.OpAdminConfigReload,
		protocol.OpAdminShutdown, protocol.OpAdminDrain:
		return true
	default:
		return false
	}
}

// verifyNodeTokenAnyOf accepts a token minted under any of the given
// secrets (current or previous during a rotation), skipping empties, when
// minted by this server or by an alive or draining member.
func (s *Server) verifyNodeTokenAnyOf(secrets []string, token []byte, now time.Time) bool {
	return s.verifyNodeToken(secrets, token, now, false)
}

// verifyNodeTokenAnyMember is verifyNodeTokenAnyOf without the liveness
// filter: any known member may authenticate. Probes use it so a peer this
// node has marked suspect or dead can still answer and recover.
func (s *Server) verifyNodeTokenAnyMember(secrets []string, token []byte, now time.Time) bool {
	return s.verifyNodeToken(secrets, token, now, true)
}

func (s *Server) verifyNodeToken(secrets []string, token []byte, now time.Time, anyMember bool) bool {
	for _, shared := range secrets {
		if shared == "" {
			continue
		}
		if auth.VerifyNodeToken(shared, s.nodeID, token, now) {
			return true
		}
	}

	s.ringMu.RLock()
	table := s.table
	s.ringMu.RUnlock()
	if table == nil {
		return false
	}
	match := func(id string) bool {
		for _, shared := range secrets {
			if shared == "" {
				continue
			}
			if auth.VerifyNodeToken(shared, id, token, now) {
				return true
			}
		}
		return false
	}
	if anyMember {
		return table.MatchMemberID(s.nodeID, match)
	}
	return table.MatchAliveID(s.nodeID, match)
}

func (s *Server) DeleteNoRedirect(key string) protocol.Response {
	if m, rf, mode := s.replication(); m != nil && rf > 1 {
		return writeResult(m.Delete(key, s.replicaNodes(key), mode, 0, 0))
	}
	if err := s.store.RemoveVersioned(key, s.store.MintVersion(), 0); err != nil {
		return protocol.Response{Status: statusOf(err)}
	}
	return protocol.Response{Status: protocol.StatusOK}
}

// ownerOf resolves the ring owner, or self when standalone.
func (s *Server) ownerOf(key string) string {
	s.ringMu.RLock()
	defer s.ringMu.RUnlock()
	if s.ring == nil {
		return s.nodeID
	}
	if owner := s.ring.GetNode(key); owner != "" {
		return owner
	}
	return s.nodeID
}

// redirectTo builds a "moved to" response value and appends @host:port
// when membership has a reachable address for the owner.
func (s *Server) redirectTo(owner string) string {
	var value strings.Builder
	value.Grow(len("moved to ") + len(owner))
	value.WriteString("moved to ")
	value.WriteString(owner)
	s.ringMu.RLock()
	table := s.table
	s.ringMu.RUnlock()
	if table != nil {
		if info, ok := table.Get(owner); ok && info.Host != "" && info.Port != 0 {
			// JoinHostPort brackets v6 literals; the client parses both
			// bare and bracketed forms.
			value.WriteString("@")
			value.WriteString(net.JoinHostPort(info.Host, info.Port.String()))
		}
	}
	return value.String()
}

func (s *Server) notReady(owner string) protocol.Response {
	s.met.Redirects.Add(1)
	return protocol.Response{Status: protocol.StatusNotReady, HasValue: true, Value: []byte(s.redirectTo(owner))}
}

// mintTrace preserves supplied trace IDs and fills missing IDs from a
// unique pair allocated with one atomic increment.
func (s *Server) mintTrace(traceID, spanID uint64) (uint64, uint64) {
	if traceID == 0 || spanID == 0 {
		base := s.trace.Add(2) - 1
		if base == 0 {
			base = s.trace.Add(2) - 1
		}
		if traceID == 0 {
			traceID = base
		}
		if spanID == 0 {
			spanID = base + 1
		}
	}
	return traceID, spanID
}

func (s *Server) handle(c net.Conn) {
	defer s.done(c)
	// One buffered reader per connection: the old code did two syscalls
	// per frame (header, then payload) via io.ReadFull on the raw socket.
	// Small frames now usually complete without a second read syscall;
	// wire behavior is unchanged (same bytes, same limits, same closes).
	// Default 4 KiB buffer: it batches the header plus small payloads
	// without pinning 1 MiB per connection (the cap allows 10k conns).
	br := bufio.NewReader(c)
	// Fixed-size header on the stack: no per-request alloc.
	var header [protocol.FrameHeaderSize]byte
	// Reused payload staging. Decoders copy every variable-length field
	// out, so no decoded value aliases this buffer and reuse is safe.
	// Oversized slabs are dropped rather than pinned per connection.
	var payloadBuf []byte
	// Reused encode buffer, same retention argument as payloadBuf above.
	var encodeBuf []byte
	for {
		// Read-idle budget only: a slow sender that never completes a
		// frame trips this. Writes get their own shorter budget below.
		if err := c.SetReadDeadline(time.Now().Add(idleTimeout)); err != nil {
			return
		}
		if _, err := io.ReadFull(br, header[:]); err != nil {
			return
		}
		if header[0] != protocol.Magic || header[1] != protocol.Version {
			return // bad protocol header: close the connection
		}

		payloadLen := binary.BigEndian.Uint32(header[3:7])
		if payloadLen > protocol.MaxPayloadSize {
			return // beyond the protocol ceiling: close silently
		}
		if payloadLen > s.maxFrameBytes {
			// Over the configured frame limit: answer InvalidArgument
			// by header (payload unread) and close deliberately.
			if out, err := protocol.EncodeResponse(protocol.Response{Status: protocol.StatusInvalidArgument}); err == nil {
				_ = c.SetWriteDeadline(time.Now().Add(s.currentWriteTimeout()))
				_ = writeAll(c, out)
			}
			return
		}
		if cap(payloadBuf) > maxReusePayload {
			payloadBuf = nil
		}

		payload := payloadBuf
		if uint64(cap(payload)) < uint64(payloadLen) {
			payload = make([]byte, payloadLen)
			if payloadLen <= maxReusePayload {
				payloadBuf = payload
			}
		} else {
			payload = payload[:payloadLen]
		}

		if _, err := io.ReadFull(br, payload); err != nil {
			return
		}

		// A fully-received frame counts as in-flight until its response
		// is on the wire, so graceful shutdown waits for real work but
		// never for idle connections blocked in the read above. A false
		// return keeps the loop (and the connection) alive; true
		// terminates it, preserving the pre-closure control flow where
		// every inner return exited handle.
		terminate := func() bool {
			s.active.Add(1)
			defer s.active.Add(-1)

			dec, err := protocol.DecodeRequest(header[:], payload)
			var res protocol.Response
			if err != nil {
				// Decode failures answer InvalidArgument without trace echo.
				s.met.DecodeFailures.Add(1)
				if e := s.log().Debug(); e != nil {
					e.Int("bytes", protocol.FrameHeaderSize+len(payload)).Msg("decode failure")
				}
				res = protocol.Response{Status: protocol.StatusInvalidArgument}
			} else {
				dec.Req.AuthenticatedNode = s.authenticatedNode(dec.AuthToken, dec.Req.Opcode)
				dec.Req.TraceID, dec.Req.SpanID = s.mintTrace(dec.Req.TraceID, dec.Req.SpanID)
				res = s.dispatch(dec.Req, dec.AuthToken)
				if dec.Req.Opcode == protocol.OpSet && res.Status == protocol.StatusInternalError {
					s.log().Error().Str("key", string(dec.Req.Key)).Msg("write may be in memory but persistence failed")
				}

				res.TraceID = dec.Req.TraceID
				res.SpanID = dec.Req.SpanID
			}

			out, err := protocol.EncodeResponseInto(res, encodeBuf)
			if err != nil {
				s.met.WriteFailures.Add(1)
				return true
			}
			if cap(out) > maxReusePayload {
				encodeBuf = nil
			} else {
				encodeBuf = out[:0]
			}

			if err := c.SetWriteDeadline(time.Now().Add(s.currentWriteTimeout())); err != nil {
				s.met.WriteFailures.Add(1)
				return true
			}
			if err := writeAll(c, out); err != nil {
				// A write deadline means the peer stopped reading: count a
				// slow-consumer drop, not a generic write failure. Other
				// write errors (resets, closed sockets) stay failures.
				if ne, ok := errors.AsType[net.Error](err); ok && ne.Timeout() {
					s.met.SlowConsumerDrops.Add(1)
					if e := s.log().Debug(); e != nil {
						e.Int("bytes", len(out)).Msg("slow consumer dropped")
					}
					return true
				}

				s.met.WriteFailures.Add(1)
				return true
			}
			if dec.Req.Opcode == protocol.OpAdminShutdown {
				// Shut down only after the OK is on the wire: ShutdownContext
				// closes this connection, so firing it from dispatch raced
				// the response and surfaced as EOF.
				// (Decode failures can never match: opcode zero is invalid.)
				go s.Shutdown()
			}
			return false
		}()
		if terminate {
			return
		}
	}
}

func (s *Server) authenticatedNode(token []byte, opcode protocol.Opcode) string {
	if classifyOpcode(opcode) != classReplication {
		return ""
	}

	s.authMu.RLock()
	secret := s.sharedSecret
	s.authMu.RUnlock()
	if secret == "" || len(token) != protocol.AuthTokenLen {
		return ""
	}

	now := s.clock.Now()
	if auth.VerifyNodeToken(secret, s.nodeID, token, now) {
		return s.nodeID
	}

	s.ringMu.RLock()
	table := s.table
	s.ringMu.RUnlock()
	if table == nil {
		return ""
	}

	var sender string
	table.MatchAliveID(s.nodeID, func(id string) bool {
		if auth.VerifyNodeToken(secret, id, token, now) {
			sender = id
			return true
		}
		return false
	})
	return sender
}

func writeAll(c net.Conn, b []byte) error {
	for len(b) > 0 {
		n, err := c.Write(b)
		if err != nil {
			return err
		}
		b = b[n:]
	}
	return nil
}

// dispatch routes one decoded request: auth gate first, then ownership,
// replication, admin by opcode. Every decoded request bumps its opcode
// counter and latency once per decoded request, including requests denied
// by the authentication gate.
func (s *Server) dispatch(req protocol.Request, authToken []byte) protocol.Response {
	start := s.clock.Now()
	// Request-scoped logger: the wire IDs ride every line, and fan-out
	// forwards the IDs, so replica-side lines correlate by trace_id.
	if e := s.log().Debug(); e != nil {
		log.Fields(e, req.TraceID, req.SpanID).
			Str("opcode", metrics.OpName(req.Opcode)).
			Str("key", string(req.Key)).
			Msg("request")
	}

	res := s.dispatchInner(req, authToken)
	s.met.Record(req.Opcode, uint64(s.clock.Now().Sub(start).Nanoseconds()))
	return res
}

func (s *Server) dispatchInner(req protocol.Request, authToken []byte) protocol.Response {
	if !s.checkAuth(req.Opcode, authToken) {
		// Denials carry no value (so a Get cannot surface data) and retain
		// trace IDs for correlation.
		// Warn, opcode only: keys are user data, debug-only. Sampled: the
		// first and every 64th denial warn, the rest debug identically, so
		// a burst cannot spam the log while one line always shows up.
		n := s.deniedLog.Add(1)
		if e := s.log().Warn(); e != nil && n%64 == 1 {
			log.Fields(e, req.TraceID, req.SpanID).
				Str("opcode", metrics.OpName(req.Opcode)).
				Msg("permission denied")
		} else if e := s.log().Debug(); e != nil {
			log.Fields(e, req.TraceID, req.SpanID).
				Str("opcode", metrics.OpName(req.Opcode)).
				Msg("permission denied")
		}
		if classifyOpcode(req.Opcode) == classReplication {
			s.met.AuthFailNode.Add(1)
		} else {
			s.met.AuthFailClient.Add(1)
		}
		return protocol.Response{Status: protocol.StatusPermissionDenied}
	}
	if s.maxKeyBytes > 0 && uint32(len(req.Key)) > s.maxKeyBytes {
		return protocol.Response{Status: protocol.StatusInvalidArgument}
	}
	if s.maxValueBytes > 0 && uint32(len(req.Value)) > s.maxValueBytes {
		switch req.Opcode {
		case protocol.OpSet, protocol.OpReplicate, protocol.OpHint, protocol.OpSetIfVersion:
			return protocol.Response{Status: protocol.StatusInvalidArgument}
		default:
			// Remaining opcodes carry no user value to cap here;
			// MultiSet entries are checked per-key in its handler.
		}
	}
	// Tombstone-resurrection fence: a member that revived after an
	// absence longer than this node's tombstone grace may carry
	// pre-delete values whose tombstones have been collected here.
	// Its pushes and read votes are refused (NotReady) until it
	// rejoins after a restart; digest requests still pass, so it can
	// pull a resync instead of pushing stale state.
	switch req.Opcode {
	case protocol.OpReplicate, protocol.OpHint, protocol.OpAntiEntropySync,
		protocol.OpCounterMerge, protocol.OpCounterAntiEntropy, protocol.OpGetVersioned:
		peer := req.AuthenticatedNode
		if peer == "" {
			// GET_VERSIONED travels as a client opcode, so the loop
			// never attributed its sender; resolve node-token
			// senders here (fenced opcodes only, off the hot path).
			peer = s.resolveNodeTokenID(authToken)
		}
		if s.peerRequiresBootstrap(peer) {
			s.met.TombstoneResurrectionBlocked.Add(1)
			return protocol.Response{Status: protocol.StatusNotReady}
		}
	default:
		// All other opcodes are assists or reads the flagged member
		// may still perform (digest pull, gossip, probes).
	}
	switch req.Opcode {
	case protocol.OpHello:
		return s.handleHello(req)
	case protocol.OpMultiGet:
		return s.handleMultiGet(req)
	case protocol.OpMultiSet:
		return s.handleMultiSet(req)
	case protocol.OpMultiDel:
		return s.handleMultiDel(req)
	case protocol.OpSetIfVersion:
		return s.handleSetIfVersion(req)
	case protocol.OpExpire:
		return s.handleExpire(req)
	case protocol.OpTTL:
		return s.handleTTL(req)
	case protocol.OpPersist:
		return s.handlePersist(req)
	case protocol.OpScan:
		return s.handleScan(req)
	case protocol.OpPing:
		// The reply value carries this node's cluster config
		// fingerprint so failure detectors can refuse mismatched
		// members. Pre-fingerprint peers answer with no value and
		// are accepted as before.
		if fp, ok := s.clusterFP.Load().(string); ok && fp != "" {
			return protocol.Response{Status: protocol.StatusOK, Value: []byte(fp), HasValue: true}
		}
		return protocol.Response{Status: protocol.StatusOK}
	case protocol.OpGet:
		return s.handleGet(req)
	case protocol.OpGetVersioned:
		return s.handleGetVersioned(req)
	case protocol.OpSet:
		return s.handleSet(req)
	case protocol.OpDel:
		return s.handleDelete(req)
	case protocol.OpReplicate, protocol.OpHint:
		return s.applyReplicated(req)
	case protocol.OpGossip:
		return s.handleGossip(req)
	case protocol.OpAntiEntropyDigest, protocol.OpAntiEntropySync:
		return s.handleAntiEntropy(req)
	case protocol.OpCounterAdjust, protocol.OpCounterAdjustResult:
		return s.handleCounterAdjust(req)
	case protocol.OpCounterMerge:
		return s.handleCounterMerge(req)
	case protocol.OpCounterGet:
		return s.handleCounterGet(req)
	case protocol.OpCounterAntiEntropy:
		return s.handleCounterAntiEntropy(req)
	default:
		return s.admin(req)
	}
}
