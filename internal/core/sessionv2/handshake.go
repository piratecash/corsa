package sessionv2

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"

	"github.com/piratecash/corsa/internal/core/config"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/protocol"
)

// handshake.go establishes a v2 session (docs/protocol/session_v2.md,
// "Handshake"):
//
//	D → L  ClientHello (ALPN selects the proof domain) … TLS 1.3 …
//	L → D  welcome v2, session_proof (role listener, over E)
//	D → L  hello v2,   session_proof (role dialer,   over E)
//
// Nothing about the peer is applied anywhere before its proof verifies: the
// intro frame is parsed into a local value and handed out only inside a
// ProvenSession.

// Refusals. Every one of them closes the connection.
var (
	ErrNotV2           = errors.New("sessionv2: TLS 1.3 with a supported Corsa ALPN required")
	ErrIntro           = errors.New("sessionv2: malformed v2 hello/welcome")
	ErrProofInvalid    = errors.New("sessionv2: session_proof does not verify for this session")
	ErrSelfConnection  = errors.New("sessionv2: the peer is this node")
	ErrPeerMismatch    = errors.New("sessionv2: the peer proved another identity than the one dialled")
	ErrInvalidArgument = errors.New("sessionv2: invalid handshake argument")
	// ErrPeerSpeaksV1 is a dial answered the way an old node answers a
	// ClientHello: with a v1 JSON line, first byte '{'. A man in the middle
	// writes the same line, so it proves nothing: it is no reason to speak
	// v1, only no reason against a separate identity-less probe where
	// nothing requires v2. A TLS alert (0x15, ErrPeerAlerted) and a
	// handshake record that then failed (0x16, ErrPeerSpeaksTLS) are TLS
	// answers, never followed by a probe at once.
	ErrPeerSpeaksV1 = errors.New("sessionv2: the peer answered without TLS")
	// ErrRefusedByListener is a dial answered with RefusalAlert before any
	// other byte: a listener of this protocol that speaks TLS and refused the
	// connection by one of its bounds — busy, not broken. Any other alert is
	// an ordinary v2 failure.
	ErrRefusedByListener = errors.New("sessionv2: the listener refused the connection")
	// ErrPeerSpeaksTLS is a dial whose answer began with a TLS handshake
	// record (0x16) and that failed afterwards: the listener speaks TLS, so
	// the failure is a v2 failure — a bad certificate, a proof that does not
	// verify, another identity — and never a reason to try v1.
	ErrPeerSpeaksTLS = errors.New("sessionv2: the peer answered with TLS and the handshake failed")
	// ErrPeerAlerted is a dial whose answer began with a TLS alert record
	// (0x15), RefusalAlert included: a listener that speaks TLS and said no.
	ErrPeerAlerted = errors.New("sessionv2: the peer answered with a TLS alert")
)

// TLSRecordHandshake is the first byte of every TLS connection: the record
// type of the ClientHello. A listener tells v2 from v1 by it.
const TLSRecordHandshake = 0x16

// TLSRecordAlert is the record type of a TLS alert, the first byte of
// RefusalAlert. A dialler that reads it first — to a ClientHello or to a v1
// probe — has met a listener that speaks TLS.
const TLSRecordAlert = 0x15

// refusalAlertLen is the length of RefusalAlert.
const refusalAlertLen = 7

// RefusalAlert is the record a listener answers a connection it refuses
// with, whatever the connection was going to speak: a complete TLS alert
// record — type 0x15, version 0x0303, length 2, level fatal (2), description
// internal_error (80). A dialler of this build reads its first byte as a TLS
// refusal, not as an old node (ErrPeerSpeaksV1); an old v1 dialler reads
// seven bytes without a newline and then EOF, exactly what a silent close
// gives it. A fresh slice on every call: no caller can change the bytes
// another one sends.
func RefusalAlert() []byte {
	return []byte{TLSRecordAlert, 0x03, 0x03, 0x00, 0x02, 0x02, 0x50}
}

// V1FrameStart is the first byte of every v1 frame: a JSON object.
const V1FrameStart = '{'

// Timeouts bound the handshake phases after the connection is accepted or
// dialled: TLS done, then the peer's proof.
type Timeouts struct {
	TLS   time.Duration
	Proof time.Duration
}

// DefaultTimeouts are the contract's phases 2 and 3.
var DefaultTimeouts = Timeouts{TLS: 5 * time.Second, Proof: 3 * time.Second}

// maxIntroBytes bounds the hello/welcome line read before the peer is proven.
const maxIntroBytes = 64 * 1024

// maxProofBytes bounds the session_proof line: the frame is ~120 bytes.
const maxProofBytes = 256

// Local is this node's side of every handshake: the identity that proves and
// the network it proves on. The intro frame — hello when dialling, welcome
// when listening — is given per handshake, because a welcome carries the
// address this listener observed for the very peer it answers.
type Local struct {
	identity *identity.Identity
	network  domain.NetworkID
	mainnet  bool
	d4Path   string
	pubKey   string
	boxKey   string
	boxSig   string
}

// NewMainnetLocal opts the outer peer session into protocol 32. NewLocal
// stays strictly bound to its single supplied ID, even for private networks
// with the same spelling and for the nested D4 handshake.
func NewMainnetLocal(id *identity.Identity) (Local, error) {
	local, err := NewLocal(id, config.MainnetID)
	if err != nil {
		return Local{}, err
	}
	local.mainnet = true
	return local, nil
}

// NewD4Local negotiates the endpoint domain inside the TLS transcript.
// Only a proven v32 peer can use the original ALPN on an overlay path.
func NewD4Local(id *identity.Identity, ticket domain.FindNodeChallenge) (Local, error) {
	path := fmt.Sprintf("/overlay_dm_v1/%x", ticket[:])
	l, err := NewLocal(id, domain.NetworkID(domain.MainnetID+path))
	l.d4Path = path
	return l, err
}

// NewLocal binds this node's identity to its network.
func NewLocal(id *identity.Identity, network domain.NetworkID) (Local, error) {
	if id == nil || len(id.PrivateKey) != ed25519.PrivateKeySize {
		return Local{}, fmt.Errorf("%w: no identity", ErrInvalidArgument)
	}
	if _, err := domain.ParseNetworkID(network.String()); err != nil {
		return Local{}, fmt.Errorf("%w: %v", ErrInvalidArgument, err)
	}
	if len(network.String()) > 0xffff {
		return Local{}, fmt.Errorf("%w: network name too long", ErrInvalidArgument)
	}
	return Local{
		identity: id,
		network:  network,
		pubKey:   identity.PublicKeyBase64(id.PublicKey),
		boxKey:   identity.BoxPublicKeyBase64(id.BoxPublicKey),
		boxSig:   identity.SignBoxKeyBinding(id),
	}, nil
}

// stamp makes intro this node's frame for role: the type, the identity
// fields and the network come from the Local, never from the caller, so a
// caller cannot announce one identity and prove another, and the v1
// challenge fields are cleared. A RawLine is refused: it is sent verbatim
// when the frame is marshalled, past every field set here.
func (l Local) stamp(intro protocol.Frame, role Role) (protocol.Frame, error) {
	if l.identity == nil {
		return protocol.Frame{}, fmt.Errorf("%w: no identity", ErrInvalidArgument)
	}
	if intro.RawLine != "" {
		return protocol.Frame{}, fmt.Errorf("%w: an intro with a raw line", ErrInvalidArgument)
	}
	intro.Type = introType[role]
	intro.Address = l.identity.Address
	intro.PubKey = l.pubKey
	intro.BoxKey = l.boxKey
	intro.BoxSig = l.boxSig
	intro.Network = l.network.String()
	intro.Challenge = ""
	intro.Signature = ""
	return intro, nil
}

// PeerMismatchError is ErrPeerMismatch with the identity the peer proved, for
// a caller that journals the mismatch. It matches ErrPeerMismatch.
type PeerMismatchError struct {
	Proven domain.PeerIdentity
}

func (e *PeerMismatchError) Error() string {
	return ErrPeerMismatch.Error() + ": proved " + e.Proven.String()
}

func (e *PeerMismatchError) Unwrap() error { return ErrPeerMismatch }

// ExpectedPeer is whom the caller meant to reach. The expectation exists
// only when the caller names a peer (sending to X, opening contact X); an
// address dial expects nobody and accepts whoever proves itself.
type ExpectedPeer struct {
	identity domain.PeerIdentity
	named    bool
}

// AnyPeer is an address dial: no expectation.
func AnyPeer() ExpectedPeer { return ExpectedPeer{} }

// ExpectPeer is a dial "to X".
func ExpectPeer(id domain.PeerIdentity) ExpectedPeer {
	return ExpectedPeer{identity: id, named: true}
}

// handshakePhase names a point of the handshake a test can stop at.
type handshakePhase int

const (
	phaseTLSDone handshakePhase = iota + 1
	phaseProven
	phaseSettled
)

// Ordinary callers pass no handshake hooks.
type handshakeHooks struct {
	phase     func(handshakePhase)
	cancelRan func()
	timing    func(string, time.Duration, error)
}

// measure starts immediately before arming the phase deadline. A nil hook
// keeps the ordinary handshake free of additional clock reads.
func (h handshakeHooks) measure(phase string) func(error) {
	if h.timing == nil {
		return nil
	}
	start := time.Now()
	return func(err error) { h.timing(phase, time.Since(start), err) }
}

func (h handshakeHooks) at(p handshakePhase) {
	if h.phase != nil {
		h.phase(p)
	}
}

// handshakeOption is unexported on purpose: only this package's tests can
// pass one.
type handshakeOption func(*handshakeHooks)

func withHooks(hooks handshakeHooks) handshakeOption {
	return func(h *handshakeHooks) { *h = hooks }
}

func collectHooks(options []handshakeOption) handshakeHooks {
	var hooks handshakeHooks
	for _, option := range options {
		option(&hooks)
	}
	return hooks
}

// Dial runs the dialer side over raw, which the caller has connected.
func Dial(ctx context.Context, raw net.Conn, local Local, hello protocol.Frame, expect ExpectedPeer, timeouts Timeouts, options ...handshakeOption) (ProvenSession, error) {
	if expect.named && expect.identity.IsZero() {
		_ = raw.Close()
		return ProvenSession{}, fmt.Errorf("%w: an expectation without an identity", ErrInvalidArgument)
	}
	intro, err := local.stamp(hello, RoleDialer)
	if err != nil {
		_ = raw.Close()
		return ProvenSession{}, err
	}
	first := &firstByteConn{Conn: raw}
	conn := tls.Client(first, local.configureTLS(dialerConfig()))
	session, err := establish(ctx, conn, local, intro, RoleDialer, expect, timeouts, collectHooks(options))
	switch {
	case err == nil:
		return session, nil
	case first.answeredWithV1():
		return ProvenSession{}, errors.Join(ErrPeerSpeaksV1, err)
	case first.answeredWithRefusal():
		return ProvenSession{}, errors.Join(ErrRefusedByListener, ErrPeerAlerted, err)
	case first.answeredWith(TLSRecordAlert):
		return ProvenSession{}, errors.Join(ErrPeerAlerted, err)
	case first.answeredWith(TLSRecordHandshake):
		return ProvenSession{}, errors.Join(ErrPeerSpeaksTLS, err)
	}
	return session, err
}

// firstByteConn remembers the first bytes the peer sent, so a failed dial can
// tell "a v1 node answered" (a JSON line), "a listener refused" (exactly
// RefusalAlert), "a TLS listener said no" (any alert) and "a TLS listener
// failed later" (a handshake record) from everything else — other bytes, a
// timeout, a reset. None of them proves anything: the dialler reads them as
// hints for its next attempt (docs/protocol/session_v2.md).
type firstByteConn struct {
	net.Conn
	mu sync.Mutex
	// head is at most len(RefusalAlert()) bytes: the first byte decides v1,
	// the whole record decides a refusal.
	head []byte
}

func (c *firstByteConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	if n > 0 {
		c.mu.Lock()
		if room := refusalAlertLen - len(c.head); room > 0 {
			c.head = append(c.head, b[:min(n, room)]...)
		}
		c.mu.Unlock()
	}
	return n, err
}

// NetConn is the connection under this one, the way tls.Conn exposes its
// own: it lets the node find the metered socket under a v2 session.
func (c *firstByteConn) NetConn() net.Conn { return c.Conn }

func (c *firstByteConn) answeredWithV1() bool {
	return c.answeredWith(V1FrameStart)
}

// answeredWith reports whether the peer's first byte was first.
func (c *firstByteConn) answeredWith(first byte) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.head) > 0 && c.head[0] == first
}

func (c *firstByteConn) answeredWithRefusal() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return bytes.Equal(c.head, RefusalAlert())
}

// Accept runs the listener side over raw, which the caller has accepted.
func Accept(ctx context.Context, raw net.Conn, local Local, welcome protocol.Frame, certificates CertificateSource, timeouts Timeouts, options ...handshakeOption) (ProvenSession, error) {
	if certificates.state == nil {
		_ = raw.Close()
		return ProvenSession{}, fmt.Errorf("%w: no certificate source", ErrInvalidArgument)
	}
	intro, err := local.stamp(welcome, RoleListener)
	if err != nil {
		_ = raw.Close()
		return ProvenSession{}, err
	}
	conn := tls.Server(raw, local.configureTLS(listenerConfig(certificates)))
	return establish(ctx, conn, local, intro, RoleListener, AnyPeer(), timeouts, collectHooks(options))
}

// establish is both sides: the listener proves first, the dialer verifies
// it before proving itself, so a dialer never signs for an unproven
// listener.
func establish(ctx context.Context, conn *tls.Conn, local Local, intro protocol.Frame, role Role, expect ExpectedPeer, timeouts Timeouts, hooks handshakeHooks) (ProvenSession, error) {
	deadlines := &handshakeDeadlines{conn: conn}
	stop := context.AfterFunc(ctx, func() {
		deadlines.cancel()
		if hooks.cancelRan != nil {
			hooks.cancelRan()
		}
	})
	defer stop()
	session, err := runHandshake(ctx, conn, deadlines, local, intro, role, expect, timeouts, hooks)
	if err != nil {
		_ = conn.Close()
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ProvenSession{}, errors.Join(err, ctxErr)
		}
		return ProvenSession{}, err
	}
	return session, nil
}

func runHandshake(ctx context.Context, conn *tls.Conn, deadlines *handshakeDeadlines, local Local, intro protocol.Frame, role Role, expect ExpectedPeer, timeouts Timeouts, hooks handshakeHooks) (_ ProvenSession, handshakeErr error) {
	endPhase := hooks.measure("tls")
	var tlsErr error
	if endPhase != nil {
		defer func() {
			if endPhase != nil {
				if tlsErr != nil {
					endPhase(tlsErr)
				} else {
					endPhase(handshakeErr)
				}
			}
		}()
	}
	if err := deadlines.set(time.Now().Add(timeouts.TLS)); err != nil {
		return ProvenSession{}, err
	}
	if err := conn.HandshakeContext(ctx); err != nil {
		// Preserve the transport cause for timing without changing the dial error.
		tlsErr = err
		return ProvenSession{}, fmt.Errorf("%w: %v", ErrNotV2, err)
	}
	state := conn.ConnectionState()
	compat32 := local.d4Path != "" && state.NegotiatedProtocol == ALPN
	if compat32 {
		local.network = domain.NetworkID(domain.LegacyMainnetID + local.d4Path)
		intro.Network = local.network.String()
	}
	if state.Version != tls.VersionTLS13 || (!compat32 && state.NegotiatedProtocol != local.alpn()) {
		return ProvenSession{}, ErrNotV2
	}
	exporter, err := state.ExportKeyingMaterial(ExporterLabel, nil, ExporterLength)
	if err != nil {
		return ProvenSession{}, fmt.Errorf("%w: exporter: %v", ErrNotV2, err)
	}
	if endPhase != nil {
		endPhase(nil)
	}
	hooks.at(phaseTLSDone)
	endPhase = hooks.measure("proof")
	if err := deadlines.set(time.Now().Add(timeouts.Proof)); err != nil {
		return ProvenSession{}, err
	}
	sconn := newSessionConn(conn)

	var peer Peer
	if role == RoleListener {
		if err := sendIntroAndProof(sconn, local, intro, role, exporter); err != nil {
			return ProvenSession{}, err
		}
		if peer, err = receiveProvenPeer(conn, local, role, expect, exporter); err != nil {
			return ProvenSession{}, err
		}
		if local.d4Path != "" && compat32 != (peer.Intro.Version == 32) {
			return ProvenSession{}, ErrIntro
		}
	} else {
		if peer, err = receiveProvenPeer(conn, local, role, expect, exporter); err != nil {
			return ProvenSession{}, err
		}
		if local.d4Path != "" && compat32 != (peer.Intro.Version == 32) {
			return ProvenSession{}, ErrIntro
		}
		if err := sendIntroAndProof(sconn, local, intro, role, exporter); err != nil {
			return ProvenSession{}, err
		}
	}
	if endPhase != nil {
		endPhase(nil)
		endPhase = nil
	}
	hooks.at(phaseProven)
	if err := deadlines.settle(); err != nil {
		return ProvenSession{}, err
	}
	hooks.at(phaseSettled)
	return ProvenSession{state: &provenState{conn: sconn, role: role, peer: peer}}, nil
}

// handshakeDeadlines serialises every deadline change of the handshake with
// the cancel callback. context.AfterFunc runs that callback on its own
// goroutine and stop() does not wait for one already running, so without a
// shared lock a late cancel could expire the deadline of a session already
// handed out, and a phase's new deadline could overwrite a cancel and revive
// the handshake. Under the lock exactly one of two orders exists: the cancel
// lands first and every later step refuses, or the handshake settles first
// and the cancel finds nothing left to stop.
type handshakeDeadlines struct {
	conn net.Conn

	mu        sync.Mutex
	settled   bool
	cancelled bool
}

// errHandshakeCancelled is joined with the context's error by establish.
var errHandshakeCancelled = errors.New("sessionv2: handshake cancelled")

func (d *handshakeDeadlines) cancel() {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.settled {
		return
	}
	d.cancelled = true
	_ = d.conn.SetDeadline(time.Unix(1, 0))
}

func (d *handshakeDeadlines) set(deadline time.Time) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.cancelled {
		return errHandshakeCancelled
	}
	return d.conn.SetDeadline(deadline)
}

// settle clears the handshake deadline and ends the cancel's reach in one
// step.
func (d *handshakeDeadlines) settle() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.cancelled {
		return errHandshakeCancelled
	}
	if err := d.conn.SetDeadline(time.Time{}); err != nil {
		return err
	}
	d.settled = true
	return nil
}

// introType is the frame each role opens with.
var introType = map[Role]string{RoleDialer: "hello", RoleListener: "welcome"}

func sendIntroAndProof(conn *sessionConn, local Local, intro protocol.Frame, role Role, exporter []byte) error {
	line, err := protocol.MarshalFrameLineBytes(intro)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidArgument, err)
	}
	signature := ed25519.Sign(local.identity.PrivateKey, proofPayload(local.network, role, exporter))
	proof, err := marshalProofFrame(signature)
	if err != nil {
		return err
	}
	if !bytes.HasSuffix(line, []byte{'\n'}) {
		line = append(line, '\n')
	}
	_, err = conn.Write(append(line, append(proof, '\n')...))
	return err
}

// receiveProvenPeer reads the peer's intro and proof and verifies, in order:
// the intro's identity fields (key acceptable and certifying the address,
// box binding), the proof over THIS session's exporter in the PEER's role,
// that the peer is not this node, and that it is whom the caller expected.
func receiveProvenPeer(conn *tls.Conn, local Local, role Role, expect ExpectedPeer, exporter []byte) (Peer, error) {
	introLine, err := readLine(conn, maxIntroBytes)
	if err != nil {
		return Peer{}, err
	}
	intro, err := protocol.ParseFrameLine(string(introLine))
	if err != nil {
		return Peer{}, fmt.Errorf("%w: %v", ErrIntro, err)
	}
	peerRole := role.peer()
	if intro.Version < config.MinimumProtocolVersion {
		return Peer{}, fmt.Errorf("%w: peer session requires protocol >= %d", ErrIntro, config.MinimumProtocolVersion)
	}
	key, peerID, err := checkIntro(intro, introType[peerRole], local.network)
	if err != nil {
		return Peer{}, err
	}
	proofLine, err := readLine(conn, maxProofBytes)
	if err != nil {
		return Peer{}, err
	}
	signature, err := parseProofFrame(proofLine)
	if err != nil {
		return Peer{}, err
	}
	if !verifyProof(key, local.network, peerRole, exporter, signature) {
		return Peer{}, ErrProofInvalid
	}
	if intro.Address == local.identity.Address {
		return Peer{}, ErrSelfConnection
	}
	if expect.named && peerID != expect.identity {
		return Peer{}, &PeerMismatchError{Proven: peerID}
	}
	return Peer{Identity: peerID, PublicKey: key, Intro: intro, proof: ProvenIdentity{id: peerID}}, nil
}

// checkIntro verifies the v2 intro on its own: the right frame type, no v1
// challenge machinery, every identity field present, the key one this node
// accepts (identity.ParsePublicKey) and certifying the address, the box key
// bound to it, the network this node is on, and a consistent version range.
func checkIntro(intro protocol.Frame, wantType string, network domain.NetworkID) (identity.PublicKey, domain.PeerIdentity, error) {
	switch {
	case intro.Type != wantType:
		return identity.PublicKey{}, domain.PeerIdentity{}, fmt.Errorf("%w: %q where %q was due", ErrIntro, intro.Type, wantType)
	case intro.Challenge != "" || intro.Signature != "":
		return identity.PublicKey{}, domain.PeerIdentity{}, fmt.Errorf("%w: v1 challenge fields in a v2 intro", ErrIntro)
	case intro.Address == "" || intro.PubKey == "" || intro.BoxKey == "" || intro.BoxSig == "":
		return identity.PublicKey{}, domain.PeerIdentity{}, fmt.Errorf("%w: identity fields missing", ErrIntro)
	case intro.MinimumProtocolVersion > intro.Version:
		return identity.PublicKey{}, domain.PeerIdentity{}, fmt.Errorf("%w: minimum version %d exceeds version %d", ErrIntro, intro.MinimumProtocolVersion, intro.Version)
	case intro.Network != network.String():
		return identity.PublicKey{}, domain.PeerIdentity{}, fmt.Errorf("%w: network %q", ErrIntro, intro.Network)
	}
	key, err := identity.ParsePublicKeyBase64(intro.PubKey)
	if err != nil {
		return identity.PublicKey{}, domain.PeerIdentity{}, fmt.Errorf("%w: %w", ErrIntro, err)
	}
	if key.Fingerprint() != intro.Address {
		return identity.PublicKey{}, domain.PeerIdentity{}, fmt.Errorf("%w: the key does not certify the address", ErrIntro)
	}
	if err := identity.VerifyBoxKeyBinding(intro.Address, intro.PubKey, intro.BoxKey, intro.BoxSig); err != nil {
		return identity.PublicKey{}, domain.PeerIdentity{}, fmt.Errorf("%w: %w", ErrIntro, err)
	}
	peerID, err := domain.ParsePeerIdentity(intro.Address)
	if err != nil {
		return identity.PublicKey{}, domain.PeerIdentity{}, fmt.Errorf("%w: %w", ErrIntro, err)
	}
	return key, peerID, nil
}

// readLine reads one newline-terminated line of at most limit bytes. It reads
// byte by byte so that nothing past the line is consumed: whatever the peer
// sends after its proof belongs to the caller of the proven session.
func readLine(conn io.Reader, limit int) ([]byte, error) {
	line := make([]byte, 0, 256)
	var one [1]byte
	for len(line) <= limit {
		if _, err := io.ReadFull(conn, one[:]); err != nil {
			return nil, fmt.Errorf("%w: %v", ErrIntro, err)
		}
		if one[0] == '\n' {
			return line, nil
		}
		line = append(line, one[0])
	}
	return nil, fmt.Errorf("%w: a line longer than %d bytes", ErrIntro, limit)
}
