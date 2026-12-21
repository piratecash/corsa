// routing_session.go hosts routing-related session lifecycle hooks:
// onPeerSessionEstablished / onPeerSessionClosed that register or withdraw
// direct-peer routes, publish RouteTableChanged events, and coordinate the
// per-peer announce state registry across connect/disconnect transitions.
// inboundPeerIdentity lives here because it is the routing-side bridge
// from ConnID to peer identity used by session-tied code paths.
//
// The disconnect path in onPeerSessionClosed is the site that invokes the
// parallel withdrawal fan-out documented in the "Disconnect withdrawal
// fan-out (parallel contract)" section of docs/routing.md; the fan-out
// helper itself (fanoutAnnounceRoutes) lives in routing_announce.go so
// that the announce-plane write path is in one place.
//
// Companion files: announce-plane wire path in routing_announce.go,
// relay-plane forwarding in routing_relay.go, address↔identity resolution
// in routing_resolver.go, hop_ack route confirmation in routing_hop_ack.go,
// pending-queue drain in routing_drain.go. The per-file scope table is
// the durable record — see the "internal/core/node/" section of the
// file map in docs/routing.md.
package node

import (
	"context"
	"time"

	"github.com/rs/zerolog/log"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/ebus"
	"github.com/piratecash/corsa/internal/core/protocol"
	"github.com/piratecash/corsa/internal/core/routing"
)

// inboundPeerIdentity returns the peer identity (Ed25519 fingerprint)
// for an inbound connection, derived from the hello frame's Address field.
// This is distinct from NetCore.Address() which stores the listen
// address (transport) for health tracking. NATed peers advertise a
// non-routable listen address (e.g. 127.0.0.1:64646) that must never
// be used as a routing identity.
func (s *Service) inboundPeerIdentity(id domain.ConnID) domain.PeerIdentity {
	pc := s.netCoreForID(id)
	if pc == nil {
		return domain.PeerIdentity{}
	}
	return pc.Identity()
}

// onPeerSessionEstablished is called when a session is fully established,
// for both outbound sessions (after handshake, auth, and sync) and inbound
// connections (after hello exchange). It registers the peer as a direct
// route in the routing table and triggers an immediate announcement cycle.
//
// caps is the peer's full negotiated capability set captured at session
// establishment. The hook flattens it to a relay-cap boolean for its own
// direct-route decision, but also forwards the full list to the announce
// state registry so routing-announce v2 can make mode decisions without a
// second s.peerMu round-trip. Only relay-capable peers become direct routes
// — a direct route advertises that this node can deliver relay_message to
// the destination. Without relay capability the route is non-deliverable;
// announcing it would cause other routing-capable nodes to learn a path
// that fails at the last hop. When relay cap is absent, session counting
// still occurs (so that onPeerSessionClosed can safely decrement) but no
// routing table entry is created and no announcement is triggered.
//
// Multi-session awareness: AddDirectPeer is called only on the 0→1
// transition (first session for this identity). Subsequent sessions for
// the same identity increment the session count but do not touch the
// routing table — AddDirectPeer is idempotent at the model level, but
// the session-count gate here is the primary defense against churn.
func (s *Service) onPeerSessionEstablished(peerIdentity domain.PeerIdentity, caps []domain.Capability) {
	if peerIdentity.IsZero() {
		return
	}

	hasRelayCap := sessionHasCap(caps, domain.CapMeshRelayV1)

	log.Trace().Str("site", "onPeerSessionEstablished").Str("phase", "lock_wait").Str("peer_identity", peerIdentity.String()).Msg("peer_mu_writer")
	s.peerMu.Lock()
	log.Trace().Str("site", "onPeerSessionEstablished").Str("phase", "lock_held").Str("peer_identity", peerIdentity.String()).Msg("peer_mu_writer")
	s.identitySessions[peerIdentity]++
	// The identity's cached identity record — its seq floor — must not be
	// evictable while this session lives, and the protection has to become
	// visible WITH the session rather than at the next maintenance pass:
	// the session's own initial push_identity lands within milliseconds,
	// and one import into a full cache in that window would drop the floor
	// the push is checked against. recordProtection's mutex is a leaf and
	// takes nothing further, so holding peerMu across it adds no ordering.
	s.pinRecordProtection(peerIdentity)

	if hasRelayCap {
		s.identityRelaySessions[peerIdentity]++
	}
	firstRelay := s.identityRelaySessions[peerIdentity] == 1
	firstTotal := s.identitySessions[peerIdentity] == 1
	// Minted HERE, under the lock that decided the transition, and only for the
	// transition itself. See nextSessionTransitionLocked.
	var establishedSeq uint64
	if firstTotal {
		establishedSeq = s.nextSessionTransitionLocked()
	}
	s.peerMu.Unlock()
	log.Trace().Str("site", "onPeerSessionEstablished").Str("phase", "lock_released").Str("peer_identity", peerIdentity.String()).Msg("peer_mu_writer")

	s.refreshRouteRole()

	// A session with this contact is up again, and presence has to be TOLD:
	// the thing it would otherwise notice — the route disappearing and coming
	// back — may not have moved at all.
	//
	// Bound to the 0 → 1 transition of the contact's TOTAL session count, the
	// mirror of the close on the last total session, and ordered against that
	// close by the transition number rather than by a clock reading. An earlier revision put it
	// inside the relay-withdrawal cancellation below, which is a narrower
	// condition three ways over: a contact whose build has no mesh_relay_v1
	// never reaches it, a reconnect that beats the pending withdrawal into the
	// map finds no timer to cancel, and a second relay session is not a return
	// at all. Under any of them the close recorded when the old session ended
	// was never spent, and a contact that cannot be probed stayed
	// `offline`/`session_closed` for the whole life of a perfectly good
	// session, having done nothing but reconnect.
	//
	// This is the session being re-established, not a signature: it clears the
	// close and does not make the contact green by itself. Green still needs
	// the target's own proof.
	if firstTotal {
		s.notePresenceSessionReturned(peerIdentity, establishedSeq)
	}

	if !hasRelayCap {
		log.Debug().
			Str("peer", peerIdentity.String()).
			Msg("routing_peer_no_relay_cap_skip_direct_route")
		return
	}

	if !firstRelay {
		// Routing table is unchanged (the direct route already exists for
		// this identity), no announce trigger fires, and the persistent
		// capability snapshot in AnnouncePeerState is intentionally NOT
		// touched here. Caps are reconciled at cycle start in
		// AnnounceLoop.announceToAllPeers, where the registry snapshot is
		// synced to the per-cycle AnnounceTarget caps (i.e. the same
		// session routingCapablePeers actually picked). Updating caps in
		// this hook from caps unrelated to that target — e.g. a relay-only
		// session that routingCapablePeers cannot pick, or an overlapping
		// session with different v2 support than the older one that ends
		// up being chosen — only adds a window of inconsistency between
		// state.capabilities and the cycle-time target. The cycle-time
		// sync is the single point of truth for persistent caps; no
		// lifecycle-hook variant can match it without re-implementing the
		// same selection rule routingCapablePeers uses.
		log.Debug().
			Str("peer", peerIdentity.String()).
			Msg("routing_additional_session_no_table_update")
		return
	}

	// Withdrawal grace probation: if the previous session for this
	// identity closed within the grace window and the deferred
	// withdrawal has not fired yet, the direct route is still in
	// the routing table. Cancelling the timer leaves it there
	// untouched — no AddDirectPeer call, no seqno bump, no announce
	// trigger, no wire traffic. The peer is silently re-attached
	// from the routing layer's point of view; everything else
	// (session counters in identitySessions / identityRelaySessions)
	// was updated above under peerMu.
	//
	// See routing_withdrawal_grace.go for the contract and the design
	// rationale.
	if s.tryCancelPendingWithdrawal(peerIdentity) {
		// Presence was told above, on the total 0 → 1 transition. It is not
		// told again here: this branch is about the ROUTING timer, and the
		// grace period it cancels is the reason presence must not wait for it.
		//
		// The route never left the table, but hop-ack failures
		// accumulated against the dead session during the grace
		// window may have armed the black-hole cooldown for the
		// (peer, peer) pair — which would keep the still-present
		// direct route hidden from Lookup / fetchRouteLookup for
		// up to BlackHoleCooldown ("peer online, route count=0").
		// The confirmed new session is positive liveness evidence
		// on par with an organic late hop-ack, so lift the arm.
		// The non-grace reconnect path gets the same clear inside
		// AddDirectPeer below.
		// Nil guard mirrors executeDeferredWithdrawal: bare test
		// fixtures may run without a routing table.
		if s.routingTable != nil && s.routingTable.ClearDirectPairCooldown(peerIdentity) {
			log.Info().
				Str("peer", peerIdentity.String()).
				Msg("routing_direct_pair_cooldown_cleared_on_grace_reconnect")
		}
		return
	}

	result, err := s.routingTable.AddDirectPeer(peerIdentity)
	if err != nil {
		log.Error().Err(err).Str("peer", peerIdentity.String()).Msg("routing_add_direct_peer_failed")
		return
	}
	log.Info().
		Str("peer", peerIdentity.String()).
		Uint64("seq", result.Entry.SeqNo).
		Bool("penalized", result.Penalized).
		Msg("routing_direct_peer_added")

	s.eventBus.Publish(ebus.TopicRouteTableChanged, ebus.RouteTableChange{
		Reason:   domain.RouteChangeDirectPeerAdded,
		PeerID:   peerIdentity,
		Accepted: 1,
	})

	// Register or reset per-peer announce state for this routing-capable peer.
	// The registry takes a defensive copy of caps so subsequent mutation of
	// the session's capability slice cannot leak into AnnouncePeerState.
	s.announceLoop.StateRegistry().MarkReconnected(peerIdentity, caps)

	// When flap detection penalizes a peer, skip the triggered announce.
	// The route will be picked up by the next periodic announce cycle,
	// giving the link time to stabilize.
	if result.Penalized {
		log.Warn().
			Str("peer", peerIdentity.String()).
			Msg("routing_peer_in_holddown_skipping_announce")
		return
	}

	// Phase 3 PR 12.5 — incremental sync on reconnect. If we cached a
	// per-peer digest from the prior session AND the new session
	// negotiated mesh_route_sync_v1, emit the digest so the peer can
	// short-circuit the reconnect forced full sync on a match.
	//
	// Ordering matters: this block runs BEFORE TriggerUpdate so that
	// MarkPeerDigestPending arms a short suppression window first.
	if sessionHasCap(caps, domain.CapMeshRouteSyncV1) {
		now := time.Now().UTC()
		if digest, entries, count, generatedAt, ok := s.routingTable.ConsumePeerDigestSnapshot(peerIdentity, now); ok {
			s.announceLoop.MarkPeerDigestPending(peerIdentity, now, digest)
			s.emitRouteSyncDigest(peerIdentity, digest, entries, count, generatedAt)
		}
	}

	s.announceLoop.TriggerUpdate()
}

// sessionCloseCause distinguishes WHO initiated a session teardown,
// for the disconnect_storm quarantine accounting in
// onPeerSessionClosedWithCause.
//
// The distinction exists because the quarantine counts disconnects as
// evidence of PEER instability. A teardown the local node chose itself
// (inbox-overflow slow-consumer eviction, ConnectionManager slot
// replacement) says nothing about the peer's stability; counting it
// used to let a busy local node quarantine — and transit-tombstone —
// perfectly healthy neighbours, amplifying route churn across the mesh.
type sessionCloseCause int

const (
	// sessionClosePeerInitiated covers remote-side failures: EOF,
	// connection reset, read/write timeouts, protocol errors. These
	// are genuine peer-instability evidence and feed the
	// disconnect_storm sliding window.
	sessionClosePeerInitiated sessionCloseCause = iota
	// sessionCloseLocalEviction covers teardowns the local node
	// initiated deliberately (inbox-overflow slow-consumer eviction,
	// CM slot replacement/shutdown). Excluded from disconnect_storm
	// accounting; all other close-path effects (route withdrawal,
	// transit invalidation, counters) run unchanged.
	sessionCloseLocalEviction
)

// onPeerSessionClosed is called when a session for a peer identity closes.
// caps must describe the same capability set that was passed to
// onPeerSessionEstablished for this session so that the relay-capable
// session counter stays balanced.
//
// The close is attributed to the peer (sessionClosePeerInitiated) —
// cleanup paths that know the teardown was a local decision must call
// onPeerSessionClosedWithCause directly.
//
// Multi-session awareness: RemoveDirectPeer is called on the relay-session
// 1→0 transition (last relay-capable session for this identity). Total
// session count cleanup happens on the total-session 1→0 transition.
//
// On disconnect, own-origin direct routes are withdrawn on the wire
// (returned as wire-ready AnnounceEntry items) and transit routes
// learned through this peer are silently invalidated locally.
func (s *Service) onPeerSessionClosed(peerIdentity domain.PeerIdentity, penalty penaltySubject, caps []domain.Capability) {
	s.onPeerSessionClosedWithCause(peerIdentity, penalty, caps, sessionClosePeerInitiated)
}

// onPeerSessionClosedWithCause is onPeerSessionClosed with an explicit
// teardown attribution. cause only gates the disconnect_storm
// quarantine accounting. For explicit callers it also carries presence
// evidence: a peer-initiated close may update last_online_at, while a local
// eviction may not.
func (s *Service) onPeerSessionClosedWithCause(peerIdentity domain.PeerIdentity, penalty penaltySubject, caps []domain.Capability, cause sessionCloseCause) {
	var presenceEvidence *peerOfflineEvidence
	if cause == sessionClosePeerInitiated {
		presenceEvidence = s.observePeerOffline()
	}
	s.onPeerSessionClosedWithAttribution(peerIdentity, penalty, caps, cause, presenceEvidence)
}

// onPeerSessionClosedWithError keeps disconnect-storm classification and
// durable presence attribution separate. A timeout is still useful quarantine
// evidence, but only a confirmed clean remote EOF proves an
// identity-scoped offline transition.
func (s *Service) onPeerSessionClosedWithError(peerIdentity domain.PeerIdentity, penalty penaltySubject, caps []domain.Capability, err error) {
	var presenceEvidence *peerOfflineEvidence
	if sessionCloseProvidesPeerOfflineEvidence(err) {
		presenceEvidence = s.observePeerOffline()
	}
	s.onPeerSessionClosedWithAttribution(
		peerIdentity,
		penalty,
		caps,
		sessionCloseCauseFromError(err),
		presenceEvidence,
	)
}

type peerOfflineEvidence struct {
	observedAt presenceInstant
}

func (s *Service) observePeerOffline() *peerOfflineEvidence {
	return &peerOfflineEvidence{observedAt: s.presenceNow()}
}

// nextSessionTransitionLocked mints the number of the next session transition.
//
// It exists because a wall clock cannot order these events, and two rounds of
// trying proved it three separate ways:
//
//   - the reading has to be taken before peerMu, while the transition is
//     decided under it, so two overlapping sessions can take their readings and
//     then reach the lock in the other order — the reconnect ends up stamped
//     EARLIER than the close it followed;
//   - the two events can share an instant. On Windows the clock advances in
//     steps of up to 15.6 ms, which is longer than "a session came up and
//     immediately got an EOF" takes, and a tie has to be resolved by guessing;
//   - a clock stepped backwards inverts them outright.
//
// A counter minted under the SAME lock that decides the transition has none of
// those problems: the number is the transition. It is service-wide rather than
// per-peer deliberately — one uint64 instead of a map that would have to
// outlive every peer that ever connected (this codebase has paid twice for maps
// that only grew), and cross-peer values never meet, because each contact's
// record only ever compares against its own.
//
// Zero is reserved for "no transition": a fresh record has seen none, so the
// first real transition, numbered 1, is always newer. Caller MUST hold
// s.peerMu.Lock.
func (s *Service) nextSessionTransitionLocked() uint64 {
	s.sessionTransitionSeq++
	return s.sessionTransitionSeq
}

// presenceNow is the ONE clock every presence instant comes from, and it
// deliberately does NOT call UTC().
//
// `Time.UTC()` strips Go's monotonic reading (time.Time docs), and every
// presence value is used for one of two things — measuring an interval, or
// ordering two observations — both of which then run on the wall clock. A
// system clock stepped backwards therefore used to:
//
//   - hold a contact `online` past presenceAliveValidity, because the evidence
//     window sat in a wall-clock future the clock had to climb back to;
//   - stop probe timeouts and the probe cadence from ever arriving, for the
//     same reason;
//   - make a genuinely LATER close carry an EARLIER stamp than the proof it
//     followed, so the close was dropped whole — the departure occasion for
//     delivery with it.
//
// Keeping the reading is HALF the answer: it is what presenceElapsed needs to
// survive a clock step. The other half is that presenceElapsed also reads the
// wall delta, because a monotonic reading alone stops while the machine sleeps.
// See presenceElapsed for the whole rule.
//
// The reading only survives while the value stays inside the process, so a
// presence instant is converted to UTC exactly where it leaves — persistence,
// serialisation — and nowhere else.
//
// A test clock that returns a bare wall time (most fixtures) has no monotonic
// reading to keep; comparisons then fall back to wall clock, which is what
// those fixtures intend.
func (s *Service) presenceNow() presenceInstant {
	clock := s.presenceClock
	if clock == nil {
		clock = time.Now
	}
	return presenceInstantAt(clock())
}

func (s *Service) onPeerSessionClosedWithAttribution(
	peerIdentity domain.PeerIdentity,
	penalty penaltySubject,
	caps []domain.Capability,
	cause sessionCloseCause,
	presenceEvidence *peerOfflineEvidence,
) {
	if peerIdentity.IsZero() {
		return
	}

	hadRelayCap := sessionHasCap(caps, domain.CapMeshRelayV1)

	// The close of a session that did not prove peerIdentity writes routing
	// state in that identity's name below (flap history, the deferred
	// withdrawal). It is a legacy write like any routing frame, so it leaves
	// the same mark: the identity's first v2 proof must purge what it left.
	if _, proven := penalty.provenIdentity(); !proven {
		s.unprovenRouting.note(peerIdentity, time.Now())
	}

	log.Trace().Str("site", "onPeerSessionClosed").Str("phase", "lock_wait").Str("peer_identity", peerIdentity.String()).Msg("peer_mu_writer")
	s.peerMu.Lock()
	log.Trace().Str("site", "onPeerSessionClosed").Str("phase", "lock_held").Str("peer_identity", peerIdentity.String()).Msg("peer_mu_writer")
	count := s.identitySessions[peerIdentity]
	if count <= 0 {
		s.peerMu.Unlock()
		log.Trace().Str("site", "onPeerSessionClosed").Str("phase", "lock_released").Str("peer_identity", peerIdentity.String()).Str("reason", "no_session").Msg("peer_mu_writer")
		return
	}
	s.identitySessions[peerIdentity]--
	isLastTotal := s.identitySessions[peerIdentity] == 0
	if isLastTotal {
		delete(s.identitySessions, peerIdentity)
	}
	// Released in the same section that ends the session, so the two stay
	// one fact. An open lookup for the same identity holds its own pin and
	// keeps the record protected past this point.
	s.releaseRecordProtection(peerIdentity)

	// Minted under the same lock and from the same counter as the establish
	// side, so the two are ordered by the transitions themselves.
	var closedSeq uint64
	if isLastTotal {
		closedSeq = s.nextSessionTransitionLocked()
	}

	lastRelay := false
	if hadRelayCap {
		relayCount := s.identityRelaySessions[peerIdentity]
		if relayCount > 0 {
			s.identityRelaySessions[peerIdentity]--
			lastRelay = s.identityRelaySessions[peerIdentity] == 0
			if lastRelay {
				delete(s.identityRelaySessions, peerIdentity)
			}
		}
	}
	// Route quarantine trigger: on the last-relay transition (peer
	// genuinely lost its relay capability for now), record the
	// disconnect timestamp and arm quarantine if the rate exceeds
	// the threshold. The quarantine map and history are guarded by
	// the same peerMu we already hold.  See routing_route_quarantine.go.
	//
	// The disconnect is charged to the CLOSING session's penalty subject,
	// not to peerIdentity: a legacy session that named somebody else and
	// keeps dropping counts against its own address (penalty_subject.go).
	//
	// Local evictions are excluded: a teardown the local node chose
	// itself is not evidence of peer instability, and counting it
	// let a backpressured local node quarantine healthy neighbours
	// (see sessionCloseCause).
	if lastRelay && cause == sessionClosePeerInitiated {
		s.maybeArmRouteQuarantineOnCloseLocked(penalty, time.Now())
	}
	s.peerMu.Unlock()
	log.Trace().Str("site", "onPeerSessionClosed").Str("phase", "lock_released").Str("peer_identity", peerIdentity.String()).Bool("last_total", isLastTotal).Bool("last_relay", lastRelay).Msg("peer_mu_writer")

	if _, proven := penalty.provenIdentity(); isLastTotal && proven {
		s.revokeDisconnectedDatagrams(peerIdentity)
	}
	s.refreshRouteRole()

	// What the closed connection declared about the dm_control dtype was about
	// that connection; a UI told it cannot take reactions is told to look
	// again. Outside every domain mutex: it publishes on the bus.
	s.noteDMControlConnectionsChanged(peerIdentity)

	// Phase 3 PR 12.5 — record the per-peer digest snapshot BEFORE
	// any storage-mutating cleanup below (RemoveDirectPeer /
	// InvalidateTransitRoutes) so the cached digest reflects what
	// we knew through the peer at the moment the session closed. A
	// recording past the cleanup would observe an emptied bucket
	// for this peer and stash a misleading digest that any
	// reconnect within SessionDigestCacheTTL would compare against
	// the peer's fresh full view and falsely mismatch.
	//
	// We record only on the last-total-session transition (peer
	// truly disappeared) and only when the peer's negotiated set
	// ever advertised mesh_route_sync_v1; without the capability
	// any future emit would be silently dropped by
	// sendFrameToIdentity's gate so the cache entry would never
	// be consumed.
	if isLastTotal && sessionHasCap(caps, domain.CapMeshRouteSyncV1) {
		s.recordPeerDigestOnSessionClose(peerIdentity)
	}

	// Datagram admission buckets (docs/protocol/datagram.md §5). Dropped only
	// on the LAST total session, because the budget is per NEIGHBOUR, not per
	// socket: a peer with a second live connection is still the same neighbour
	// and must keep spending the same budget. Forget does not forgive what was
	// spent — it releases the memory of a peer that is gone — so the call is
	// safe exactly here and would be wrong one transition earlier.
	//
	// Outside every domain mutex, like the other close-path side effects.
	if isLastTotal {
		// Presence learns about the close HERE: on the last session of ANY
		// kind, at the moment it was observed, and outside every domain mutex.
		//
		// Not on the last RELAY session, where this used to live because the
		// routing withdrawal it rode along with is gated that way. Routing and
		// presence ask different questions and the answers diverge in both
		// directions: a peer with no mesh_relay_v1 never reached that branch
		// and kept a clean EOF from ever being recorded, and a peer that closed
		// its relay session while another session stayed up was recorded as
		// gone while we were still talking to them.
		//
		// Not inside the deferred withdrawal body either. The withdrawal is
		// deferred so a reconnect does not produce a withdrawal storm, and that
		// delay is right for ROUTING; applying it to presence put the belief
		// about the person a whole grace period behind, which is the false
		// green this feature exists to remove.
		//
		// Recording it before the withdrawal executes is safe because the
		// record is not by itself a verdict — the projection still asks whether
		// any path remains, and a contact reachable another way reads as
		// `probing` (asked at once) rather than as absent.
		if presenceEvidence != nil {
			s.notePresenceSessionClosed(peerIdentity, presenceEvidence.observedAt, closedSeq)
		}
		s.forgetDatagramPeer(peerIdentity)
		// The moment a recipient goes away is the only evidence that
		// separates "their receipt is late" from "their receipt is not
		// coming". Deliveries still owed to them go back to being held, so
		// the kick that fires when they return sends at once instead of
		// letting them sit out the rest of a backoff. Takes deliveryMu
		// alone, and every domain mutex is released by here.
		s.noteRecipientWentOffline(peerIdentity)
	}

	if !lastRelay {
		// No relay sessions left (or never had one). If this is also the
		// last total session, invalidate any transit routes learned through
		// this peer. This covers the routing-only peer case (mesh_routing_v1
		// without mesh_relay_v1): the receive-path gate blocks new
		// announcements, but defense-in-depth ensures stale lineages are
		// cleaned up on disconnect.
		if isLastTotal {
			invalidated, exposed := s.routingTable.InvalidateTransitRoutes(peerIdentity)
			if invalidated > 0 {
				log.Info().
					Str("peer", peerIdentity.String()).
					Int("transit_invalidated", invalidated).
					Msg("routing_transit_routes_invalidated_on_disconnect")

				s.eventBus.Publish(ebus.TopicRouteTableChanged, ebus.RouteTableChange{
					Reason:    domain.RouteChangeTransitInvalidated,
					PeerID:    peerIdentity,
					Withdrawn: invalidated,
				})

				// Trigger an immediate announce cycle so neighbors learn the
				// invalidated routes are withdrawn. Without this, stale routes
				// persist until the next periodic cycle (up to 30s).
				s.announceLoop.TriggerUpdate()
			}
			s.triggerDrainForExposed(exposed)
		} else {
			log.Debug().
				Str("peer", peerIdentity.String()).
				Int("remaining", count-1).
				Msg("routing_session_closed_others_remain")
		}
		return
	}

	// B3-equivalent: route withdrawal grace period. The entire
	// removal sequence (RemoveDirectPeer + fanout + trigger + poison
	// reverse) is delegated to maybeScheduleDeferredWithdrawal which
	// — depending on s.effectiveWithdrawalGracePeriod() — either
	// fires it inline (legacy / test mode) or schedules it after the
	// grace period. A reconnect inside the window cancels the timer
	// (see tryCancelPendingWithdrawal in onPeerSessionEstablished),
	// the direct route stays in the table, and no flap-signal frames
	// reach the wire. See routing_withdrawal_grace.go.
	s.maybeScheduleDeferredWithdrawalWithAttribution(peerIdentity, caps, presenceEvidence)
}

// poisonReverseToOtherPeers emits poison-reverse about each lost transit
// identity to every direct peer EXCEPT lostUplink itself (the lost peer is,
// by definition, gone). Reason is always uplink_lost — the trigger that
// called this helper is the lost session. Per peer it uses the batched
// route_poison_v2 (one frame for the whole identity list) when the peer
// advertises mesh_poison_reverse_v2 AND CORSA_POISON_BATCH is enabled, and
// falls back to per-identity route_poison_v1 otherwise. Capability gating
// happens inside the Send* helpers; peers without poison-reverse silently skip.
//
// Scaling: with per-identity v1 frames this emits len(targets) ×
// len(other-peers) frames (~700 for a 100-identity, 8-peer mesh per
// disconnect). The batched poison-reverse (route_poison_v2,
// CapMeshPoisonReverseV2) collapses the identity dimension to ONE frame per
// peer carrying the whole list — ~peers frames per disconnect on the wire
// (the receiver still charges len(identities) rate-limiter tokens, so the
// batch is throttle-equivalent to the v1 fan-out, just far fewer frames). The
// batch goes only to peers that advertise v2 AND only when CORSA_POISON_BATCH
// is enabled (default on); every other peer (legacy, or batch disabled) gets
// the per-identity v1 fan-out, so a mixed-version mesh is unaffected.
func (s *Service) poisonReverseToOtherPeers(ctx context.Context, lostUplink domain.PeerIdentity, targets []routing.PeerIdentity) {
	peers := s.routingCapablePeers()
	if len(peers) == 0 {
		return
	}
	// Build the identity list once, excluding the lost uplink's own
	// identity — the legacy withdrawal path already withdraws claims about
	// the disconnected peer itself; the transit-identity poisons are this
	// helper's unique value-add.
	idents := make([]domain.PeerIdentity, 0, len(targets))
	for _, target := range targets {
		id := domain.PeerIdentity(target)
		if id == lostUplink {
			continue
		}
		idents = append(idents, id)
	}
	if len(idents) == 0 {
		return
	}
	batch := s.cfg.PoisonBatchEnabled
	for _, peer := range peers {
		if peer.Identity == lostUplink {
			continue
		}
		// Capability is read from the AnnounceTarget snapshot (works for BOTH
		// inbound and outbound peers) — sendTargetHasCapability only sees
		// outbound sessions, so an inbound v2 peer would otherwise wrongly
		// fall to v1.
		if batch && announceTargetHasCapability(peer.Capabilities, domain.CapMeshPoisonReverseV2) {
			s.fanPoisonReverseBatched(ctx, peer.Address, idents)
			continue
		}
		// Legacy / batch-disabled fan-out: one v1 frame per identity.
		for _, id := range idents {
			s.SendRoutePoison(ctx, peer.Address, id, protocol.RoutePoisonReasonUplinkLost)
		}
	}
}

// poisonBatchChunkSize caps how many identities ride in one route_poison_v2
// frame. Each identity is ~43 wire bytes (40-hex + JSON quoting); 1024 keeps
// a chunk near ~44 KiB, comfortably under protocol.MaxFrameLine (128 KiB) even
// with the reason / issued_at / signature overhead, so a large transit set
// fans out as a few frames rather than one oversize frame the receiver rejects.
const poisonBatchChunkSize = 1024

// fanPoisonReverseBatched sends idents to a v2-capable peer as one or more
// chunked route_poison_v2 frames. If a chunk fails to enqueue (oversize,
// marshal error, transient dispatch failure), it falls back to per-identity
// route_poison_v1 for that chunk — so poison is NEVER silently lost on a large
// disconnect burst (the very scenario batching is meant to help).
func (s *Service) fanPoisonReverseBatched(ctx context.Context, peerAddress domain.PeerAddress, idents []domain.PeerIdentity) {
	for start := 0; start < len(idents); start += poisonBatchChunkSize {
		end := start + poisonBatchChunkSize
		if end > len(idents) {
			end = len(idents)
		}
		chunk := idents[start:end]
		if s.SendRoutePoisonBatch(ctx, peerAddress, chunk, protocol.RoutePoisonReasonUplinkLost) {
			continue
		}
		for _, id := range chunk {
			s.SendRoutePoison(ctx, peerAddress, id, protocol.RoutePoisonReasonUplinkLost)
		}
	}
}

// announceTargetHasCapability reports whether the peer's negotiated capability
// snapshot (from routingCapablePeers / AnnounceTarget) includes c. Used in
// preference to sendTargetHasCapability so the check is correct for inbound
// peers too (PeerCapability is a domain.Capability alias, compared directly).
func announceTargetHasCapability(caps []routing.PeerCapability, c domain.Capability) bool {
	for _, pc := range caps {
		if pc == c {
			return true
		}
	}
	return false
}
