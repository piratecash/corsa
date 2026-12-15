package node

import (
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/routing"
)

// TODO(presence-route-fallback-removal): DELETE THIS FILE, its test, the
// domain.PresenceSourceRouteFallback member and the interface's outlined
// indicator, when mesh is no longer the default resolver.
//
// # What this is
//
// A contact that cannot answer a liveness probe — an old build with no datagram
// layer, a node with the layer disabled, a contact whose identity record we have
// never resolved — can still be SEEN by routing. This file is the decision to
// show that, labelled as the weaker claim it is, instead of reporting ignorance.
//
// # Why it exists, given that the document says otherwise
//
// The design note this came from prescribes `unknown` for a
// contact that is not probeable, and that is the right answer in a network where
// probing is normal. It is the wrong answer TODAY, when almost nobody can answer
// a probe yet: it would replace a presence that is sometimes wrong with no
// presence at all, and a user reads that as the feature having broken rather
// than as the software being careful. The owner decided for the fallback with
// that trade named (2026-09-03).
//
// The honesty the document was protecting is kept somewhere better: in the
// SOURCE. A fallback presence is domain.PresenceSourceRouteFallback, it answers
// false to IsProven, and the interface draws it as a STRIPED green avatar
// against the plain green of a witnessed one. The user is told the difference
// between "they answered" and "we believe so"; they are simply not told
// nothing.
//
// # What is deliberately NOT done here
//
// The fallback is for contacts that CANNOT be probed. A probeable contact that
// merely has not answered stays on the honest path and goes offline after
// presenceDetectMult silent probes, even while a route to them is still in the
// table. Extending the fallback to them would be the comfortable choice and it
// would undo the entire point: a stale route lives up to ten minutes, so honest
// offline would simply never happen. TestProbeableContactNeverUsesTheFallback
// holds that line.
//
// It also does not override a suppression of ours: a route WE removed says
// nothing about the contact whether or not they can be probed
// (TestFallbackStillRespectsOurOwnSuppression).
//
// A retained mesh route still gives positive evidence on a client with
// a bounded cache. LookupForPresence reports unknown for a cache miss.
// Retire this inference when the default resolver changes.
func presenceRouteFallbackStillNeeded() bool {
	return routing.DefaultRoutePlane == routing.RoutePlaneMesh
}

// presenceFromRouteFallback is the presence of a contact that routing can see
// and a probe cannot reach.
//
// Online, because a route to them exists and our own connectivity is healthy
// and we have not suppressed anything — the same inference the whole product
// ran on until now. Attributed to the fallback, because that inference is not
// evidence about the person, and every reader downstream is able to tell.
func presenceFromRouteFallback() domain.Presence {
	return domain.OnlinePresence(domain.PresenceSourceRouteFallback)
}
