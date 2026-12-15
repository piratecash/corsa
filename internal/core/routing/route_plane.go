package routing

// RoutePlane identifies the primary resolver. Storage coverage is a
// per-table policy and can change while the primary resolver stays the same.
type RoutePlane uint8

const (
	RoutePlaneMesh RoutePlane = iota
	RoutePlaneOverlay
)

// ActiveRoutePlane is the plane this build resolves routes on.
//
// TODO(presence-route-fallback-removal): the overlay rollout flips this to
// RoutePlaneOverlay. Everything gated on it — starting with the presence route
// fallback in internal/core/node/presence_route_fallback.go — must be deleted
// in that same change; its guard test fails here to say so.
const ActiveRoutePlane = RoutePlaneMesh
