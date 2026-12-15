package routing

// RoutePlane identifies the primary resolver. Storage coverage is a
// per-table policy and can change while the primary resolver stays the same.
type RoutePlane uint8

const (
	RoutePlaneMesh RoutePlane = iota
	RoutePlaneOverlay
)

// DefaultRoutePlane applies to nodes that cannot initiate overlay lookups.
// Retire inferred mesh presence once these nodes no longer need mesh.
const DefaultRoutePlane = RoutePlaneMesh
