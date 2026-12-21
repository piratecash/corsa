package domain

import "time"

// DHTStats is a local, identity-free snapshot. Counters start with the
// service and are never reset by an RPC read.
type DHTStats struct {
	Role               string    `json:"role"`
	StartedAt          time.Time `json:"started_at"`
	ReadAt             time.Time `json:"read_at"`
	XORNeighbors       int       `json:"xor_neighbors"`
	LookupSuccesses    uint64    `json:"lookup_successes"`
	LookupFailures     uint64    `json:"lookup_failures"`
	AverageLookupMS    float64   `json:"average_lookup_ms"`
	MeshFallbacks      uint64    `json:"mesh_fallbacks"`
	DeliveredDHT       uint64    `json:"delivered_dht"`
	DeliveredMesh      uint64    `json:"delivered_mesh"`
	DeliveredDatagram  uint64    `json:"delivered_datagram"`
	DeliveredUnknown   uint64    `json:"delivered_unknown"`
	DHTDeliveryShare   float64   `json:"dht_delivery_share"`
	BytesSent          uint64    `json:"bytes_sent"`
	BytesReceived      uint64    `json:"bytes_received"`
	RouteEntries       int       `json:"route_entries"`
	ActiveRouteEntries int       `json:"active_route_entries"`
}
