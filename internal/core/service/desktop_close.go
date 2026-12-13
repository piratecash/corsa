package service

import "time"

// Close stops the client's own background work and waits for it, bounded by
// timeout: the resolutions of contacts' layers its protection gate started
// (dm_protection_lookups.go). Each outlives the send that started it and
// writes its answer to the state database, so the composition root calls
// Close once every send has drained — the RPC server, the SDK operations and
// the router — and before it releases the database. A send that still
// arrives after Close is held rather than resolved. Reports whether
// everything ended; on false a resolution may still be writing and the
// database must stay open.
//
// The database, the node and the router belong to the composition root:
// Close releases none of them. Calling it again waits again.
func (c *DesktopClient) Close(timeout time.Duration) bool {
	if c == nil || c.dm == nil || c.dm.protection == nil {
		return true
	}
	return c.dm.protection.stop(timeout)
}
