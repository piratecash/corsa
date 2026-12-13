package service

import (
	"github.com/piratecash/corsa/internal/core/domain"
)

// desktop_file_awaiting.go is the client's reach into the node's file
// manager for a file announce held for its recipient's post-quantum key:
// the mapping waits with the message, and leaves, or is dropped, with it.

// ActivateAwaitingSendRef moves the mapping of a held announce that has
// left into announced.
func (c *DesktopClient) ActivateAwaitingSendRef(ref domain.MessageRef) error {
	if c.localNode == nil {
		return errNoLocalNode
	}
	return c.localNode.ActivateAwaitingSendRef(ref)
}

// AwaitingSendReady reports whether the announce held under ref may leave.
func (c *DesktopClient) AwaitingSendReady(ref domain.MessageRef) bool {
	return c.localNode != nil && c.localNode.AwaitingSendReady(ref)
}

// RestoredAwaitingSendRefs lists the held announces read back at startup.
func (c *DesktopClient) RestoredAwaitingSendRefs() []domain.MessageRef {
	if c.localNode == nil {
		return nil
	}
	return c.localNode.RestoredAwaitingSendRefs()
}
