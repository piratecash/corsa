package service

import (
	"context"

	"github.com/piratecash/corsa/internal/core/domain"
)

// ContactLayerRequirements is the store of contact layer requirements the
// service owns: one durable state per (network, own identity, contact,
// layer kind). The service is its only writer and the single source of
// truth for it; the node keeps none of it. internal/core/layerrequirement
// implements it on the shared state database.
type ContactLayerRequirements interface {
	// Load returns the stored state of key, or the state of a key nothing
	// is known about when none is stored.
	Load(ctx context.Context, key domain.ContactLayerRequirementKey) (domain.ContactLayerRequirement, error)
	// Update applies change to the stored state of key and stores the
	// result in one transaction. An error from change stores nothing.
	Update(ctx context.Context, key domain.ContactLayerRequirementKey, change domain.ContactLayerRequirementChange) (domain.ContactLayerRequirement, error)
}
