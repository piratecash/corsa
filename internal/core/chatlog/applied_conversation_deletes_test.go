package chatlog

import (
	"errors"
	"testing"

	"github.com/piratecash/corsa/internal/core/domain"
)

func TestConversationDeleteClaimRollsBackWithWipe(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	store := newIntentStore(t)
	peer := domain.PeerIdentityFromWire(intentPeer)
	const request = "first-wipe"
	appendOutgoing(t, store, string(intentMsgID), "")
	scope, err := store.ConversationCandidateIDs(ctx, peer)
	if err != nil || len(scope.Refs) != 1 {
		t.Fatalf("scope: %+v, %v", scope, err)
	}

	// Force failure after the token insert and the first row deletion.
	broken := ConversationWipeScope{Refs: []domain.MessageRef{scope.Refs[0], {Topic: "foreign"}}}
	if _, err := store.DeleteConversationForPeerRequest(ctx, peer, broken, request); err == nil {
		t.Fatal("foreign reference accepted")
	}
	if applied, err := store.HasAppliedConversationDelete(ctx, peer, request); err != nil || applied {
		t.Fatalf("claim after rollback: %v, %v", applied, err)
	}
	if wiped, err := store.DeleteConversationForPeerRequest(ctx, peer, scope, request); err != nil || len(wiped.Removed) != 1 {
		t.Fatalf("retry after rollback: %+v, %v", wiped, err)
	}
	if _, found, err := store.ConversationDeleteIntentForPeer(ctx, peer); err != nil || found {
		t.Fatalf("unexpected outgoing intent: %v, %v", found, err)
	}

	// Simulate a second writer which already prepared a snapshot and cannot
	// rely on the preflight check. The constraint itself must stop the wipe.
	appendOutgoing(t, store, string(intentMsgB), "")
	scope, err = store.ConversationCandidateIDs(ctx, peer)
	if err != nil || len(scope.Refs) != 1 {
		t.Fatalf("new scope: %+v, %v", scope, err)
	}
	if _, err := store.DeleteConversationForPeerRequest(ctx, peer, scope, request); !errors.Is(err, ErrConversationDeleteAlreadyApplied) {
		t.Fatalf("duplicate wipe: %v", err)
	}
	if wiped, err := store.DeleteConversationForPeerRequest(ctx, peer, scope, "second-wipe"); err != nil || len(wiped.Removed) != 1 || wiped.Removed[0] != intentMsgB {
		t.Fatalf("fresh request should remove the new row: %+v, %v", wiped, err)
	}
	if applied, err := store.HasAppliedConversationDelete(ctx, peer, request); err != nil || !applied {
		t.Fatalf("older claim lost after new request: %v, %v", applied, err)
	}
}

func TestConversationDeleteClaimForEmptyThreadIsPairBound(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	store := newIntentStore(t)
	peer := domain.PeerIdentityFromWire(intentPeer)
	other := domain.PeerIdentityFromWire("5555555555555555555555555555555555555555")
	const request = "empty-thread"
	if _, err := store.DeleteConversationForPeerRequest(ctx, peer, ConversationWipeScope{}, request); err != nil {
		t.Fatal(err)
	}
	if applied, err := store.HasAppliedConversationDelete(ctx, peer, request); err != nil || !applied {
		t.Fatalf("missing empty-thread claim: %v, %v", applied, err)
	}
	if applied, err := store.HasAppliedConversationDelete(ctx, other, request); err != nil || applied {
		t.Fatalf("claim crossed senders: %v, %v", applied, err)
	}
	if applied, err := NewStore(store.db, other).HasAppliedConversationDelete(ctx, peer, request); err != nil || applied {
		t.Fatalf("claim crossed recipients: %v, %v", applied, err)
	}
}
