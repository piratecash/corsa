package domain

// OwnSendNote is what the send of one of the author's own direct messages
// recorded about its protection, besides the protection itself: why it went
// without the post-quantum layer, and whether it went under a pinned key
// some record of the contact disputed. The state that decided either moves
// on, so it is stored with the message and shown from there.
//
// The zero value notes nothing: a message sealed under the layer without a
// key conflict, or one whose send recorded no note.
type OwnSendNote struct {
	// WithoutLayer is why the message was sealed classic; absent for a
	// message sealed under the layer, or a classic one whose reason was not
	// recorded.
	WithoutLayer Optional[ClassicSendReason]
	// KeyConflict marks a message sealed under the pinned key of a contact
	// another record named a different key for. The message is protected by
	// the earlier, verified key; the mark says somebody presented another.
	KeyConflict bool
}

// Empty reports whether the note says nothing.
func (n OwnSendNote) Empty() bool {
	return !n.WithoutLayer.Present() && !n.KeyConflict
}

// OwnMessageNote is what the author's own message stores about its
// protection for the author to be shown: the send's note, and the reason a
// message settled undeliverable was settled for. The zero value notes
// nothing — a message that is not the author's, or one with nothing to say.
type OwnMessageNote struct {
	Send OwnSendNote
	// Undeliverable is present for a message settled undeliverable that
	// stores its reason.
	Undeliverable Optional[UndeliverableReason]
}
