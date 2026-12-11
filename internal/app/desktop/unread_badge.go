package desktop

import (
	"time"

	"github.com/rs/zerolog/log"
)

// Each native view gets a fresh badge. Only the polling goroutine publishes
// counts, in order, even while the window has stopped receiving frames.
type unreadBadge struct {
	apply      func(int) error
	applied    bool
	last       int
	retryAfter time.Time
}

func (b *unreadBadge) update(count int) {
	if b.apply == nil || (b.applied && count == b.last) || time.Now().Before(b.retryAfter) {
		return
	}
	if err := b.apply(count); err != nil {
		if b.retryAfter.IsZero() {
			log.Warn().Err(err).Msg("could not update application badge")
		}
		b.applied = false
		b.retryAfter = time.Now().Add(5 * time.Second)
		return
	}
	b.applied = true
	b.last = count
	b.retryAfter = time.Time{}
}
