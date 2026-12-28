// Package ebus provides an in-process, topic-based, async event bus.
//
// Design:
//   - Topic-based pub/sub: publishers emit events by topic string,
//     subscribers register typed handlers for specific topics.
//   - Async by default: each async subscriber gets a dedicated goroutine
//     with a bounded inbox (default 64 slots). Publishers never block —
//     if the inbox is full the event is dropped and a warning is logged.
//   - Sync mode: handlers can opt in to WithSync() to run inline in the
//     publisher's goroutine (no inbox, no goroutine overhead).
//   - No global state: Bus instances are created via New() and passed
//     through constructors (dependency injection).
//
// Concurrency safety:
//   - Each subscription serializes admission with removal. A publisher
//     holding an old snapshot cannot send to a retired inbox.
//   - Handlers run outside both locks and can unsubscribe themselves.
//
// Usage:
//
//	bus := ebus.New()
//	id := bus.Subscribe("peer.connected", func(addr string, identity string) { ... })
//	bus.Publish("peer.connected", addr, identity)
//	bus.Unsubscribe(id) // removes the handler
//	bus.Shutdown()       // waits for in-flight handlers to finish
package ebus

import (
	"reflect"
	"slices"
	"sync"

	"github.com/rs/zerolog/log"
)

// defaultInboxSize is the per-subscriber event buffer for async handlers.
// When the buffer is full, Publish drops the event (log warning) instead of
// blocking the publisher. 64 is large enough to absorb short bursts of
// peer-health / aggregate-status events without shedding under normal load.
const defaultInboxSize = 64

// SubscriptionID uniquely identifies a subscription for later removal.
type SubscriptionID uint64

// Bus is a topic-based async event bus. Zero value is not usable; create
// instances with New().
type Bus struct {
	mu     sync.RWMutex
	subs   map[string][]*subscriber
	wg     sync.WaitGroup
	nextID uint64
	closed bool // guarded by mu, terminal after Shutdown
}

type subscriber struct {
	id    SubscriptionID
	fn    reflect.Value
	inbox chan []reflect.Value // immutable, nil for synchronous handlers

	mu      sync.Mutex
	retired bool
}

type admission uint8

const (
	accepted admission = iota
	inboxFull
	retired
)

// Snapshots share this subscriber. Hold its lock only for admission, never
// across logging or a callback (which may itself publish or unsubscribe).
func (s *subscriber) admit(args []reflect.Value) admission {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.retired {
		return retired
	}
	if s.inbox == nil {
		return accepted
	}
	select {
	case s.inbox <- args:
		return accepted
	default:
		return inboxFull
	}
}

// Called once under Bus.mu when removing the subscription. Any send that
// won admission has completed before close, so the worker can drain to EOF.
func (s *subscriber) retire() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.retired = true
	if s.inbox != nil {
		close(s.inbox)
	}
}

// New creates a ready-to-use Bus.
func New() *Bus {
	return &Bus{
		subs: make(map[string][]*subscriber),
	}
}

// Subscribe registers a handler for the given topic. The handler function
// signature must match the arguments passed to Publish for the same topic.
//
// By default, handlers run asynchronously via a dedicated drainer goroutine
// with a bounded inbox. Use WithSync() to run the handler synchronously in
// the publisher's goroutine.
//
// Returns a SubscriptionID that can be passed to Unsubscribe to remove the
// handler. Once shutdown starts, registration returns zero.
func (b *Bus) Subscribe(topic string, handler interface{}, opts ...SubOption) SubscriptionID {
	if b == nil {
		return 0
	}
	fn := reflect.ValueOf(handler)
	if fn.Kind() != reflect.Func {
		panic("ebus: handler must be a function")
	}

	var opt subOptions
	for _, o := range opts {
		o(&opt)
	}

	// Admission, worker accounting and registration must be indivisible
	// with respect to Shutdown's traversal and subsequent Wait.
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return 0
	}
	b.nextID++
	id := SubscriptionID(b.nextID)
	s := &subscriber{id: id, fn: fn}

	if !opt.sync {
		s.inbox = make(chan []reflect.Value, defaultInboxSize)
		b.wg.Add(1)
		go b.drainLoop(topic, s)
	}

	b.subs[topic] = append(b.subs[topic], s)

	return id
}

func (b *Bus) drainLoop(topic string, s *subscriber) {
	defer b.wg.Done()
	for args := range s.inbox {
		b.safeCall(topic, s.fn, args)
	}
}

// Unsubscribe removes the handler identified by the given SubscriptionID.
// Already admitted calls may finish after removal. Unsubscribe never waits
// for handlers, so a handler may safely remove itself.
// Safe to call with an ID that was already removed or zero — it is a no-op.
func (b *Bus) Unsubscribe(id SubscriptionID) {
	if b == nil || id == 0 {
		return
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	for topic, subs := range b.subs {
		for i, s := range subs {
			if s.id == id {
				if len(subs) == 1 {
					delete(b.subs, topic)
				} else {
					// Delete also clears the handler and channels in the vacated slot.
					b.subs[topic] = slices.Delete(subs, i, i+1)
				}
				s.retire()
				return
			}
		}
	}
}

// UnsubscribeAll removes all handlers identified by the given IDs in one pass.
// Efficient for components that register many handlers and tear them all down
// at once (e.g. ConsoleWindow on close).
func (b *Bus) UnsubscribeAll(ids []SubscriptionID) {
	if b == nil || len(ids) == 0 {
		return
	}

	remove := make(map[SubscriptionID]struct{}, len(ids))
	for _, id := range ids {
		if id != 0 {
			remove[id] = struct{}{}
		}
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	for topic, subs := range b.subs {
		filtered := subs[:0]
		for _, s := range subs {
			if _, ok := remove[s.id]; ok {
				s.retire()
			} else {
				filtered = append(filtered, s)
			}
		}
		if len(filtered) == 0 {
			delete(b.subs, topic)
		} else {
			clear(subs[len(filtered):])
			b.subs[topic] = filtered
		}
	}
}

// Publish sends an event to all subscribers of the given topic. Arguments
// are passed positionally to the handler function via reflection.
//
// Async subscribers receive the event via their bounded inbox channel.
// If the inbox is full the event is dropped and a warning is logged —
// this prevents slow consumers from causing unbounded goroutine growth.
//
// Sync handlers run inline before Publish returns.
//
// Publish never panics on subscriber errors — they are logged and skipped.
func (b *Bus) Publish(topic string, args ...interface{}) {
	b.PublishReporting(topic, args...)
}

// PublishReporting is Publish with the outcome returned instead of only
// logged: delivered counts the subscribers that took the event, dropped
// counts full inboxes and subscriptions removed after the snapshot but
// before admission. A publisher relying on delivery can retry either loss.
//
// Almost every publisher is right to ignore this — the bus is for
// notifications, and a dropped notification is a subscriber that will
// catch up by other means. It exists for the few facts a subscriber can
// learn ONLY from the event, where a silent drop is a state that never
// gets corrected: the queued → sent transition is one, since nothing else
// tells the sender their message left the machine.
//
// A zero-subscriber topic reports neither: there was nobody to deliver to
// and nothing was lost.
func (b *Bus) PublishReporting(topic string, args ...interface{}) (delivered, dropped int) {
	if b == nil {
		return 0, 0
	}
	b.mu.RLock()
	handlers := slices.Clone(b.subs[topic])
	b.mu.RUnlock()

	if len(handlers) == 0 {
		return 0, 0
	}

	callArgs := make([]reflect.Value, len(args))
	for i, a := range args {
		callArgs[i] = reflect.ValueOf(a)
	}

	for _, s := range handlers {
		switch s.admit(callArgs) {
		case accepted:
			if s.inbox == nil {
				b.safeCall(topic, s.fn, callArgs)
			}
			delivered++
		case retired:
			dropped++
		case inboxFull:
			dropped++
			log.Warn().
				Str("topic", topic).
				Uint64("sub_id", uint64(s.id)).
				Msg("ebus: subscriber inbox full, event dropped")
		}
	}
	return delivered, dropped
}

// Shutdown signals all async subscriber drainers to stop and blocks until
// they finish processing all buffered events. Every event that Publish
// successfully placed into an inbox will be delivered before Shutdown returns.
// Sync calls already admitted finish on their publisher's goroutine.
// An async handler must use Unsubscribe to stop itself, since Shutdown
// waits for that handler to return.
func (b *Bus) Shutdown() {
	if b == nil {
		return
	}

	b.mu.Lock()
	b.closed = true
	for topic, subs := range b.subs {
		for _, s := range subs {
			s.retire()
		}
		delete(b.subs, topic)
	}
	b.mu.Unlock()

	b.wg.Wait()
}

// safeCall invokes the handler with panic recovery so a broken subscriber
// does not crash the publisher or the entire process.
func (b *Bus) safeCall(topic string, fn reflect.Value, args []reflect.Value) {
	defer func() {
		if r := recover(); r != nil {
			log.Error().
				Str("topic", topic).
				Interface("panic", r).
				Msg("ebus: handler panicked")
		}
	}()
	fn.Call(args)
}
