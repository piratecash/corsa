package node

import (
	"math"
	"sync"
	"time"
)

// tokenBucketPolicy is the shape every bucket of one tokenBucketSet shares.
type tokenBucketPolicy struct {
	// burst is how many tokens a full bucket holds; a fresh key starts full.
	burst float64
	// refillPerSecond is how many tokens an idle bucket regains per second.
	refillPerSecond float64
	// idleAge is how long a bucket may go unrefilled before sweepIdle drops
	// it. It sits in the policy, next to the numbers that decide how long a
	// refill takes, so no caller of the sweep chooses it; the set never
	// sweeps sooner than fullRefill whatever is declared here (see
	// newTokenBucketSet).
	idleAge time.Duration
}

// neverRefills is fullRefill's answer for a policy whose rate is not
// positive: such a bucket, once drained, never regains its burst, so no idle
// age makes dropping it budget-neutral and the set must never sweep it. It is
// the largest Duration, and sweepIdle measures idle time with Time.Sub, which
// saturates at exactly that value, so no idle time ever exceeds it.
const neverRefills = time.Duration(math.MaxInt64)

// fullRefill is how long a drained bucket takes to regain the whole burst,
// rounded up to the nanosecond so that a bucket idle for longer than it is
// full to the last fraction. A rate that is not positive is answered
// explicitly with neverRefills rather than by dividing by it: the quotient
// would be infinite or negative, and the Go conversion of an out-of-range
// float to a Duration is implementation-specific.
func (p tokenBucketPolicy) fullRefill() time.Duration {
	if p.refillPerSecond <= 0 {
		return neverRefills
	}
	return time.Duration(math.Ceil(p.burst / p.refillPerSecond * float64(time.Second)))
}

// tokenBucket is one key's allowance. Tokens are fractional so a bucket
// polled faster than its refill period still accumulates the time it is owed.
type tokenBucket struct {
	tokens     float64
	lastRefill time.Time
}

// tokenBucketSet is a keyed set of token buckets that refill and age by an
// injected clock. relayRateLimiter, announceRateLimiter and commandRateLimiter
// each own one and add only what is specific to them (key type, sizing, exempt
// keys, when to forget a key, how long an idle bucket is kept).
//
// It is not the package's only token bucket. These need what tokenBucketSet
// does not offer, so they keep their own buckets:
//   - contactVerifyRegistry: a capped registry that drops a bucket only once
//     it is full again, and whose overflow shares one tail bucket;
//   - peerSessionAdmission: one per session; a byte, a frame and a push-byte
//     budget refilled in one step that also decays a violation ledger,
//     admitting while non-empty and going into debt;
//   - dialPacer: one unkeyed bucket of whole tokens that may start empty and
//     answers how long to wait;
//   - cappedTokenBuckets (below): a capped set owned by a component that
//     charges it together with a second bucket under its own mutex, so it
//     has no lock and no clock of its own (layerRejections,
//     layerKeyExchange).
//
// datagram.PeerAdmission (internal/core/datagram/admission.go) is the same
// kind of structure outside this package: several buckets per key, bytes and
// frames charged together, and a capped map that evicts idle, fully refilled
// entries first.
//
// mu is a leaf: nothing is called under it except the clock, which is a pure
// time source and never re-enters the caller.
type tokenBucketSet[K comparable] struct {
	mu      sync.Mutex
	buckets map[K]*tokenBucket
	// policy, sweepAfter and clock are set once in newTokenBucketSet and
	// never written again, which is why they need no protection from mu.
	policy tokenBucketPolicy
	// sweepAfter is the idle age sweepIdle evicts past: the policy's idleAge,
	// raised to fullRefill when declared shorter; neverRefills means the set
	// never evicts.
	sweepAfter time.Duration
	clock      func() time.Time
}

// newTokenBucketSet builds an empty set. Production passes time.Now; a nil
// clock falls back to it, the same as the package's other clock-driven
// structures, so a missing argument cannot turn into a nil-func call on a
// receive path.
//
// The sweep horizon is fixed here, once for every limiter on the set: a policy
// whose idleAge is shorter than a full refill is swept only after fullRefill
// (never, for a policy that does not refill), because an earlier sweep would
// hand a still-draining key a full bucket.
func newTokenBucketSet[K comparable](policy tokenBucketPolicy, clock func() time.Time) *tokenBucketSet[K] {
	if clock == nil {
		clock = time.Now
	}
	return &tokenBucketSet[K]{
		buckets:    make(map[K]*tokenBucket),
		policy:     policy,
		sweepAfter: max(policy.idleAge, policy.fullRefill()),
		clock:      clock,
	}
}

// take refills key's bucket up to now and spends cost tokens from it.
//
// The reservation is all-or-nothing: when the bucket holds fewer than cost
// tokens nothing is spent, so a sender cannot drip-drain a bucket with
// requests that never fit. A refused call still refills and restamps the
// bucket, so the fraction it earned is carried to the next call and a bucket
// that keeps being refused never counts as idle for sweepIdle.
//
// A cost below 1 is charged as 1. The clamp lives here rather than in each
// limiter because the invariant it protects belongs to the bucket: a take
// never mints tokens. Without it a cost of 0 would pass for free forever and
// a negative cost would raise the balance above the burst.
func (s *tokenBucketSet[K]) take(key K, cost int) bool {
	if cost < 1 {
		cost = 1
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.clock()
	bucket := s.bucketLocked(key, now)
	bucket.refill(s.policy, now)
	if bucket.tokens < float64(cost) {
		return false
	}
	bucket.tokens -= float64(cost)
	return true
}

// forget drops key's bucket, so the next take for it starts from a full one.
func (s *tokenBucketSet[K]) forget(key K) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.buckets, key)
}

// sweepIdle drops every bucket not refilled for longer than sweepAfter. A
// bucket idle for exactly sweepAfter is kept.
//
// Dropping such a bucket changes no budget: sweepAfter is never shorter than
// fullRefill, so the bucket had regained the whole burst, which is exactly
// what the key's next take gets from a fresh one.
//
// The idle time is measured with Sub rather than by comparing lastRefill with
// now minus sweepAfter: Sub saturates at the largest Duration, so a set whose
// sweepAfter is neverRefills keeps its buckets however long they sit, where a
// cutoff computed by subtraction would start evicting after the ~292 years a
// Duration spans. A clock stepped back gives a negative idle time and keeps
// the bucket.
func (s *tokenBucketSet[K]) sweepIdle() {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.clock()
	for key, bucket := range s.buckets {
		if now.Sub(bucket.lastRefill) > s.sweepAfter {
			delete(s.buckets, key)
		}
	}
}

// bucketLocked returns key's bucket, creating a full one stamped now on first
// use. Caller holds s.mu.
func (s *tokenBucketSet[K]) bucketLocked(key K, now time.Time) *tokenBucket {
	bucket, ok := s.buckets[key]
	if !ok {
		bucket = &tokenBucket{tokens: s.policy.burst, lastRefill: now}
		s.buckets[key] = bucket
	}
	return bucket
}

// refill credits the time since the last refill, capped at the burst.
func (b *tokenBucket) refill(policy tokenBucketPolicy, now time.Time) {
	elapsed := now.Sub(b.lastRefill).Seconds()
	b.tokens += elapsed * policy.refillPerSecond
	if b.tokens > policy.burst {
		b.tokens = policy.burst
	}
	b.lastRefill = now
}

// cappedTokenBuckets is a keyed set of buckets of one policy whose size is
// bounded: a full set first forgets the buckets that have refilled
// completely — forgetting them changes no budget, because a new bucket
// starts full too — and refuses a new key when none has. Refusing, rather
// than evicting a bucket that still owes tokens, is what keeps a flood of
// new keys from handing a drained key its burst back.
//
// It is not synchronised: the component that owns it holds its own mutex
// around every call, and the clock reading is that component's too.
type cappedTokenBuckets[K comparable] struct {
	buckets map[K]*tokenBucket
	policy  tokenBucketPolicy
	limit   int
}

func newCappedTokenBuckets[K comparable](policy tokenBucketPolicy, limit int) cappedTokenBuckets[K] {
	return cappedTokenBuckets[K]{buckets: make(map[K]*tokenBucket), policy: policy, limit: limit}
}

// bucket returns key's bucket refilled up to now, creating a full one; false
// when the set is full and no bucket in it has refilled completely.
func (c *cappedTokenBuckets[K]) bucket(key K, now time.Time) (*tokenBucket, bool) {
	if bucket, ok := c.buckets[key]; ok {
		bucket.refill(c.policy, now)
		return bucket, true
	}
	if len(c.buckets) >= c.limit {
		for known, bucket := range c.buckets {
			bucket.refill(c.policy, now)
			if bucket.tokens >= c.policy.burst {
				delete(c.buckets, known)
			}
		}
		if len(c.buckets) >= c.limit {
			return nil, false
		}
	}
	bucket := &tokenBucket{tokens: c.policy.burst, lastRefill: now}
	c.buckets[key] = bucket
	return bucket, true
}

// len reports how many buckets the set holds.
func (c *cappedTokenBuckets[K]) len() int { return len(c.buckets) }
