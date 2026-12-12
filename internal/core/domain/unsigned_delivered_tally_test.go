package domain

import (
	"testing"
	"time"
)

func TestUnsignedDeliveredTallyCountsAtMostOncePerInterval(t *testing.T) {
	start := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	tally := NewUnsignedDeliveredTally()
	if tally.Count() != 0 || tally.First().Valid() || tally.Last().Valid() {
		t.Fatalf("a new tally carries %d / %v / %v", tally.Count(), tally.First(), tally.Last())
	}

	var counted bool
	tally, counted = tally.Record(start)
	if !counted || tally.Count() != 1 || !tally.First().Equal(TimeOf(start)) || !tally.Last().Equal(TimeOf(start)) {
		t.Fatalf("first receipt: counted=%v %d %v %v", counted, tally.Count(), tally.First(), tally.Last())
	}

	// One receipt multiplied by the transit does not speed the limit up.
	for _, offset := range []time.Duration{0, time.Second, 9*time.Minute + 59*time.Second} {
		next, counted := tally.Record(start.Add(offset))
		if counted || next != tally {
			t.Fatalf("receipt %v after the previous one was counted", offset)
		}
	}
	// A clock that went back counts nothing either.
	if _, counted := tally.Record(start.Add(-time.Hour)); counted {
		t.Fatal("a receipt before the previous one was counted")
	}

	tally, counted = tally.Record(start.Add(UnsignedDeliveredMinInterval))
	if !counted || tally.Count() != 2 || !tally.First().Equal(TimeOf(start)) || !tally.Last().Equal(TimeOf(start.Add(10*time.Minute))) {
		t.Fatalf("second receipt: counted=%v %d %v %v", counted, tally.Count(), tally.First(), tally.Last())
	}
}

func TestUnsignedDeliveredTallyLimitNeedsCountAndAge(t *testing.T) {
	start := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	tally := NewUnsignedDeliveredTally()
	for i := 0; i < 3; i++ {
		tally, _ = tally.Record(start.Add(time.Duration(i) * UnsignedDeliveredMinInterval))
	}
	if tally.Count() != 3 {
		t.Fatalf("count = %d", tally.Count())
	}
	if tally.LimitReached(start.Add(24*time.Hour - time.Nanosecond)) {
		t.Fatal("limit reached before 24 hours since the first receipt")
	}
	if !tally.LimitReached(start.Add(UnsignedDeliveredLimitAge)) {
		t.Fatal("limit not reached at 24 hours with three receipts")
	}

	two := NewUnsignedDeliveredTally()
	two, _ = two.Record(start)
	two, _ = two.Record(start.Add(time.Hour))
	if two.LimitReached(start.Add(30 * 24 * time.Hour)) {
		t.Fatal("two receipts reached the limit")
	}
	if NewUnsignedDeliveredTally().LimitReached(start.Add(30 * 24 * time.Hour)) {
		t.Fatal("an empty tally reached the limit: a recipient that never answered keeps waiting")
	}
}

func TestRestoredUnsignedDeliveredTallyIsValidated(t *testing.T) {
	at := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	if _, err := RestoreUnsignedDeliveredTally(0, at, at); err == nil {
		t.Fatal("a restored tally with no receipt was accepted")
	}
	if _, err := RestoreUnsignedDeliveredTally(2, at.Add(time.Minute), at); err == nil {
		t.Fatal("a restored tally whose last receipt precedes its first was accepted")
	}
	tally, err := RestoreUnsignedDeliveredTally(2, at, at.Add(time.Hour))
	if err != nil || tally.Count() != 2 || !tally.First().Equal(TimeOf(at)) || !tally.Last().Equal(TimeOf(at.Add(time.Hour))) {
		t.Fatalf("restored tally = %v, %v", tally, err)
	}
}
