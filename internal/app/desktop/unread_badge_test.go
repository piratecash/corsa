package desktop

import (
	"slices"
	"testing"
)

func TestUnreadBadgePublishesChangesAndClears(t *testing.T) {
	var counts []int
	badge := unreadBadge{apply: func(count int) error {
		counts = append(counts, count)
		return nil
	}}
	for _, count := range []int{0, 0, 19, 19, 2, 0, 0} {
		badge.update(count)
	}
	if !slices.Equal(counts, []int{0, 19, 2, 0}) {
		t.Fatalf("published counts = %v", counts)
	}
}
