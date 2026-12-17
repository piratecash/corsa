package sessionv2

import (
	"errors"
	"testing"
)

func TestTheModeFollowsTheVersionConstants(t *testing.T) {
	if got, err := ModeFor(32, 32); err != nil || got != ModeV2Only {
		t.Errorf("ModeFor(32, 32) = %v, %v; want TLS only", got, err)
	}
	if _, err := ModeFor(32, 33); !errors.Is(err, ErrVersionOrder) {
		t.Errorf("a minimum above the protocol = %v, want ErrVersionOrder", err)
	}
}
