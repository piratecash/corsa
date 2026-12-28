package desktop

import (
	"errors"
	"slices"
	"testing"
	"time"
)

func TestDesktopShutdownWithoutWindow(t *testing.T) {
	for _, fail := range []string{"none", "rpc", "node", "router", "client"} {
		t.Run(fail, func(t *testing.T) {
			var got []string
			join := func(name string) func(time.Duration) bool {
				return func(time.Duration) bool { got = append(got, name); return fail != name }
			}
			shutdown := desktopShutdown{
				stopRPC: func(time.Duration) error {
					got = append(got, "rpc")
					if fail == "rpc" {
						return errors.New("busy")
					}
					return nil
				},
				drainSends: join("sends"), stopLoops: join("loops"),
				cancel:      func() { got = append(got, "cancel") },
				waitNode:    join("node"),
				stopBus:     func() { got = append(got, "bus") },
				drainRouter: join("router"), closeClient: join("client"),
				closeDB: func() error { got = append(got, "db"); return nil },
			}
			shutdown.run()
			shutdown.run()
			want := []string{"rpc", "sends", "loops", "cancel", "node", "bus", "router", "client", "db"}
			switch fail {
			case "rpc", "node":
				want = want[:5]
			case "router":
				want = want[:7]
			case "client":
				want = want[:8]
			}
			if !slices.Equal(got, want) {
				t.Fatalf("shutdown order %v, want %v", got, want)
			}
		})
	}
}
