package sdk

import (
	"context"
	"errors"
	"reflect"
	"testing"

	coreconfig "github.com/piratecash/corsa/internal/core/config"
	"github.com/piratecash/corsa/internal/core/domain"
)

// TestNodeConfigAdvertisePortMapping covers the AdvertisePort plumbing from
// the public *uint16 SDK field through the (Config).internal() boundary into
// the validated *domain.PeerPort consumed by the internal config layer. The
// boundary is the single conversion point between the SDK's primitive optional
// type and the internal domain type, so it must be covered explicitly:
//
//   - nil → nil (operator did not configure the port; internal layer applies
//     EffectiveAdvertisePort fallback to DefaultPeerPort).
//   - valid 1..65535 → pointer to PeerPort(value).
//   - invalid (0; uint16 cannot represent >65535) → nil, matching the
//     CORSA_ADVERTISE_PORT operator-side fallback path.
//
// Without this test the SDK boundary could silently regress to "always nil"
// (the bug this case was created to prevent: an SDK app on a non-default port
// would advertise 64646 instead of its real listening port).
func TestNodeConfigAdvertisePortMapping(t *testing.T) {
	t.Parallel()

	valid := uint16(64648)
	zero := uint16(0)

	cases := []struct {
		name string
		in   *uint16
		want *domain.PeerPort
	}{
		{
			name: "nil_falls_back_to_internal_default",
			in:   nil,
			want: nil,
		},
		{
			name: "valid_64648_propagates_as_peer_port",
			in:   &valid,
			want: peerPortPtr(domain.PeerPort(64648)),
		},
		{
			name: "zero_collapses_to_nil_via_is_valid",
			in:   &zero,
			want: nil,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			cfg := DefaultConfig()
			cfg.Node.AdvertisePort = tc.in

			got := cfg.internal().Node.AdvertisePort

			switch {
			case tc.want == nil && got == nil:
				return
			case tc.want == nil && got != nil:
				t.Fatalf("AdvertisePort = %v, want nil", *got)
			case tc.want != nil && got == nil:
				t.Fatalf("AdvertisePort = nil, want %v", *tc.want)
			case *tc.want != *got:
				t.Fatalf("AdvertisePort = %v, want %v", *got, *tc.want)
			}
		})
	}
}

func peerPortPtr(p domain.PeerPort) *domain.PeerPort {
	return &p
}

// TestNodeConfigHoldDMUntilReachableMapping pins the SDK boundary for the
// reachability gate: the public *bool field maps into the internal bool with
// "nil means the default, which is ENABLED". Without this test the SDK path
// could silently regress to the bool zero value (false = legacy blind gossip),
// the exact bug this case was created to prevent — an embedded/SDK runtime
// running legacy behaviour despite the operator default being ON.
func TestNodeConfigHoldDMUntilReachableMapping(t *testing.T) {
	t.Parallel()

	tr := true
	fa := false

	cases := []struct {
		name string
		in   *bool
		want bool
	}{
		{name: "nil_defaults_to_enabled", in: nil, want: true},
		{name: "explicit_true_stays_enabled", in: &tr, want: true},
		{name: "explicit_false_is_kill_switch", in: &fa, want: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			cfg := DefaultConfig()
			cfg.Node.HoldDMUntilReachable = tc.in

			if got := cfg.internal().Node.HoldDMUntilReachable; got != tc.want {
				t.Fatalf("HoldDMUntilReachable = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestNodeConfigEnvelopeRetentionMapping pins the SDK boundary for the
// transit gossip-storm cure: the public *bool maps into the internal bool with
// "nil means the default, which is ENABLED". Guards against the SDK path
// silently shipping the bool zero value (false = legacy no-ceiling), which
// would leave embedded runtimes accepting/re-propagating aged transit DMs.
func TestNodeConfigEnvelopeRetentionMapping(t *testing.T) {
	t.Parallel()

	tr := true
	fa := false

	cases := []struct {
		name string
		in   *bool
		want bool
	}{
		{name: "nil_defaults_to_enabled", in: nil, want: true},
		{name: "explicit_true_stays_enabled", in: &tr, want: true},
		{name: "explicit_false_is_kill_switch", in: &fa, want: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			cfg := DefaultConfig()
			cfg.Node.EnvelopeRetentionEnabled = tc.in

			if got := cfg.internal().Node.EnvelopeRetentionEnabled; got != tc.want {
				t.Fatalf("EnvelopeRetentionEnabled = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestNodeConfigPoisonBatchMapping pins the SDK boundary for the batched
// poison-reverse knob: nil → default ENABLED, explicit false → kill-switch.
func TestNodeConfigPoisonBatchMapping(t *testing.T) {
	t.Parallel()

	tr := true
	fa := false

	cases := []struct {
		name string
		in   *bool
		want bool
	}{
		{name: "nil_defaults_to_enabled", in: nil, want: true},
		{name: "explicit_true_stays_enabled", in: &tr, want: true},
		{name: "explicit_false_is_kill_switch", in: &fa, want: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			cfg := DefaultConfig()
			cfg.Node.PoisonBatchEnabled = tc.in

			if got := cfg.internal().Node.PoisonBatchEnabled; got != tc.want {
				t.Fatalf("PoisonBatchEnabled = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestNodeConfigProbeBackoffMapping pins the SDK boundary for the probe
// back-off knob: nil → default ENABLED, explicit false → kill-switch.
func TestNodeConfigProbeBackoffMapping(t *testing.T) {
	t.Parallel()

	tr := true
	fa := false

	cases := []struct {
		name string
		in   *bool
		want bool
	}{
		{name: "nil_defaults_to_enabled", in: nil, want: true},
		{name: "explicit_true_stays_enabled", in: &tr, want: true},
		{name: "explicit_false_is_kill_switch", in: &fa, want: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			cfg := DefaultConfig()
			cfg.Node.ProbeBackoffEnabled = tc.in

			if got := cfg.internal().Node.ProbeBackoffEnabled; got != tc.want {
				t.Fatalf("ProbeBackoffEnabled = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestDeprecatedV2TLSFirstDoesNotChangeConfiguration(t *testing.T) {
	t.Parallel()
	cfg := DefaultConfig()
	want := cfg.internal().Node
	for _, setting := range []bool{true, false} {
		cfg.Node.V2TLSFirst = &setting
		if !reflect.DeepEqual(cfg.internal().Node, want) {
			t.Fatalf("deprecated V2TLSFirst=%v changed configuration", setting)
		}
	}
}

func TestProcessStandSDKPathsAndPrivatePeerOptInReachNodeConfig(t *testing.T) {
	cfg := DefaultConfig()
	path := "/stand/node/identity-intents.json"
	cfg.Node.IdentityIntentsPath = &path
	cfg.Node.AllowPrivatePeers = true
	actual := cfg.internal().Node
	if actual.IdentityIntentsPath != path || !actual.AllowPrivatePeers {
		t.Fatal("SDK process profile silently lost explicit node settings")
	}
	cfg.Node.IdentityIntentsPath = nil
	if cfg.internal().Node.IdentityIntentsPath != "" {
		t.Fatal("nil must preserve memory-only history")
	}
}
func TestExplicitBlankIdentityIntentsPathRefusesBeforeIdentityIO(t *testing.T) {
	for _, blank := range []string{"", " \t\n"} {
		cfg := DefaultConfig()
		cfg.Node.IdentityIntentsPath = &blank
		runtime, err := NewWithContext(context.Background(), cfg)
		if runtime != nil || !errors.Is(err, ErrInvalidIdentityIntentsPath) {
			t.Fatalf("explicit blank must refuse: %v", err)
		}
	}
}

func TestNodeConfigDatagramV1MappingKeepsDefaultOff(t *testing.T) {
	explicitOff := DefaultConfig()
	explicitOff.Node.EnableDatagramV1 = false
	explicitOn := DefaultConfig()
	explicitOn.Node.EnableDatagramV1 = true
	for _, tc := range []struct {
		name string
		cfg  Config
		want bool
	}{
		{"zero", Config{}, false},
		{"default", DefaultConfig(), false},
		{"explicit_off", explicitOff, false},
		{"explicit_on", explicitOn, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if normalized := normalizeConfig(tc.cfg); normalized.Node.EnableDatagramV1 != tc.want {
				t.Fatal("SDK datagram normalization changed explicit/default choice", normalized.Node.EnableDatagramV1, tc.want)
			}
			if got := tc.cfg.internal().Node.EnableDatagramV1; got != tc.want {
				t.Fatal("SDK datagram mapping changed explicit/default choice", got, tc.want)
			}
		})
	}
}

func TestDefaultConfigSpeaksTheBuildNetwork(t *testing.T) {
	t.Parallel()
	cfg := DefaultConfig()
	if cfg.App.Network != coreconfig.DefaultNetwork {
		t.Fatalf("sdk default network %q", cfg.App.Network)
	}
	for name, want := range map[string]string{
		"": coreconfig.DefaultNetwork, coreconfig.DefaultNetworkID: coreconfig.DefaultNetwork,
		coreconfig.DefaultNetwork: coreconfig.DefaultNetwork, "private-test": "private-test",
	} {
		cfg.App.Network = name
		if got := normalizeConfig(cfg).App.Network; got != want {
			t.Fatalf("sdk network %q normalized to %q, want %q", name, got, want)
		}
	}
}
