package node

import (
	"context"
	"errors"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/config"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/findnode"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/protocol"
)

// Actual durable compatibility inputs, never KnownEmpty or a positive class DTO.
// The old owner is a store-only fixture; no ACK/proof/session is carried into
// the Service built below. Its files preflight explicitly qualifies the backend.
func readyUnknownInputs(t *testing.T, kind string) (config.Node, *identity.Identity, *ninFixtureClock, secureSessionFile) {
	t.Helper()
	cfg, id := readyTestInputs(t)
	cfg.EnableDatagramV1 = true
	cfg.ListenerSet, cfg.ListenerEnabled = true, true
	clock := new(ninFixtureClock)
	seed := ninOpenFixture(t, cfg.SecureSessionStorePath, clock)
	files := ninFilesFixture(t, seed)
	var before secureSessionFile
	switch kind {
	case "fresh":
		if _, err := os.Stat(cfg.SecureSessionStorePath); !errors.Is(err, os.ErrNotExist) {
			t.Fatal("fresh profile was not genuinely absent", err)
		}
	case "format2":
		if err := seed.noteProvenInbound(domain.PeerIdentity{71}); err != nil {
			t.Fatal(err)
		}
		before = ninReadFileFixture(t, seed)
		if before.Format != 2 || before.InboundQuota != nil {
			t.Fatal("input is not the actual ordinary format2 writer")
		}
	case "format3":
		if result, err := seed.installUnknownInboundPinJournal(t.Context(), files); err != nil || result.state != ninInstallReady {
			t.Fatal("original Unknown fixture install", result.state, err)
		}
		clock.advance(6 * time.Hour)
		if result, err := seed.installUnknownInboundPinJournal(t.Context(), files); err != nil || result.created {
			t.Fatal("original progress confirmation", result.state, err)
		}
		before = ninReadFileFixture(t, seed)
		if before.Format != 3 || before.InboundQuota == nil || before.InboundQuota.tick != uint64(6*time.Hour) {
			t.Fatal("input did not retain actual unknown observed history")
		}
	default:
		t.Fatal("unknown fixture input")
	}
	return cfg, id, clock, before
}

func TestOwnedReadyUnknownInboundStartupComposition(t *testing.T) {
	for _, kind := range []string{"fresh", "format2", "format3"} {
		t.Run(kind, func(t *testing.T) {
			cfg, id, _, before := readyUnknownInputs(t, kind)
			s, err := newFindNodeReadyFullResponderCandidateService(cfg, id, nil)
			if err != nil || s == nil {
				t.Fatal("closed production-shaped Unknown Ready refused", err)
			}
			n2OwnedServiceCleanup(t, s)
			store := s.localContactPinStore()
			if s.localFindNodeRole != findNodeRoleResponder || !reflect.DeepEqual(s.cfg, cfg) || s.identity != id || s.inboundPins == nil || s.inboundPins.service != s || s.inboundPins.store != store || !s.bridgeCapture.consumer.IsRuntime() || s.degree.profile.MaxActive != 512 || s.bridgeCapture.priority.MaxMembers != 512 || s.bridgeCapture.priority.MaxRegistryVisits != 1024 {
				t.Fatal("original role/config/Ready/store/profile binding lost")
			}
			if s.r2OwnDMOwner != nil || s.k3Registered != nil || s.identityResolver.recordAdmission != nil || s.bridgeCapture.localLoop.signingGate != nil {
				t.Fatal("N-in composition activated another deferred feature or observer")
			}
			if _, err := s.captureOwnedFindNodeCut(t.Context()); err != nil {
				t.Fatal("returned constructor was not original checked Runtime Ready", err)
			}
			store.mu.Lock()
			journal := store.ninJournal
			valid := store.ninFormat3 && journal != nil && journal.strictConfirmed() && journal.phase == ninUnknown && store.inboundAllocations == 0 && store.inboundConfirmed == 0
			store.mu.Unlock()
			if !valid {
				t.Fatal("journal not strictly installed or falsely earned N-in")
			}
			after := ninReadFileFixture(t, store)
			if after.Format != 3 || after.InboundQuota == nil || after.InboundQuota.phase != ninUnknown {
				t.Fatal("strict original format3 bytes absent")
			}
			if kind == "format3" {
				if after.InboundQuota.domain != before.InboundQuota.domain || after.InboundQuota.tick < before.InboundQuota.tick || after.InboundQuota.generation < before.InboundQuota.generation || !reflect.DeepEqual(after.InboundQuota.rows, before.InboundQuota.rows) {
					t.Fatal("reload reset domain/history")
				}
			} else if after.InboundQuota.tick >= uint64(24*time.Hour) || after.InboundQuota.generation < 1 || len(after.InboundQuota.rows) != 1 || after.InboundQuota.rows[0].count != 0 {
				t.Fatal("fresh/format2 startup invented history")
			}
			if kind == "format2" {
				after.Format, after.InboundQuota = before.Format, nil
				if !reflect.DeepEqual(after, before) {
					t.Fatal("migration lost an ordinary pin/protection field")
				}
			}
		})
	}
}

func TestOwnedReadyUnknownInboundOptionsDefaultsAndOriginalFailure(t *testing.T) {
	t.Run("ensure-without-loaded", func(t *testing.T) {
		cfg, id := readyTestInputs(t)
		r := readyTestPrepare(t, cfg, id)
		s, err := r.buildWithOptions(cfg, id, nil, productionDatagramConstructor{}, findNodeReadyOptions{ensureUnknownInbound: true})
		if s != nil || !errors.Is(err, findnode.ErrInvalid) || r.service != nil || r.finalized {
			t.Fatal("invalid construction selection had effects", err)
		}
	})
	t.Run("ordinary-and-old-ready", func(t *testing.T) {
		cfg, id := readyTestInputs(t)
		ordinary := NewService(cfg, id, nil)
		n2OwnedServiceCleanup(t, ordinary)
		r := readyTestPrepare(t, cfg, id)
		s, err := r.build(cfg, id, nil, productionDatagramConstructor{})
		if err != nil || ordinary.inboundPins != nil || s.inboundPins != nil || ordinary.localFindNodeRole != findNodeRoleOff || s.localFindNodeRole != r.originalLocalRole || ordinary.localContactPinStore().ninFormat3 || s.localContactPinStore().ninFormat3 {
			t.Fatal("ordinary/old Ready changed original role or installed Unknown", err)
		}
	})
	t.Run("client-before-effects", func(t *testing.T) {
		cfg, id := readyTestInputs(t)
		cfg.Type = domain.NodeTypeClient
		s, err := newFindNodeReadyFullResponderCandidateService(cfg, id, nil)
		if s != nil || !errors.Is(err, findnode.ErrInvalid) {
			t.Fatal("Client gained local Responder", err)
		}
		if _, err := os.Stat(cfg.SecureSessionStorePath); !errors.Is(err, os.ErrNotExist) {
			t.Fatal("refused role migrated a store", err)
		}
	})
	for _, kind := range []string{"invalid", "unsafe"} {
		t.Run(kind, func(t *testing.T) {
			cfg, id := readyTestInputs(t)
			before := []byte("{invalid format3 journal")
			mode := os.FileMode(0600)
			if kind == "unsafe" {
				before = []byte(`{"format":2,"identities":{},"endpoints":{}}`)
				mode = 0644
			}
			if err := os.WriteFile(cfg.SecureSessionStorePath, before, mode); err != nil {
				t.Fatal(err)
			}
			if kind == "unsafe" {
				// This file belongs to this fresh temporary profile. WriteFile's
				// requested mode is filtered by the inherited test umask.
				if err := os.Chmod(cfg.SecureSessionStorePath, 0644); err != nil {
					t.Fatal(err)
				}
				info, err := os.Stat(cfg.SecureSessionStorePath)
				if err != nil || !info.Mode().IsRegular() || info.Mode().Perm() != 0644 {
					t.Fatal("unsafe fixture did not establish actual mode0644", err)
				}
			}
			s, err := newFindNodeReadyFullResponderCandidateService(cfg, id, nil)
			var refusal *PinStoreRefusalError
			want := domain.PinStoreRefusalStoreUnreadable
			if kind == "unsafe" {
				want = domain.PinStoreRefusalLocationUnsafe
			}
			if s != nil || !errors.Is(err, domain.ErrPinStoreRefused) || !errors.As(err, &refusal) || refusal.Reason != want {
				t.Fatal("original startup refusal was masked", err)
			}
			after, readErr := os.ReadFile(cfg.SecureSessionStorePath)
			if readErr != nil || string(after) != string(before) {
				t.Fatal("refused constructor rewrote unsafe/unreadable state", readErr)
			}
		})
	}
}

func TestOwnedReadyUnknownInboundCancellationBeforeSeal(t *testing.T) {
	cfg, id, clock, _ := readyUnknownInputs(t, "fresh")
	r := readyTestPrepare(t, cfg, id)
	joined := make(chan struct{})
	callback := &readyInspectConstructor{t: t, r: r, mode: "cancel", joined: joined}
	s, err := r.buildWithOptions(cfg, id, nil, callback, findNodeReadyOptions{loadedInbound: true, ensureUnknownInbound: true}, inboundPinClock{elapsed: clock.read})
	if s != nil || !errors.Is(err, context.Canceled) || r.failure != err || r.finalized || r.checked || r.bridge.statisticInstalled || r.service == nil || r.service.inboundPins != nil {
		t.Fatal("cancelled constructor published producer/Ready", err)
	}
	select {
	case <-joined:
	default:
		t.Fatal("original callback child not joined")
	}
	if r.service.goBackground(func() {}) {
		t.Fatal("failed Ready left background admission open")
	}
	if _, err := os.Stat(cfg.SecureSessionStorePath); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("cancelled preinstall constructor wrote a journal", err)
	}
}

func TestOwnedReadyUnknownInboundOriginalEarnedClass(t *testing.T) {
	cfg, id, clock, _ := readyUnknownInputs(t, "fresh")
	profile := ownedCutProfile()
	profile.LocalRole = findNodeRoleResponder
	r, err := prepareFindNodeReadyConstruction(cfg, id, profile, findnode.SigningProfile{NodeSpacing: 250 * time.Millisecond, MaxReservations: 4})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.cleanup)
	s, err := r.buildWithOptions(cfg, id, nil, productionDatagramConstructor{}, findNodeReadyOptions{loadedInbound: true, ensureUnknownInbound: true}, inboundPinClock{elapsed: clock.read})
	if err != nil || !r.bindings(s) || !r.checked || !r.finalized {
		t.Fatal("original small-profile Runtime/N-in composition refused", err)
	}
	s.routeWithdrawalGracePeriodTest = -1
	_, remote := localRoleReady(t, findNodeRoleTarget, domain.NodeTypeClient)
	pair := localRolePair(t, s, remote)
	localRolePeerDeclaration(t, pair.dialedProof, true)
	localRolePeerDeclaration(t, pair.acceptedProof, false)
	pair.inbound.life.mu.Lock()
	binding := pair.inbound.life.findNode
	if binding == nil || !binding.published {
		pair.inbound.life.mu.Unlock()
		t.Fatal("original negotiated F1 not published")
	}
	original := binding.session
	pair.inbound.life.mu.Unlock()
	facts, err := s.collectOwnedFindNodeRawFacts(t.Context(), s.bridgeCapture.priority)
	if err != nil || len(facts.allOriginal) != 1 || facts.allOriginal[0] != original || facts.classes[0] != findnode.ClassOrdinary {
		t.Fatal("Unknown startup fabricated incoming class", facts, err)
	}
	store := s.localContactPinStore()
	clock.advance(24 * time.Hour)
	// Only the original cumulative observed-uptime fixture advances. This is
	// not real24h evidence; Runtime/F1 receive clocks are untouched. Confirm
	// original history before Run, then let only its real producer earn class.
	if result, err := store.installUnknownInboundPinJournal(t.Context(), ninFilesFixture(t, store)); err != nil || result.created {
		t.Fatal("original observed-history confirmation failed", result.state, err)
	}
	running := runServiceForTest(t.Context(), s)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := running.Stop(ctx); err != nil {
			t.Error(err)
		}
		if err := running.DrainBackground(ctx); err != nil {
			t.Error(err)
		}
	})
	waitFor(t, 2*time.Second, "original Run producer did not earn strict N-in", func() bool {
		store.mu.Lock()
		defer store.mu.Unlock()
		return store.inboundAllocations == 1 && store.inboundConfirmed == 1
	})
	facts, err = s.collectOwnedFindNodeRawFacts(t.Context(), s.bridgeCapture.priority)
	if err != nil || len(facts.allOriginal) != 1 || facts.allOriginal[0] != original || facts.classes[0] != findnode.ClassIncomingPinned {
		t.Fatal("real earned class lost original live F1", facts, err)
	}
	request := ownedLocalNodeRequest(t, s)
	if err := s.dispatchOwnedFindNodeReceive(ownedLocalNodeReadRequest(t, s, pair, request)); err != nil {
		t.Fatal(err)
	}
	answer := ownedLocalNodeReadAnswer(t, pair)
	if err := protocol.VerifyFindNodeAnswer(answer, request, domain.NetworkID(networkName)); err != nil {
		t.Fatal("original local target/sign/writer lost request", err)
	}
}

func TestOwnedReadyUnknownInboundReloadAnchorAndOriginalTuple(t *testing.T) {
	cfg, id, clock, before := readyUnknownInputs(t, "format3")
	clock.advance(10000 * time.Hour)
	profile := ownedCutProfile()
	profile.LocalRole = findNodeRoleResponder
	r, err := prepareFindNodeReadyConstruction(cfg, id, profile, findnode.SigningProfile{NodeSpacing: 250 * time.Millisecond, MaxReservations: 4})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.cleanup)
	r.options = findNodeReadyOptions{loadedInbound: true, ensureUnknownInbound: true}
	r.originalOptions = r.options
	s := newServiceWithConstruction(cfg, id, nil, nil, productionDatagramConstructor{}, serviceConstruction{bridge: r.bridge, ready: r, localFindNodeRole: r.localRole}, inboundPinClock{elapsed: clock.read})
	if r.failure != nil || !r.checked || !r.bindings(s) || r.finalized {
		t.Fatal("original pre-Seal N-in tuple refused", r.failure)
	}
	after := ninReadFileFixture(t, s.localContactPinStore())
	if !reflect.DeepEqual(after.InboundQuota, before.InboundQuota) {
		t.Fatal("large first elapsed reading credited downtime or reset history")
	}
	producer := s.inboundPins
	s.inboundPins = &inboundPinProducer{service: s, store: producer.store, wake: producer.wake}
	if r.bindings(s) || r.finalize(s) == nil || r.finalized {
		t.Fatal("replacement producer gained original Ready authority")
	}
	s.inboundPins = producer
	r.options.ensureUnknownInbound = false
	if r.bindings(s) || r.finalize(s) == nil || r.finalized {
		t.Fatal("changed original startup selection became Ready")
	}
	r.options.ensureUnknownInbound = true
	if err := r.finalize(s); err != nil || !r.bindings(s) {
		t.Fatal("restored original tuple refused", err)
	}
}
