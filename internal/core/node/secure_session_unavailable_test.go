package node

import (
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/sessionv2"
)

// A node that cannot construct a secure session must refuse startup.
var errInjectedCertificates = errors.New("injected: certificate source unusable")

func sessionsOptionsIn(dir string) secureSessionsOptions {
	return secureSessionsOptions{
		storePath:  filepath.Join(dir, "secure-sessions-64646.json"),
		markerPath: filepath.Join(dir, "identity-64646.json"+pinStoreMarkerSuffix),
		clock:      time.Now,
	}
}

func generatedIdentity(t *testing.T) *identity.Identity {
	t.Helper()
	id, err := identity.Generate()
	if err != nil {
		t.Fatalf("generate identity: %v", err)
	}
	return id
}

func modeAlways(mode sessionv2.Mode) func() (sessionv2.Mode, error) {
	return func() (sessionv2.Mode, error) { return mode, nil }
}

// refusalOfSessions is the reason the Service built on sessions refuses to
// start with, which must be a pin store refusal.
func refusalOfSessions(t *testing.T, sessions *secureSessions) domain.PinStoreRefusalReason {
	t.Helper()
	err := (&Service{secureSessions: sessions}).StartupRefusal()
	if !errors.Is(err, domain.ErrPinStoreRefused) {
		t.Fatalf("StartupRefusal = %v, want ErrPinStoreRefused", err)
	}
	var refusal *PinStoreRefusalError
	if !errors.As(err, &refusal) {
		t.Fatalf("StartupRefusal = %T, want *PinStoreRefusalError", err)
	}
	return refusal.Reason
}

func TestAnUnusableCertificateSourceIsARefusalNotV1(t *testing.T) {
	t.Parallel()
	builders := productionSecureSessionBuilders()
	builders.certificates = func(sessionv2.Clock) (sessionv2.CertificateSource, error) {
		return sessionv2.CertificateSource{}, errInjectedCertificates
	}
	sessions := buildSecureSessions(generatedIdentity(t), sessionsOptionsIn(t.TempDir()), builders)
	if reason := refusalOfSessions(t, sessions); reason != domain.PinStoreRefusalSecureSessionUnavailable {
		t.Fatalf("reason = %s, want %s", reason, domain.PinStoreRefusalSecureSessionUnavailable)
	}
	if err := (&Service{secureSessions: sessions}).StartupRefusal(); !errors.Is(err, errInjectedCertificates) {
		t.Fatalf("the refusal does not carry its cause: %v", err)
	}
}

func TestAnUnreadableSessionModeIsARefusalNotV1(t *testing.T) {
	t.Parallel()
	builders := productionSecureSessionBuilders()
	builders.mode = func() (sessionv2.Mode, error) { return 0, errors.New("injected: contradictory version constants") }
	sessions := buildSecureSessions(generatedIdentity(t), sessionsOptionsIn(t.TempDir()), builders)
	if reason := refusalOfSessions(t, sessions); reason != domain.PinStoreRefusalSecureSessionUnavailable {
		t.Fatalf("reason = %s, want %s", reason, domain.PinStoreRefusalSecureSessionUnavailable)
	}
}

func TestAnIdentityThatCannotProveIsARefusalNotV1(t *testing.T) {
	t.Parallel()
	sessions := buildSecureSessions(nil, sessionsOptionsIn(t.TempDir()), productionSecureSessionBuilders())
	if reason := refusalOfSessions(t, sessions); reason != domain.PinStoreRefusalSecureSessionUnavailable {
		t.Fatalf("reason = %s, want %s", reason, domain.PinStoreRefusalSecureSessionUnavailable)
	}
}

func TestRefusesAnUnsupportedSessionModeWithoutPinStore(t *testing.T) {
	t.Parallel()
	for _, mode := range []sessionv2.Mode{sessionv2.ModeLegacyOnly, sessionv2.ModeTransition} {
		builders := productionSecureSessionBuilders()
		builders.mode = modeAlways(mode)
		sessions := buildSecureSessions(generatedIdentity(t), sessionsOptionsIn(t.TempDir()), builders)
		if reason := refusalOfSessions(t, sessions); reason != domain.PinStoreRefusalSecureSessionUnavailable {
			t.Fatalf("mode %s refusal=%s, want %s", mode, reason, domain.PinStoreRefusalSecureSessionUnavailable)
		}
	}
}

func TestABuildWithTheSecureSessionStartsOnAFreshDirectory(t *testing.T) {
	t.Parallel()
	sessions := buildSecureSessions(generatedIdentity(t), sessionsOptionsIn(t.TempDir()), productionSecureSessionBuilders())
	if err := (&Service{secureSessions: sessions}).StartupRefusal(); err != nil {
		t.Fatalf("StartupRefusal = %v, want a first start", err)
	}
}
