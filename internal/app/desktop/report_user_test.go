package desktop

import (
	"testing"

	"github.com/piratecash/corsa/internal/core/domain"
)

func TestReportUserURL(t *testing.T) {
	peer := domain.PeerIdentity{0xab, 0xcd}
	for lang, path := range map[string]string{
		"en": "", "ru": "ru.html", "es": "es.html", "fr": "fr.html",
		"zh": "", "ar": "", "../": "",
	} {
		want := "https://corsa.chat/support/" + path + "#report=abcd000000000000000000000000000000000000"
		if got := reportUserURL(lang, peer); got != want {
			t.Errorf("%s: got %q, want %q", lang, got, want)
		}
	}
}

func TestReportUserMenuVisibility(t *testing.T) {
	w := newBlockedChatTestWindow(t)
	for _, peer := range []domain.PeerIdentity{{}, w.client.Address()} {
		w.contextMenuPeer = peer
		if w.peerMenuReportTag() != nil {
			t.Fatal("cannot report an empty identity or oneself")
		}
	}
	w.contextMenuPeer = w.snap.ActivePeer
	if (w.peerMenuReportTag() != nil) != isMobile {
		t.Fatal("reporting is only available on mobile")
	}
}
