package desktop

import (
	"errors"
	"image"
	"path/filepath"
	"testing"
	"time"

	"gioui.org/io/input"
	"gioui.org/layout"
	"gioui.org/op"
	"gioui.org/unit"

	"github.com/piratecash/corsa/internal/core/blocklist"
	"github.com/piratecash/corsa/internal/core/config"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/domain/domaintest"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/node"
	"github.com/piratecash/corsa/internal/core/service"
)

func newBlockedChatTestWindow(t *testing.T) *Window {
	t.Helper()
	w := newConsoleModalTestWindow(t)
	id, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	cfg := config.Node{Type: config.NodeTypeClient, TrustStorePath: filepath.Join(dir, "trust.json"), IdentityPath: filepath.Join(dir, "identity")}
	svc := node.NewService(cfg, id, nil)
	t.Cleanup(svc.WaitBackground)
	list, err := blocklist.Open(cfg.IdentityPath, domain.PeerIdentityFromWire(id.Address))
	if err != nil {
		t.Fatal(err)
	}
	svc.RegisterUserBlocks(list)
	w.client = service.NewDesktopClient(config.App{}, cfg, id, svc, nil)
	t.Cleanup(func() { w.client.Close(time.Second) })
	w.router = newRouterForTest(t, w.client, service.DMRouterOpts{})
	t.Cleanup(func() { w.router.ShutdownDrain(time.Second) })
	w.prefs = &Preferences{}
	peer := domaintest.ID("Maya")
	w.snap.ActivePeer = peer
	return w
}

func TestBlockedChatControls(t *testing.T) {
	w := newBlockedChatTestWindow(t)
	w.language = "ru"
	peer := w.snap.ActivePeer
	other := domaintest.ID("Leo")
	w.snap.NodeStatus.Presence = domain.PresenceSet{peer: domain.OnlinePresence(domain.PresenceSourceProof)}
	w.messageEditor.SetText("draft")
	if !w.setUserBlocked(peer, true) || !w.setUserBlocked(other, true) {
		t.Fatal("could not block contacts")
	}
	if w.blockIcon == nil || w.unlockIcon == nil || w.composerFocusTarget() != &w.chatUnblock {
		t.Fatal("missing blocked chat controls")
	}
	if got := w.contactPresenceDescription(time.Now(), w.snap.NodeStatus, peer, true); got != "Заблокирован" {
		t.Fatalf("blocked contact exposed presence %q", got)
	}
	var router input.Router
	gtx := layout.Context{Ops: new(op.Ops), Source: router.Source(), Now: time.Now(),
		Metric: unit.Metric{PxPerDp: 1, PxPerSp: 1}, Constraints: layout.Constraints{Max: image.Pt(320, 640)}}
	w.layoutChatHeader(gtx, true)
	dims := w.layoutComposerCard(gtx)
	router.Frame(gtx.Ops)
	if dims.Size.X != 320 || dims.Size.Y < 44 || w.chatUnblockPeer != peer {
		t.Fatalf("unblock action size %v, peer %v", dims.Size, w.chatUnblockPeer)
	}
	w.chatUnblock.Click()
	w.snap.ActivePeer = other
	w.handleChatUnblock(gtx)
	if !w.client.UserBlocks().Contains(other) || !w.client.UserBlocks().Contains(peer) {
		t.Fatal("stale click unblocked a contact after switching chats")
	}
	w.snap.ActivePeer = peer
	w.chatUnblock.Click()
	w.handleChatUnblock(gtx)
	if w.client.UserBlocks().Contains(peer) || w.composerFocusTarget() != &w.messageEditor || w.messageEditor.Text() != "draft" {
		t.Fatal("unblocking did not restore the message composer with its draft")
	}
	if got := w.contactPresenceDescription(time.Now(), w.snap.NodeStatus, peer, false); got != w.t("clients.presence.online") {
		t.Fatalf("presence after unblocking: %q", got)
	}
}

func TestBlockedUserMenuAndSettings(t *testing.T) {
	w := newBlockedChatTestWindow(t)
	list := w.client.UserBlocks()
	peer := w.snap.ActivePeer
	w.contextMenuPeer = peer
	if w.peerMenuBlockTag() != &w.ctxMenuBlock {
		t.Fatal("missing block action")
	}
	w.ctxMenuBlock.Click()
	w.handleContextMenuActions(layout.Context{Ops: new(op.Ops)})
	if !list.Contains(peer) || !w.contextMenuPeer.IsZero() || w.replyTag() != nil {
		t.Fatal("block did not close the menu and disable replies")
	}
	if err := w.router.SendMessageAsync(peer, domain.OutgoingDM{Body: "hi"}); !errors.Is(err, blocklist.ErrBlocked) {
		t.Fatalf("send: %v", err)
	}
	if _, err := w.router.SendMessage(t.Context(), peer, domain.OutgoingDM{Body: "hi"}); !errors.Is(err, blocklist.ErrBlocked) {
		t.Fatalf("sync send: %v", err)
	}
	if _, err := w.router.ToggleReaction(t.Context(), peer, "id", "👍", time.Now()); !errors.Is(err, blocklist.ErrBlocked) {
		t.Fatalf("react: %v", err)
	}
	if err := w.router.SendFileAnnounce(t.Context(), peer, domain.OutgoingDM{}, domain.FileAnnouncePayload{}, nil); !errors.Is(err, blocklist.ErrBlocked) {
		t.Fatalf("file: %v", err)
	}
	openConsoleForTest(w)
	w.consoleModal.selectTab(consoleTabSettings)
	var router input.Router
	settingsTabFrame(t, w, &router, image.Pt(360, 900))
	button := w.consoleModal.unblockButtons[peer]
	if button == nil {
		t.Fatal("blocked address not shown in settings")
	}
	button.Click()
	settingsTabFrame(t, w, &router, image.Pt(360, 900))
	if list.Contains(peer) || w.replyTag() == nil || len(w.consoleModal.unblockButtons) != 0 {
		t.Fatal("settings unblock failed")
	}
}
