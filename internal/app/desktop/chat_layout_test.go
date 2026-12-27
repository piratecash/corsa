package desktop

import (
	"fmt"
	"image"
	"image/color"
	"runtime"
	"testing"
	"time"

	"gioui.org/f32"
	"gioui.org/gpu/headless"
	"gioui.org/io/input"
	"gioui.org/io/key"
	"gioui.org/io/pointer"
	"gioui.org/io/semantic"
	"gioui.org/layout"
	"gioui.org/op"
	"gioui.org/unit"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/domain/domaintest"
	"github.com/piratecash/corsa/internal/core/service"
)

func chatLayoutWindow(t *testing.T) *Window {
	w := newIdentityLayoutTestWindow(t)
	icons, err := loadWindowIcons()
	if err != nil {
		t.Fatal(err)
	}
	w.attachIcon, w.sendIcon, w.emojiIcon, w.chevronLeftIcon = icons.attach, icons.send, icons.emoji, icons.chevronLeft
	w.prefs = &Preferences{}
	w.language = "ru"
	w.chatList.List = layout.List{Axis: layout.Vertical, ScrollToEnd: true}
	w.contactsList.List = layout.List{Axis: layout.Vertical}
	w.readerBackground = true
	me, peer := domaintest.ID("self"), domaintest.ID("contact")
	w.snap.MyAddress = me
	w.snap.ActivePeer = peer
	w.snap.Peers = map[domain.PeerIdentity]*service.RouterPeerState{peer: {}}
	for _, name := range []string{"Алина", "Сергей"} {
		id := domaintest.ID(name)
		w.prefs.SetAlias(id, name)
		w.snap.Peers[id] = &service.RouterPeerState{}
		w.snap.Peers[id].Preview.Body = "До встречи!"
	}
	w.snap.Peers[peer].Preview.Body = "Пришли ещё одну!"
	w.snap.Peers[peer].Preview.Sender = me
	w.snap.NodeStatus.Presence = domain.PresenceSet{peer: domain.OnlinePresence(domain.PresenceSourceProof)}
	w.pq.views = map[domain.PeerIdentity]service.ContactProtectionView{peer: {KeyVerified: true}}
	w.resetConversationStateOnPeerChange()
	at := time.Date(2026, 12, 27, 19, 57, 0, 0, time.Local)
	protection := layeredProtectionForTest(t)
	for i, body := range []string{"заработало", "здорово", "Вот вид с причала", "А теперь проверим, как длинное сообщение переносится на несколько строк в нашем новом чате.", "Привет!", "Пришли ещё одну!"} {
		m := service.DirectMessage{
			ID:     fmt.Sprintf("0b7d81f2-9c48-4a6e-9d10-%012d", i+1),
			Sender: peer, Recipient: me, Body: body, Protection: protection,
			Timestamp: at.Add(time.Duration(i) * time.Minute),
		}
		if i%2 == 1 {
			m.Sender, m.Recipient = me, peer
			m.ReceiptStatus = "seen"
			m.DeliveredAt = domain.TimeOf(m.Timestamp)
		}
		if i == 5 {
			m.ReceiptStatus = "queued"
			m.DeliveredAt = domain.OptionalTime{}
		}
		if i == 2 {
			w.msgReactionState = map[domain.MessageRef][]domain.Reaction{messageRef(m): {{Emoji: "🔥", Actors: []domain.PeerIdentity{me, peer}, Mine: true}}}
		}
		w.snap.ActiveMessages = append(w.snap.ActiveMessages, m)
	}
	return w
}

// Exercise the real list, reaction chips, message menu bounds and pinned
// composer on both sides of the pane breakpoint.
func TestChatLayoutAcrossWidths(t *testing.T) {
	for _, width := range []int{320, 390, 599, 600, 640, 1024} {
		t.Run(fmt.Sprint(width), func(t *testing.T) {
			w := chatLayoutWindow(t)
			var router input.Router
			gtx := layout.Context{Ops: new(op.Ops), Source: router.Source(), Now: time.Now(),
				Metric: unit.Metric{PxPerDp: 1, PxPerSp: 1}, Constraints: layout.Exact(image.Pt(width, 960))}
			w.layoutMain(gtx)
			router.Frame(gtx.Ops)
			var incoming, outgoing, editor, network, back, id image.Rectangle
			var menus []image.Rectangle
			peer := w.snap.ActivePeer
			var ticks, queued, day int
			for _, node := range router.AppendSemantics(nil) {
				d := node.Desc
				switch d.Description {
				case w.peerDisplayName(peer) + " · 27.12.2026 19:57":
					incoming = d.Bounds
				case w.t("chat.you_label") + " · 27.12.2026 19:58":
					outgoing = d.Bounds
				case w.t("compose.body"):
					editor = d.Bounds
				case w.t("compose.network_security"):
					network = d.Bounds
				case w.t("chat.back"):
					back = d.Bounds
				case w.t("context.menu_button_message"):
					menus = append(menus, d.Bounds)
				case w.t("chat.show_contact"):
					id = d.Bounds
					if d.Label != w.t("chat.identity_label")+" "+peer.String() {
						t.Errorf("incomplete ID %q", d.Label)
					}
				}
				switch d.Label {
				case "✓✓":
					ticks++
				case w.t("chat.status.queued"):
					queued++
				case "27.12.2026":
					day++
				}
			}
			if id.Empty() || (!back.Empty()) != (width < compactLayoutMaxDp) {
				t.Fatalf("ID %v, back %v", id, back)
			}
			if incoming.Empty() || outgoing.Empty() || incoming.Min.X >= outgoing.Min.X || incoming.Max.X >= outgoing.Max.X || incoming.Dx() > 240 || outgoing.Dx() > 240 {
				t.Fatalf("short messages lost their intrinsic size or alignment: %v / %v", incoming, outgoing)
			}
			if len(menus) != len(w.snap.ActiveMessages) || !menus[0].In(incoming) || !menus[1].In(outgoing) {
				t.Fatalf("menu outside its bubble: %v, messages %v / %v", menus, incoming, outgoing)
			}
			if ticks != 2 || queued != 1 || day != 1 {
				t.Errorf("seen %d, queued %d, date labels %d", ticks, queued, day)
			}
			if editor.Empty() || network.Empty() || network.Min.Y < editor.Max.Y || (width >= compactLayoutMaxDp && network.Min.X < width/4) {
				t.Fatalf("network %v must be below editor %v in chat pane", network, editor)
			}
			if len(w.msgReactionChips) == 0 {
				t.Error("missing reaction controls")
			}
		})
	}
}

func TestHeaderProtectionUsesContactKeyState(t *testing.T) {
	w := chatLayoutWindow(t)
	peer := w.snap.ActivePeer
	for _, tc := range []struct {
		view service.ContactProtectionView
		want string
	}{
		{service.ContactProtectionView{}, "PQ ?"},
		{service.ContactProtectionView{KeyVerified: true}, "PQ"},
		{service.ContactProtectionView{KeyVerified: true, KeyConflicts: 1}, "PQ !"},
		{service.ContactProtectionView{KeyVerified: true, Downgraded: true}, "PQ !"},
		{service.ContactProtectionView{ClassicUntilKeys: true}, "PQ –"},
		{service.ContactProtectionView{Queue: []service.QueuedMessageView{{}}}, "PQ …"},
	} {
		w.pq.views[peer] = tc.view
		if tag, _ := w.chatProtectionBadge(); tag != tc.want {
			t.Errorf("got %q, want %q", tag, tc.want)
		}
	}
	w.snap.ActivePeer = domaintest.ID("other")
	if tag, _ := w.chatProtectionBadge(); tag != "PQ ?" {
		t.Errorf("stale badge on peer change: %q", tag)
	}
}

func TestCompactReceiptKeepsDifferentTimeAndDate(t *testing.T) {
	at := time.Date(2026, 12, 27, 19, 57, 0, 0, time.Local)
	for _, tc := range []struct {
		after time.Duration
		want  string
	}{
		{5 * time.Second, "✓"}, {time.Minute, "✓ 19:58"}, {24 * time.Hour, "✓ 28.12.2026 19:57"},
	} {
		m := service.DirectMessage{Timestamp: at, DeliveredAt: domain.TimeOf(at.Add(tc.after))}
		if got, ok := messageStatusText(m, nil); !ok || got != tc.want {
			t.Errorf("receipt %q, want %q", got, tc.want)
		}
	}
}

// Simulate activation through the same clickable used by keyboard and touch.
// A stale activation from a previous conversation cannot target a new one.
func TestChatMenuTargetsAcrossWidths(t *testing.T) {
	for _, width := range []int{320, 1024} {
		w := chatLayoutWindow(t)
		var router input.Router
		frame := func() {
			gtx := layout.Context{Ops: new(op.Ops), Source: router.Source(), Now: time.Now(),
				Metric: unit.Metric{PxPerDp: 1, PxPerSp: 1}, Constraints: layout.Exact(image.Pt(width, 960))}
			w.layoutMain(gtx)
			router.Frame(gtx.Ops)
		}
		frame()
		message := w.snap.ActiveMessages[2]
		w.msgMenuButton(messageRef(message)).Click()
		frame()
		if w.msgContextMsg == nil || messageRef(*w.msgContextMsg) != messageRef(message) {
			t.Fatalf("%d: wrong message menu", width)
		}
		w.msgContextMsg = nil
		w.chatProtectionButton.Click()
		frame()
		if w.contextMenuPeer != w.snap.ActivePeer {
			t.Fatalf("%d: PQ menu did not open for the current contact", width)
		}
		w.contextMenuPeer = domain.PeerIdentity{}
		w.chatProtectionButton.Click()
		w.snap.ActivePeer = domaintest.ID("changed")
		frame()
		if !w.contextMenuPeer.IsZero() {
			t.Fatalf("%d: stale PQ menu", width)
		}
	}
}

func TestIncomingFileActionsFitPhone(t *testing.T) {
	if runtime.GOOS == "android" {
		t.Skip("Android exports through a single SAF button")
	}
	w := chatLayoutWindow(t)
	var router input.Router
	gtx := layout.Context{Ops: new(op.Ops), Source: router.Source(), Now: time.Now(), Metric: unit.Metric{PxPerDp: 1, PxPerSp: 1.3},
		Constraints: layout.Constraints{Max: image.Pt(204, 400)}}
	size := w.layoutFileActionButtons(gtx, w.snap.ActiveMessages[0], false, "photo.jpg", "photo.jpg").Size
	router.Frame(gtx.Ops)
	var reveal, open image.Rectangle
	for _, node := range router.AppendSemantics(nil) {
		if node.Desc.Class != semantic.Button {
			continue
		}
		switch node.Desc.Label {
		case w.t("file.show_in_folder"):
			reveal = node.Desc.Bounds
		case w.t("file.open_file"):
			open = node.Desc.Bounds
		}
	}
	bounds := image.Rectangle{Max: size}
	if size.X > 204 || reveal.Empty() || open.Empty() || !reveal.In(bounds) || !open.In(bounds) || reveal.Overlaps(open) {
		t.Errorf("file actions %v / %v outside %v", reveal, open, bounds)
	}
}

// Use the same event pass as the composer. Even a disabled send button
// should acknowledge the pointer without losing its disabled appearance.
func TestChatSendHover(t *testing.T) {
	surface, err := headless.NewWindow(48, 48)
	if err != nil {
		t.Skipf("no headless GPU context: %v", err)
	}
	defer surface.Release()
	shot := image.NewRGBA(image.Rect(0, 0, 48, 48))
	var hover [2]color.RGBA
	for i, enabled := range []bool{false, true} {
		w := chatLayoutWindow(t)
		var router input.Router
		frame := func() color.RGBA {
			t.Helper()
			gtx := layout.Context{Ops: new(op.Ops), Source: router.Source(), Now: time.Now(),
				Metric: unit.Metric{PxPerDp: 1, PxPerSp: 1}, Constraints: layout.Constraints{Max: shot.Bounds().Max}}
			if w.sendButton.Clicked(gtx) {
				t.Fatal("hover triggered a send")
			}
			dims := w.layoutComposerSendButton(gtx, enabled, w.t("compose.send"), false)
			router.Frame(gtx.Ops)
			if err := surface.Frame(gtx.Ops); err != nil {
				t.Fatal(err)
			}
			if err := surface.Screenshot(shot); err != nil {
				t.Fatal(err)
			}
			return shot.RGBAAt(dims.Size.X/2, 4)
		}
		idle := frame()
		router.Queue(pointer.Event{Kind: pointer.Move, Source: pointer.Mouse, Position: f32.Pt(18, 18)})
		hover[i] = frame()
		router.Queue(pointer.Event{Kind: pointer.Move, Source: pointer.Mouse, Position: f32.Pt(45, 45)})
		if idle == hover[i] || frame() != idle {
			t.Errorf("enabled=%v idle %v hover %v", enabled, idle, hover[i])
		}
	}
	if hover[0] == hover[1] {
		t.Error("empty composer looks ready to send")
	}
}

func TestChatContactHoverKeepsRoundedCorners(t *testing.T) {
	surface, err := headless.NewWindow(360, 120)
	if err != nil {
		t.Skipf("no headless GPU context: %v", err)
	}
	defer surface.Release()
	h := newContactRowHarness(t, domaintest.ID("peer"))
	shot := image.NewRGBA(image.Rect(0, 0, 360, 120))
	frame := func() color.RGBA {
		t.Helper()
		h.frame()
		if err := surface.Frame(h.ops); err != nil {
			t.Fatal(err)
		}
		if err := surface.Screenshot(shot); err != nil {
			t.Fatal(err)
		}
		return shot.RGBAAt(1, 1)
	}
	outside := frame()
	h.rt.Queue(pointer.Event{Kind: pointer.Move, Source: pointer.Mouse, Position: f32.Pt(60, 20)})
	if frame() != outside || !h.w.recipientButton(h.peer).Hovered() {
		t.Error("hover spilled into the contact corner")
	}
	h.w.snap.ActivePeer = h.peer
	if frame() != outside {
		t.Error("selected contact painted outside the corner")
	}
}

func TestChatWallpaperFillsLooseWidth(t *testing.T) {
	// A single-pane parent can leave the cross-axis minimum at zero.
	// Top and bottom sample clear margins of the repeating pattern.
	size := image.Pt(390, 658)
	surface, err := headless.NewWindow(size.X, size.Y)
	if err != nil {
		t.Skipf("no headless GPU context: %v", err)
	}
	defer surface.Release()
	w := chatLayoutWindow(t)
	shot := image.NewRGBA(image.Rectangle{Max: size})
	for _, state := range []string{"history", "loading", "empty"} {
		if state != "history" {
			w.snap.ActiveMessages = nil
		}
		w.snap.CacheReady = state != "loading"
		gtx := layout.Context{Ops: new(op.Ops), Source: new(input.Router).Source(), Now: time.Now(),
			Metric: unit.Metric{PxPerDp: 1, PxPerSp: 1}, Constraints: layout.Constraints{Min: image.Pt(0, size.Y), Max: size}}
		if dims := w.layoutMain(gtx); dims.Size != size {
			t.Fatalf("%s: viewport %v", state, dims.Size)
		}
		if err := surface.Frame(gtx.Ops); err != nil {
			t.Fatal(err)
		}
		if err := surface.Screenshot(shot); err != nil {
			t.Fatal(err)
		}
		// The top inset is clear of symbols and chat content.
		header := shot.RGBAAt(1, 1)
		base := shot.RGBAAt(1, 326)
		if header.A != 255 || base.A != 255 || base.B >= 80 || header.B >= base.B {
			t.Errorf("%s: expected a darker header over the wallpaper, got %v over %v", state, header, base)
		}
		for x := 0; x < size.X; x++ {
			if got := shot.RGBAAt(x, 1); got != header {
				t.Errorf("%s: header changes at x=%d: %v to %v", state, x, header, got)
				break
			}
		}
		if bottom := shot.RGBAAt(1, size.Y-2); bottom != base {
			t.Errorf("%s: wallpaper stops above composer: history %v bottom %v", state, base, bottom)
		}
		if state == "empty" {
			// Inspect clear space below the header, above the placeholder.
			visible := false
			for y := 100; y < size.Y/4 && !visible; y++ {
				for x := 0; x < size.X; x++ {
					if shot.RGBAAt(x, y) != base {
						visible = true
						break
					}
				}
			}
			if !visible {
				t.Error("chat wallpaper lost its pattern")
			}
		}
	}
}

func TestChatFooterFitsByContent(t *testing.T) {
	w := chatLayoutWindow(t)
	w.paneCompact = true
	status := service.NodeStatus{AggregateStatus: &service.AggregateStatus{
		Status: "healthy", ConnectedPeers: 8, TotalPeers: 1402,
	}, PeerHealth: []service.PeerHealth{{State: "healthy"}}}
	for _, tc := range []struct {
		width int
		scale float32
		stack bool
	}{
		{540, 1, false}, {320, 1, true}, {540, 1.6, true},
	} {
		var router input.Router
		gtx := layout.Context{Ops: new(op.Ops), Source: router.Source(),
			Metric: unit.Metric{PxPerDp: 1, PxPerSp: tc.scale}, Constraints: layout.Constraints{Max: image.Pt(tc.width, 250)}}
		w.layoutComposerFooter(gtx, status)
		router.Frame(gtx.Ops)
		var button, network image.Rectangle
		for _, node := range router.AppendSemantics(nil) {
			if node.Desc.Class == semantic.Button {
				button = node.Desc.Bounds
			}
			if node.Desc.Description == w.t("compose.network_security") {
				network = node.Desc.Bounds
			}
		}
		if button.Empty() || network.Empty() || button.Overlaps(network) || (network.Min.Y >= button.Max.Y) != tc.stack {
			t.Errorf("width %d scale %.1f: console %v network %v, stacked %t", tc.width, tc.scale, button, network, tc.stack)
		}
	}
}

func TestHeaderPointerReturnLeavesNoHighlight(t *testing.T) {
	size := image.Pt(390, 60)
	surface, err := headless.NewWindow(size.X, size.Y)
	if err != nil {
		t.Skipf("no headless GPU context: %v", err)
	}
	defer surface.Release()
	shot := image.NewRGBA(image.Rectangle{Max: size})
	for _, pq := range []bool{false, true} {
		w := chatLayoutWindow(t)
		var router input.Router
		trigger, other := &w.chatIdentityButton, &w.chatProtectionButton
		focus := &w.identityPanelFocus
		if pq {
			trigger, other = other, trigger
			focus = &w.peerMenuFocus
		}
		frame := func() {
			t.Helper()
			gtx := layout.Context{Ops: new(op.Ops), Source: router.Source(), Now: time.Now(),
				Metric: unit.Metric{PxPerDp: 1, PxPerSp: 1}, Constraints: layout.Constraints{Max: size}}
			if !w.identityPanelVisible && w.contextMenuPeer.IsZero() {
				focus.restoreOnClose(gtx, nil)
			}
			w.handleIdentityPanelOpen(gtx)
			w.layoutChatHeader(gtx, true)
			router.Frame(gtx.Ops)
			if err := surface.Frame(gtx.Ops); err != nil {
				t.Fatal(err)
			}
			if err := surface.Screenshot(shot); err != nil {
				t.Fatal(err)
			}
		}
		frame()
		var id image.Rectangle
		for _, node := range router.AppendSemantics(nil) {
			if node.Desc.Description == w.t("chat.show_contact") {
				id = node.Desc.Bounds
			}
		}
		if id.Empty() {
			t.Fatal("missing address")
		}
		x, alt := id.Min.X+1, id.Min.X-3
		if pq {
			x, alt = alt, x
		}
		idle := shot.RGBAAt(x, 3)
		pos := f32.Pt(float32(x), 22)
		router.Queue(pointer.Event{Kind: pointer.Press, Source: pointer.Mouse, Buttons: pointer.ButtonPrimary, Position: pos})
		frame()
		if shot.RGBAAt(x, 3) == idle || shot.RGBAAt(alt, 3) != idle {
			t.Fatalf("PQ=%t: press must reach the straight divider on one side only", pq)
		}
		router.Queue(pointer.Event{Kind: pointer.Release, Source: pointer.Mouse, Position: pos})
		frame()
		if focus.trigger != trigger {
			t.Fatalf("PQ=%t: wrong trigger", pq)
		}
		// Simulate the overlay releasing focus to the header after close.
		w.closeIdentityPanel()
		w.contextMenuPeer = domain.PeerIdentity{}
		focus.held = true
		router.Queue(pointer.Event{Kind: pointer.Move, Source: pointer.Mouse, Position: f32.Pt(2, 55)})
		frame()
		frame()
		if !router.Source().Focused(trigger) || shot.RGBAAt(x, 3) != idle {
			t.Fatalf("PQ=%t: focus must return without painting a selection", pq)
		}
		router.Source().Execute(key.FocusCmd{Tag: other})
		frame()
		if shot.RGBAAt(alt, 3) == idle {
			t.Fatalf("PQ=%t: keyboard focus not visible", pq)
		}
	}
}

func TestComposerNoticesShareWidth(t *testing.T) {
	w := chatLayoutWindow(t)
	last := &w.snap.ActiveMessages[len(w.snap.ActiveMessages)-1]
	last.ReceiptStatus = string(domain.DeliveryStatusAwaitingKey)
	w.pq.views[w.snap.ActivePeer] = *pqView(domain.DMProtectionPreferLayered, waitingFor(last.ID, domain.LayerWaitAwaitingKey, true))
	for _, width := range []int{304, 540} {
		var router input.Router
		gtx := layout.Context{Ops: new(op.Ops), Source: router.Source(), Metric: unit.Metric{PxPerDp: 1, PxPerSp: 1},
			Constraints: layout.Constraints{Max: image.Pt(width, 200)}}
		text := w.t("status.chat_selected")
		info := w.layoutSendStatusRow(gtx, text).Size
		notice := w.layoutQueuePlaque(gtx).Size
		router.Frame(gtx.Ops)
		if info.X != width || notice.X != width || w.sendStatusSelectable.Text() != text {
			t.Fatalf("width %d: status %v PQ %v", width, info, notice)
		}
		var send, details image.Rectangle
		for _, node := range router.AppendSemantics(nil) {
			if node.Desc.Class != semantic.Button {
				continue
			}
			switch node.Desc.Label {
			case w.t("context.send_without_pq"):
				send = node.Desc.Bounds
			case w.t("chat.pq_plaque.details"):
				details = node.Desc.Bounds
			}
		}
		if send.Empty() || details.Empty() || send.Overlaps(details) || details.Max.X > width || (send.Min.Y > 16) != (width == 304) {
			t.Errorf("width %d: PQ action bounds %v and %v", width, send, details)
		}
	}
}
