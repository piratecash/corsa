package desktop

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	"image/color"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rs/zerolog/log"

	"github.com/piratecash/corsa/internal/app/desktop/ui"
	"github.com/piratecash/corsa/internal/core/contactlink"
	"github.com/piratecash/corsa/internal/core/crashlog"
	"github.com/piratecash/corsa/internal/core/deeplink"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/ebus"
	"github.com/piratecash/corsa/internal/core/protocol"
	"github.com/piratecash/corsa/internal/core/rpc"
	"github.com/piratecash/corsa/internal/core/service"
	"github.com/piratecash/corsa/internal/core/updatecheck"

	"gioui.org/app"
	"gioui.org/f32"
	"gioui.org/font"
	"gioui.org/io/clipboard"
	"gioui.org/io/event"
	"gioui.org/io/key"
	"gioui.org/io/pointer"
	"gioui.org/io/semantic"
	"gioui.org/layout"
	"gioui.org/op"
	"gioui.org/op/clip"
	"gioui.org/op/paint"
	"gioui.org/text"
	"gioui.org/unit"
	"gioui.org/widget"
	"gioui.org/widget/material"
	"gioui.org/x/component"
	"gioui.org/x/explorer"
	"golang.org/x/exp/shiny/materialdesign/icons"
)

type Window struct {
	unreadBadge       atomic.Pointer[unreadBadge]
	readerBackground  bool
	router            *service.DMRouter
	backgroundNetwork func(enabled bool, channel, status string) // Android only
	// reactionRouter narrows what a reaction decision may reach, and is nil in
	// production — reactions() falls back to router. A test sets it to observe
	// the one call that distinguishes a wired chip row from an unwired one.
	reactionRouter reactionRouter
	client         *service.DesktopClient
	eventBus       *ebus.Bus
	cmdTable       *rpc.CommandTable
	runtime        *NodeRuntime
	prefs          *Preferences
	googlePlay     bool
	playTerms      *playTermsDialog
	theme          *material.Theme
	ops            op.Ops

	recipientEditor      widget.Editor
	identitySearchEditor widget.Editor
	// identitySearch holds the node's answer to the address query being
	// typed. Guarded by its own mutex because the answer arrives on a
	// background goroutine; see identitySearchMatches.
	identitySearchMu sync.Mutex
	identitySearch   identitySearchState
	// searchIdentities asks the node. nil in production — the call site
	// falls back to router.SearchIdentities. Overridable ONLY in tests, so
	// the ordering this window is responsible for (a late answer to a
	// superseded query, a query already in flight) can be driven without a
	// node behind it.
	searchIdentities     func(query string, listed ...domain.PeerIdentity) ([]domain.PeerIdentity, error)
	messageEditor        widget.Editor
	composerKeyFilters   []event.Filter
	focusComposerPending bool
	// composerKeyboardPending rides alongside focusComposerPending but is
	// set ONLY when a touch-driven action wants the on-screen keyboard up
	// (selecting a contact to type to). On Windows a programmatic FocusCmd
	// does not raise the keyboard, so the composer would gain focus with no
	// keyboard. It is deliberately NOT set by the long-press context-menu
	// path, which focuses the composer but should leave the keyboard down.
	composerKeyboardPending  bool
	contactsList             widget.List
	chatList                 widget.List
	chatReader               chatReader
	consoleButton            widget.Clickable
	updateButton             widget.Clickable
	compactBackBtn           widget.Clickable
	chatIdentityButton       widget.Clickable
	chatProtectionButton     widget.Clickable
	peerMenuWaitUntil        time.Time
	keyboardDismissUntil     time.Time
	iosKeyboard              int
	returningToList          bool
	chatPointerReturn        *widget.Clickable
	chatIdentityPeer         domain.PeerIdentity
	sendButton               widget.Clickable
	myIdentityButton         widget.Clickable
	copyIdentityButton       widget.Clickable
	shareContactButton       widget.Clickable
	identityPanelClose       widget.Clickable
	identityPanelDismissTag  struct{}
	identityPanelVisible     bool
	identityPanelPeer        domain.PeerIdentity
	identityPanelQRImage     widget.Image
	identityPanelContactLink string
	identityPanelFeedback    string
	identityPanelGeneration  uint64
	identityPanelList        layout.List
	searchIcon               *widget.Icon
	fingerprintIcon          *widget.Icon
	personIcon               *widget.Icon
	personOutlineIcon        *widget.Icon
	blockIcon                *widget.Icon
	unlockIcon               *widget.Icon
	chevronIcon              *widget.Icon
	chevronDownIcon          *widget.Icon
	copyIcon                 *widget.Icon
	shareIcon                *widget.Icon
	closeIcon                *widget.Icon
	attachIcon               *widget.Icon
	emojiIcon                *widget.Icon
	sendIcon                 *widget.Icon
	shieldIcon               *widget.Icon
	consoleIcon              *widget.Icon
	chevronLeftIcon          *widget.Icon
	zoomInIcon               *widget.Icon
	zoomOutIcon              *widget.Icon
	downloadIcon             *widget.Icon
	deleteIcon               *widget.Icon
	brokenImageIcon          *widget.Icon
	hourglassIcon            *widget.Icon
	checkIcon                *widget.Icon
	emojiCategoryIcons       map[emojiCategoryID]*widget.Icon
	emojiPicker              emojiPickerState
	// lastContactLinkTried edge-triggers the search-paste import
	// (contact_share.go).
	lastContactLinkTried string
	// deepLinks carries corsa: URIs from whichever thread the operating
	// system delivered them on to the layout goroutine, and
	// deepLinkRoutes decides which member of the family each one is.
	// See deeplink.go.
	deepLinks      deeplink.Inbox
	deepLinkRoutes *deeplink.Router
	// launchDeepLinkRead marks the one-time platform query for the URI
	// this process was started with. Layout goroutine only: a view can
	// be recreated, and re-reading the launch intent on every ViewEvent
	// would import the same contact again.
	launchDeepLinkRead bool
	// deepLinkWake asks the polling goroutine for a frame after a link
	// lands in the inbox.
	//
	// The pusher must NOT call Window.Invalidate itself. A link is
	// delivered on the platform's own thread, and on macOS Gio runs its
	// wakeup INLINE when it is already on the main thread: Invalidate
	// then pumps the event loop while holding the window's invalidation
	// lock, and the layout goroutine — mid-frame, about to invalidate or
	// to hand over its frame — waits for the very thread that is waiting
	// for it. That deadlock froze the app on the first link it ever
	// received. Signalling a goroutine that is not the platform thread
	// is what keeps Invalidate a client-goroutine call, which is the
	// only way Gio supports it.
	deepLinkWake chan struct{}
	// languageOptions is one Clickable per supported language, shared by
	// whatever draws the choice. The rows live on the console's Settings tab
	// (console_modal_settings.go); the header no longer carries a language
	// control at all.
	languageOptions map[string]*widget.Clickable
	// releaseChecker asks GitHub which release is the newest, when the user
	// has consented (Preferences.CheckGitHubReleases). Nil on Google Play
	// and iOS, and in tests that build a Window by literal.
	releaseChecker *updatecheck.Checker
	shutdown       func()
	shutdownOnce   sync.Once
	uiOpMu         sync.RWMutex
	uiOpClosed     bool
	uiStopOnce     sync.Once
	uiStopCh       chan struct{}
	// sendWG tracks UI-side goroutines that write through the router /
	// chatlog: sendFileCore (transmit import + handoff), async message
	// deletes and conversation-delete completion. The shutdown path
	// waits for it before the router's own drain — these goroutines
	// spawn router work and write transmit files, so cutting them off
	// would leave partial state or lose the operation entirely.
	sendWG               sync.WaitGroup
	recipientButtons     map[domain.PeerIdentity]*widget.Clickable
	recipientRightClick  map[domain.PeerIdentity]*rightClickState
	recipientMenuBtns    map[domain.PeerIdentity]*widget.Clickable // per-card "⋯" menu buttons
	messageSelectables   map[domain.MessageRef]*widget.Selectable
	msgProtectionTips    map[domain.MessageRef]*component.TipArea // protection mark tooltips; emptied with messageSelectables
	sendStatusSelectable widget.Selectable
	lastChatPeer         domain.PeerIdentity
	language             string
	// consoleFocusReturn asks the next frame to hand the keyboard back to the
	// Console button, once the modal that took it has closed. See
	// restoreConsoleFocus.
	// consoleModal is the console. Created on first open and kept for the rest
	// of the process so command history and the selected tab survive a close;
	// nil until then, which is the whole session for most users. Whether it is
	// showing lives on it, not here: the traffic ticker reads that off the UI
	// goroutine (see consoleModal.visible).
	consoleModal *consoleModal

	// imageViewer is the full-window image viewer (image_viewer.go). Created
	// on first use and kept afterwards, like the console: what it holds while
	// it is closed is one empty struct, and what it holds while it is open —
	// decoded bitmaps measured in tens of megabytes — is released by the
	// close itself.
	imageViewer *imageViewer

	// Global cursor tracking for context menu positioning.
	cursorTracker   int // tag for window-level pointer events
	lastCursorPos   image.Point
	rootSize        image.Point                // window size captured at layout() root (for menu anchors computed inside lists)
	touchPressPos   map[pointer.ID]image.Point // active TOUCH presses (multi-touch guard)
	pointerPressPos map[pointer.ID]pressPoint  // press position + press FRAME of ALL pointers (menu anchors)
	pressCleanup    []pointer.ID               // IDs released this frame; maps cleaned NEXT frame
	pressCancelAll  bool                       // Cancel seen this frame; maps cleared NEXT frame
	multiTouchAt    time.Time                  // frame time when a touch press overlapped an already-active touch
	lastInputTouch  bool                       // the most recent pointer press came from a touch screen
	lastPressAt     time.Time                  // frame time of that press (recency gate for touchDrivenInput)

	// Touch input: pointer tags for the on-screen keyboard invocation
	// areas — composer, contact search, alias editor, emoji search — plus this window's
	// keyboard occlusion state (see touch_input.go).
	touchKbdTags [4]int8
	touchKbd     touchKeyboardState

	// paneCompact is THIS frame's single-pane decision, recorded by layoutMain
	// — the one place that makes it — for the handlers that run deep inside the
	// contact list, where selecting a peer is navigation rather than a
	// side-by-side update. isCompactLayout cannot be re-asked down there: a
	// contact row's gtx is constrained to the sidebar, 30% of the window in the
	// two-pane layout, so every row would answer "compact". Written before any
	// row lays out and read on the same frame, exactly like rootSize.
	paneCompact bool

	// Context menu state for right-click on recipient buttons.
	contextMenuPeer         domain.PeerIdentity // fingerprint of the peer whose context menu is open
	contextMenuPos          image.Point
	ctxMenuCopy             widget.Clickable
	ctxMenuBlock            widget.Clickable
	ctxMenuReport           widget.Clickable
	reportConfirm           *reportConfirmation
	chatUnblock             widget.Clickable
	chatUnblockPeer         domain.PeerIdentity
	blockSaveFailed         bool
	ctxMenuDelete           widget.Clickable
	ctxMenuDeleteConfirm    widget.Clickable
	ctxMenuDeleteCancel     widget.Clickable
	ctxMenuClearChat        widget.Clickable // "Delete chat for both sides" — wipe here, request theirs
	ctxMenuClearChatConfirm widget.Clickable
	ctxMenuClearChatCancel  widget.Clickable
	ctxMenuAlias            widget.Clickable
	ctxMenuAliasSave        widget.Clickable
	ctxMenuAliasCancel      widget.Clickable
	showDeleteConfirm       bool // true when "Delete identity" confirmation step is shown
	showClearChatConfirm    bool // true when "Delete chat for both sides" confirmation step is shown
	showAliasEditor         bool // true when alias input is shown
	aliasEditor             widget.Editor

	// Context menu state for right-click on chat messages.
	msgContextMsg *service.DirectMessage // message whose context menu is open (nil = closed)
	msgContextPos image.Point
	msgCtxReply   widget.Clickable
	msgCtxCopy    widget.Clickable
	msgCtxDelete  widget.Clickable
	msgRightClick map[domain.MessageRef]*rightClickState  // keyed by message ID
	msgMenuBtns   map[domain.MessageRef]*widget.Clickable // per-message "⋯" menu buttons

	// Reactions: the chip row's widgets per message, the state those chips are
	// drawn from, and the quick-choice pill that opens with the message menu.
	// See reactions.go.
	msgReactionChips map[domain.MessageRef]*ui.ReactionChipsState
	msgReactionState map[domain.MessageRef][]domain.Reaction
	// reactionsStale is raised by the event-bus goroutine and lowered by the
	// layout goroutine. It is the ONLY thing that crosses between them for this
	// feature: msgReactionState above is a map every bubble reads each frame,
	// so a write from a subscriber is a concurrent map access rather than a
	// stale read. See noteReactionsChanged.
	reactionsStale atomic.Bool
	reactionRow    reactionRowState
	// reactionsLocalOnlyFor names the conversations the "your reaction stayed
	// here" notice has already been shown for. Layout goroutine only.
	//
	// Once per conversation, not once per reload: the news arrives
	// asynchronously (the node learns the refusal a second after the tap), and
	// every later reload of that conversation would repeat the notice over
	// whatever else the status line was saying.
	//
	// A SET rather than "the last conversation announced", because the check
	// also runs on every chat switch: with one slot, walking A → B → A would
	// announce A twice, and A → B with both refusing would lose B's notice the
	// moment the user came back to A.
	reactionsLocalOnlyFor map[domain.PeerIdentity]bool
	// reactionsLocalOnlyText is the notice AS IT WAS WRITTEN. Taking it back
	// compares against the line's current contents, and re-translating the
	// notice to do that compares against a string that was never on the line if
	// the user has changed language since — the notice then stays up for good,
	// because the flag above is cleared either way.
	reactionsLocalOnlyText string

	// Keyboard/Narrator focus contract of the two context menus above: which
	// "⋯" button opened one, whether it holds focus, and where focus goes back
	// to when it closes. See context_menu_focus.go.
	peerMenuFocus      menuFocusState
	msgMenuFocus       menuFocusState
	identityPanelFocus menuFocusState

	// pq is the contacts' post-quantum protection as last read, and the
	// widgets and dialogs of the author's choices about it. See pq_state.go.
	pq pqWindowState
	// pqSource replaces client as the protection backend; nil in production.
	// A test sets it to drive the protection surfaces without a node.
	pqSource pqBackend

	// menuBtnRects holds the last known WINDOW-space rectangle of each "⋯"
	// button, captured during layout on frames where a pointer press lets us
	// correlate the button's local coordinates with the window cursor. It is
	// the anchor for a menu opened by a NON-pointer (keyboard/Narrator)
	// activation, which carries no fresh cursor — far better than a fixed
	// fraction of the window. Keyed by the button pointer; buttons are few.
	//
	// A captured rectangle is only valid while the buttons have not moved, so
	// menuLayoutSig snapshots the layout state under which the rectangles were
	// taken — both lists' full scroll Position, the row count and row ORDER each
	// was laid out with, the identity-search hits (rows belonging to no list at
	// all) with the position they were laid out at, and the window size (see
	// menuRectSig, which explains why none of those is optional). When it
	// changes the whole cache is dropped
	// (see layout()), and a non-pointer menu falls back to the always-visible
	// anchor rather than opening at a position the content has invalidated.
	menuBtnRects   map[*widget.Clickable]image.Rectangle
	menuLayoutSig  menuRectSig
	menuRectSigSet bool
	// Item counts the two scrollable lists are being laid out with this frame.
	// They live here because the slices are derived deep inside the layout tree
	// and are not reachable from currentMenuRectSig, and they are folded into
	// menuLayoutSig so an added or deleted row invalidates the rectangles it
	// moved even though the scroll offset never changed. Recorded through
	// setMenuListItems at the top of the owning CARD — above every early return
	// that lays out no list, and before any row lays out — not at the List call
	// site itself, which those returns never reach.
	chatItems     int
	contactsItems int
	// Order digests over the row IDENTITIES of the same two lists, in the order
	// they are laid out. Counts and geometry cannot see a PERMUTATION: rows of
	// equal height re-ranked by sortSidebarPeers leave layout.Position, the
	// count and rootSize byte-identical while every "⋯" moves, and menuBtnRects
	// is keyed by button identity, so its rectangle would then name a different
	// row. contactsOrder is hashed per frame from the slice handed to the card;
	// chatOrder rides rebuildMsgCache's existing once-per-generation pass,
	// because a conversation is unbounded and must not be hashed every frame.
	chatOrder     uint64
	contactsOrder uint64

	// Same pair for the identity-search hits, which are neither list. They are
	// Rigid rows above the contacts list, selected by the search query — so
	// nothing else recorded here moves when they do, and they carry the SAME
	// per-contact ⋯ buttons. Written by resolveIdentitySearchRows.
	searchItems int
	searchOrder uint64
	// And WHERE those rows are, which the pair above cannot see: everything
	// else in the signature is translation-blind, so the whole card sliding up
	// when the keyboard takes the header away changes none of it. This is the
	// space left BELOW the rows' top edge — what a vertical Flex hands a Rigid
	// child — so it moves whenever anything above them does. Written by
	// recordSearchRowAnchor.
	searchAvail int

	// Hide generation PLUS ONE that a surface's last "please go away" was
	// dispatched with, 0 for "never asked" — see requestTouchKeyboardRoom.
	// One marker per surface: a context menu and the emoji picker defer
	// independently, and a shared marker would let whichever asked first
	// throttle the other's first ask.
	menuKbdHideAskedGen  int64
	emojiKbdHideAskedGen int64

	// Context menus scroll when taller than the space above the keyboard (in
	// landscape the keyboard can leave too little height for every row — Delete
	// / Clear chat, or an alias editor's Save / Cancel — which a fixed layout
	// would squeeze to nothing). The menu content is one oversized list item; a
	// List sizes to content when it fits and clamps-with-scroll (drag to scroll)
	// when it does not. Plain layout.List, not material's — its scrollbar's
	// default Occupy strategy would reserve a gutter and narrow the menu even
	// when it fits.
	ctxMenuList    layout.List
	msgCtxMenuList layout.List
	// The scroll position is reset to the top whenever a menu is CLOSED (see
	// layout()), so every fresh open — including reopening the same peer — starts
	// at the top instead of mid-scroll. lastCtxMenuMode additionally resets it
	// when an OPEN recipient menu switches to/from a confirm/alias sub-view, so
	// the confirmation header can't already be scrolled out of sight.
	lastCtxMenuMode uint8

	// Dragging is not the only thing that has to move those lists. Keyboard
	// focus steps from row to row INSIDE the single list item, which by itself
	// scrolls nothing and walks focus off the bottom edge of the card. These
	// measure the rows so the overlays can scroll the focused one into view.
	ctxMenuScroll    menuScroll
	msgCtxMenuScroll menuScroll

	// Reply state: when the user replies to a message, we remember the
	// target UUID and show a quote preview above the composer.
	replyToMsg        *service.DirectMessage // message being replied to (nil = no active reply)
	replyCancelButton widget.Clickable

	// msgCacheByID stores message metadata for O(1) lookup when rendering
	// reply quotes (body, sender, timestamp). Rebuilt when the snapshot's
	// DM generation changes — this catches every mutation including body
	// edits, ReplyTo updates, and same-shape conversation reloads that
	// the old count+first/last heuristic missed.
	msgCacheByID      map[domain.MessageRef]cachedMsg
	msgUniqueRefsByID map[string]domain.MessageRef
	msgCacheGen       uint64 // snapshot DMGeneration when cache was built
	// prunedMsgGen is the DM generation whose live message set has already
	// been applied to the per-message state below
	// (dropStateOfRemovedMessages). Zero is honest as a starting value: at
	// generation zero nothing has been drawn, so nothing is owed.
	prunedMsgGen uint64
	// sharedFileButtonsOwed says the three file-card button maps the
	// console's Files tab draws too are still to be settled. It is a debt
	// and not a generation, because what pays it is the console CLOSING,
	// and that moves no counter this window can compare against.
	sharedFileButtonsOwed bool
	// msgImagePaths remembers the file each message's preview was last read
	// from, because a DELETED message cannot be asked any more: the file
	// transfer's mapping is dropped together with the row, so by the time
	// the window sees the message gone, the bridge no longer knows where its
	// picture was. Without this memory the bitmap of an erased message stays
	// in thumbCache until the user leaves the chat.
	msgImagePaths map[domain.MessageRef]string

	// replyQuoteTags maps message IDs to stable pointer event tags for
	// click-to-scroll behavior on reply quotes.
	replyQuoteTags map[domain.MessageRef]*widget.Clickable

	// chatJump is the pending scroll to a quoted message, and msgHighlight the
	// fade that marks it once it arrives. Both live in chat_jump.go.
	chatJump     chatJump
	msgHighlight msgHighlight
	// chatImagesArriving is set by any bubble drawn THIS frame that is still
	// waiting for a thumbnail to decode, and chatImagesWerePending is the
	// previous frame's answer — which is the one a jump can act on, since it
	// runs before anything lays out. While it is true the conversation's
	// heights are not final: a picture appearing adds up to 200dp to the
	// bubble it lands in.
	chatImagesArriving    bool
	chatImagesWerePending bool
	// chatViewportH is the chat list's viewport height in pixels, recorded by
	// the last layout pass. The jump is computed a frame before the list lays
	// out, so the height it centres against is necessarily the previous
	// frame's — which is the same height unless the window was resized in
	// between, and a resize redraws anyway.
	chatViewportH int

	// File attachment state: when the user picks a file via the native dialog,
	// these fields hold the selected file path until Send is pressed.
	// attachedFile and attachGen are only mutated on the UI goroutine —
	// background goroutines deliver the selected path via pendingAttach
	// (buffered channel, fully drained in handlePendingActions) and call
	// window.Invalidate() to trigger a frame.
	//
	// attachGen is a PER-PEER monotonic counter bumped every time a
	// conversation's attachment slot transitions (new user pick, explicit
	// cancel). It guards the file-picker delivery path in applyPendingAttach,
	// which honors a delivery only when the generation still matches that
	// peer's counter. Per-peer (not global) so an attachment action in one
	// chat can never reject a valid delivery for a different chat.
	attachButton    widget.Clickable
	attachedFile    string // absolute path to the selected file for the OPEN chat (empty = none)
	attachGen       map[domain.PeerIdentity]uint64
	attachCancelBtn widget.Clickable
	pendingAttach   chan pendingAttachMsg // delivers attach updates from background goroutines → UI goroutine

	// Failed sends. When a send fails, the composer is NOT touched; the unsent
	// message becomes a retriable entry here, keyed by recipient, and is shown
	// as a banner above the composer with retry/dismiss. This keeps every
	// failed send a distinct entity (no merging into the live composer, no
	// silent loss). pendingFailed marshals file-send failures from their
	// background goroutine onto the UI goroutine.
	failedSends         map[domain.PeerIdentity][]failedSend
	failedRetryButton   widget.Clickable
	failedDismissButton widget.Clickable
	pendingFailed       chan pendingFailedMsg
	// failedShown is the number of entries the banner actually RENDERED for a
	// peer on the last frame. New failures are only ever appended, so the shown
	// set is always the prefix failedSends[peer][:failedShown[peer]]. Retry and
	// Dismiss act on exactly that prefix, so a failure that arrives between the
	// rendered frame and the user's click (which the user could not have seen)
	// is neither silently re-sent nor discarded — it stays in the banner.
	failedShown map[domain.PeerIdentity]int

	// Per-contact composer drafts. When the user switches conversation, the
	// unsent composer text and the currently selected attachment are stashed
	// under the peer being left and restored when that peer is reopened. Held
	// in memory only (lost on app exit). draftPeer is kept separate from
	// lastChatPeer: they change in different places (draft swap vs the
	// per-message cache reset in resetConversationStateOnPeerChange) and
	// coupling them historically let the swap clobber live input.
	drafts    map[domain.PeerIdentity]composerDraft
	draftPeer domain.PeerIdentity

	// peerForgetEpoch bumps whenever a conversation is removed
	// (forgetPeerComposerState). A file pick / failed-send restore captures
	// the epoch when its background work starts; applyPendingAttach drops the
	// delivery if the epoch has since advanced — i.e. the target conversation
	// was deleted while a native file dialog or a send was still in flight, so
	// its result must not resurrect a draft for a peer that no longer exists.
	peerForgetEpoch map[domain.PeerIdentity]uint64

	// File download buttons for incoming file cards (keyed by message ID).
	fileDownloadBtns       map[domain.MessageRef]*widget.Clickable
	fileCancelDownloadBtns map[domain.MessageRef]*widget.Clickable
	fileRestartBtns        map[domain.MessageRef]*widget.Clickable

	// Image thumbnail cache for file transfer preview in chat bubbles.
	thumbCache     thumbnailCache
	thumbClickBtns map[domain.MessageRef]*widget.Clickable // keyed by message ID — click to open image

	// File action buttons for completed transfers (keyed by message ID).
	fileRevealBtns    map[domain.MessageRef]*widget.Clickable // "Show in Folder"
	fileOpenBtns      map[domain.MessageRef]*widget.Clickable // "Open" with system viewer
	fileRowDeleteBtns map[domain.MessageRef]*widget.Clickable // "Delete" inline with Reveal/Open (per-row, separate from msgCtxDelete which is the context-menu single)

	// Native file dialog via gioui.org/x/explorer. Initialized once in Run()
	// together with the app.Window. ChooseFile is blocking and must be called
	// from a separate goroutine; ListenEvents must be called in the event loop.
	fileExplorer *explorer.Explorer

	snap service.RouterSnapshot
	// peerLastOnlineByIdentity is rebuilt once per frame from PeerHealth and
	// reused by every visible contact row. This keeps row layout O(1) instead of
	// decoding the full peer-health slice for every contact.
	peerLastOnlineByIdentity map[domain.PeerIdentity]time.Time

	window *app.Window

	transferInvalidateMu      sync.Mutex
	transferInvalidatePending bool
}

// pendingAttachMsg is the payload delivered over the pendingAttach channel
// from background goroutines to the UI goroutine drain. Two producers write
// to this channel:
//
//   - triggerFileAttach (user picked a new file through the native dialog):
//     restore=false. Applied to msg.peer's slot and bumps that peer's
//     generation.
//
//   - restore=true (per-peer generation captured at send start; applied only
//     if that peer's generation still matches and the target slot is empty).
//     This branch has no live producer: async file-send failures now surface
//     as a retriable "not sent" banner (failedSends) instead of re-populating
//     the composer. The branch and its generation guard are retained (and
//     still unit-tested in attach_generation_test.go) as the safe delivery
//     path; they can be dropped in a later cleanup pass alongside those tests.
//
// The channel is generously buffered and fully drained each frame, and every
// message carries peer, so producers block-send without any cross-peer
// arbitration — nothing is dropped.
type pendingAttachMsg struct {
	path       string
	restore    bool
	generation uint64
	// peer is the conversation the attachment belongs to, captured when the
	// file dialog was opened (user pick) or when the send was dispatched
	// (restore). applyPendingAttach routes the delivery to that conversation:
	// the live composer if it is still open, otherwise that peer's draft — so
	// a file picked or restored for one contact never lands on another.
	peer domain.PeerIdentity
	// epoch is peerForgetEpoch[peer] captured when the background work started.
	// If it no longer matches at apply time the conversation was removed
	// meanwhile, and the delivery is dropped rather than resurrecting a draft.
	epoch uint64
	// caption carries the file's caption text on a failed-send restore, so the
	// text cleared synchronously at send is put back alongside the file. Empty
	// for user picks.
	caption string
}

// failedSend is one unsent message retained after a send failed, so the user
// can retry or dismiss it without the composer ever being touched.
type failedSend struct {
	body    string           // message text / file caption
	replyTo domain.MessageID // reply target, empty if none
	file    string           // attached file path; empty for a plain text send
}

// pendingFailedMsg marshals a file-send failure from its background goroutine
// onto the UI goroutine (via the pendingFailed channel), where it is turned
// into a failedSend entry. epoch is the recipient's forget-epoch at send time;
// a mismatch on apply means the contact was removed meanwhile and the entry is
// dropped instead of resurrecting it.
type pendingFailedMsg struct {
	peer    domain.PeerIdentity
	body    string
	replyTo domain.MessageID
	file    string
	epoch   uint64
}

const (
	// windowPadXDp and windowPadYDp are the window's own margin, applied once
	// in Window.layout.
	windowPadXDp = 6
	windowPadYDp = 4
)

// editorTags lists every widget in this window that a caret can sit in.
//
// It is one list rather than a condition written out at its single call site
// because leaving a field out of it is silent and expensive: the touch-keyboard
// tracker reads "no editor focused" as "the user is done typing" and asks the
// keyboard down 400ms later. The reaction panel's search field was missed
// exactly that way, and on a Windows tablet the keyboard closed mid-word.
func (w *Window) editorTags() []event.Tag {
	tags := []event.Tag{
		&w.messageEditor,
		&w.identitySearchEditor,
		&w.aliasEditor,
		&w.emojiPicker.panel.Search,
		&w.reactionRow.panel.Search,
	}
	if d := w.reportConfirm; d != nil && d.form != nil {
		tags = append(tags, &d.form.reason, &d.form.email)
	}
	return tags
}

// anyEditorFocused reports whether the caret is in any of them this frame.
func (w *Window) anyEditorFocused(gtx layout.Context) bool {
	for _, tag := range w.editorTags() {
		if gtx.Focused(tag) {
			return true
		}
	}
	return false
}

// kit is what the shared components (internal/app/desktop/ui) need from this
// window: its theme, its close icon and the family emoji are drawn in.
//
// Derived on each call rather than stored, because a stored copy is a field
// somebody has to remember to set — and the places that build a Window by
// literal, every test in this package among them, would each have to know to
// set it. Two pointer copies per call is not a cost worth a class of nil
// panics.
func (w *Window) kit() ui.Kit {
	return ui.Kit{Theme: w.theme, CloseIcon: w.closeIcon, EmojiFace: emojiTypeface}
}

// newAppTheme creates a fresh material.Theme with the application colour scheme.
// Each window must own its own Theme because the embedded text.Shaper uses an
// unsynchronised map cache and is therefore not safe for concurrent use.
func newAppTheme() *material.Theme {
	theme := material.NewTheme()
	theme.Shaper = text.NewShaper(text.WithCollection(appFontCollection()))
	// Keep the bundled Go face for normal text and fall back to the bundled
	// emoji, Arabic and CJK families behind it. All of them ship with the
	// binary — see fonts.go for why none of them can be left to the host.
	theme.Face = appThemeFace()
	theme.Bg = color.NRGBA{R: 18, G: 21, B: 26, A: 255}
	theme.Fg = color.NRGBA{R: 235, G: 239, B: 244, A: 255}
	theme.ContrastBg = color.NRGBA{R: 36, G: 67, B: 126, A: 255}
	theme.ContrastFg = color.NRGBA{R: 255, G: 255, B: 255, A: 255}
	return theme
}

func loadUIIcon(name string, data []byte) (*widget.Icon, error) {
	icon, err := widget.NewIcon(data)
	if err != nil {
		return nil, fmt.Errorf("decode embedded UI icon %s: %w", name, err)
	}
	return icon, nil
}

type windowIcons struct {
	search          *widget.Icon
	fingerprint     *widget.Icon
	person          *widget.Icon
	personOutline   *widget.Icon
	block           *widget.Icon
	unlock          *widget.Icon
	chevron         *widget.Icon
	chevronDown     *widget.Icon
	copy            *widget.Icon
	share           *widget.Icon
	close           *widget.Icon
	attach          *widget.Icon
	emoji           *widget.Icon
	send            *widget.Icon
	shield          *widget.Icon
	console         *widget.Icon
	chevronLeft     *widget.Icon
	zoomIn          *widget.Icon
	zoomOut         *widget.Icon
	download        *widget.Icon
	remove          *widget.Icon
	brokenImage     *widget.Icon
	hourglass       *widget.Icon
	check           *widget.Icon
	emojiCategories map[emojiCategoryID]*widget.Icon
}

func loadWindowIcons() (windowIcons, error) {
	var loaded windowIcons
	definitions := []struct {
		name string
		data []byte
		dst  **widget.Icon
	}{
		{name: "search", data: icons.ActionSearch, dst: &loaded.search},
		{name: "fingerprint", data: icons.ActionFingerprint, dst: &loaded.fingerprint},
		{name: "person", data: icons.SocialPerson, dst: &loaded.person},
		{name: "person-outline", data: icons.SocialPersonOutline, dst: &loaded.personOutline},
		{name: "block", data: icons.ContentBlock, dst: &loaded.block},
		{name: "unlock", data: icons.ActionLockOpen, dst: &loaded.unlock},
		{name: "chevron-right", data: icons.NavigationChevronRight, dst: &loaded.chevron},
		{name: "chevron-down", data: icons.NavigationExpandMore, dst: &loaded.chevronDown},
		{name: "copy", data: icons.ContentContentCopy, dst: &loaded.copy},
		{name: "share", data: icons.SocialShare, dst: &loaded.share},
		{name: "close", data: icons.NavigationClose, dst: &loaded.close},
		{name: "attachment", data: icons.EditorAttachFile, dst: &loaded.attach},
		{name: "emoji", data: icons.EditorInsertEmoticon, dst: &loaded.emoji},
		{name: "send", data: icons.ContentSend, dst: &loaded.send},
		{name: "shield", data: icons.ActionVerifiedUser, dst: &loaded.shield},
		{name: "console", data: icons.EditorShowChart, dst: &loaded.console},
		{name: "chevron-left", data: icons.NavigationChevronLeft, dst: &loaded.chevronLeft},
		{name: "zoom-in", data: icons.ActionZoomIn, dst: &loaded.zoomIn},
		{name: "zoom-out", data: icons.ActionZoomOut, dst: &loaded.zoomOut},
		{name: "download", data: icons.FileFileDownload, dst: &loaded.download},
		{name: "delete", data: icons.ActionDelete, dst: &loaded.remove},
		{name: "broken-image", data: icons.ImageBrokenImage, dst: &loaded.brokenImage},
		{name: "hourglass", data: icons.ActionHourglassEmpty, dst: &loaded.hourglass},
		{name: "check", data: icons.NavigationCheck, dst: &loaded.check},
	}
	for _, definition := range definitions {
		icon, err := loadUIIcon(definition.name, definition.data)
		if err != nil {
			return windowIcons{}, err
		}
		*definition.dst = icon
	}
	loaded.emojiCategories = make(map[emojiCategoryID]*widget.Icon, len(emojiCategories)+1)
	categoryDefinitions := []struct {
		id   emojiCategoryID
		name string
		data []byte
	}{
		{id: emojiCategoryRecent, name: "emoji-recent", data: icons.ActionHistory},
		{id: emojiCategorySmileys, name: "emoji-smileys", data: icons.SocialMood},
		{id: emojiCategoryGestures, name: "emoji-gestures", data: icons.SocialPeople},
		{id: emojiCategoryAnimals, name: "emoji-animals", data: icons.ActionPets},
		{id: emojiCategoryFood, name: "emoji-food", data: icons.MapsRestaurant},
		{id: emojiCategoryTravel, name: "emoji-travel", data: icons.MapsDirectionsCar},
		{id: emojiCategoryActivities, name: "emoji-activities", data: icons.HardwareVideogameAsset},
		{id: emojiCategorySymbols, name: "emoji-symbols", data: icons.ActionFavorite},
		{id: emojiCategoryFlags, name: "emoji-flags", data: icons.ContentFlag},
	}
	for _, definition := range categoryDefinitions {
		icon, err := loadUIIcon(definition.name, definition.data)
		if err != nil {
			return windowIcons{}, err
		}
		loaded.emojiCategories[definition.id] = icon
	}
	return loaded, nil
}

func NewWindow(client *service.DesktopClient, router *service.DMRouter, eventBus *ebus.Bus, cmdTable *rpc.CommandTable, runtime *NodeRuntime, prefs *Preferences) (*Window, error) {
	loadedIcons, err := loadWindowIcons()
	if err != nil {
		return nil, err
	}
	theme := newAppTheme()

	language := normalizeLanguage(client.Language())
	if prefs != nil && prefs.Language != "" {
		language = normalizeLanguage(prefs.Language)
	}
	var recentEmojis []string
	if prefs != nil {
		recentEmojis = prefs.RecentEmojis
	}
	emojiPicker := newEmojiPickerStateWithRecents(recentEmojis)

	w := &Window{
		router:                   router,
		client:                   client,
		eventBus:                 eventBus,
		cmdTable:                 cmdTable,
		runtime:                  runtime,
		prefs:                    prefs,
		googlePlay:               googlePlayBuild,
		backgroundNetwork:        platformBackgroundNetwork,
		theme:                    theme,
		language:                 language,
		languageOptions:          make(map[string]*widget.Clickable),
		recipientButtons:         make(map[domain.PeerIdentity]*widget.Clickable),
		recipientRightClick:      make(map[domain.PeerIdentity]*rightClickState),
		messageSelectables:       make(map[domain.MessageRef]*widget.Selectable),
		msgProtectionTips:        make(map[domain.MessageRef]*component.TipArea),
		msgRightClick:            make(map[domain.MessageRef]*rightClickState),
		msgMenuBtns:              make(map[domain.MessageRef]*widget.Clickable),
		msgReactionChips:         make(map[domain.MessageRef]*ui.ReactionChipsState),
		recipientMenuBtns:        make(map[domain.PeerIdentity]*widget.Clickable),
		menuBtnRects:             make(map[*widget.Clickable]image.Rectangle),
		touchPressPos:            make(map[pointer.ID]image.Point),
		pointerPressPos:          make(map[pointer.ID]pressPoint),
		drafts:                   make(map[domain.PeerIdentity]composerDraft),
		attachGen:                make(map[domain.PeerIdentity]uint64),
		peerForgetEpoch:          make(map[domain.PeerIdentity]uint64),
		peerLastOnlineByIdentity: make(map[domain.PeerIdentity]time.Time),
		failedSends:              make(map[domain.PeerIdentity][]failedSend),
		failedShown:              make(map[domain.PeerIdentity]int),
		pendingFailed:            make(chan pendingFailedMsg, 64),
		contactsList:             widget.List{List: layout.List{Axis: layout.Vertical}},
		ctxMenuList:              layout.List{Axis: layout.Vertical},
		msgCtxMenuList:           layout.List{Axis: layout.Vertical},
		identityPanelList:        layout.List{Axis: layout.Vertical},
		chatList:                 widget.List{List: layout.List{Axis: layout.Vertical, ScrollToEnd: true}},
		searchIcon:               loadedIcons.search,
		fingerprintIcon:          loadedIcons.fingerprint,
		personIcon:               loadedIcons.person,
		personOutlineIcon:        loadedIcons.personOutline,
		blockIcon:                loadedIcons.block,
		unlockIcon:               loadedIcons.unlock,
		chevronIcon:              loadedIcons.chevron,
		chevronDownIcon:          loadedIcons.chevronDown,
		copyIcon:                 loadedIcons.copy,
		shareIcon:                loadedIcons.share,
		closeIcon:                loadedIcons.close,
		attachIcon:               loadedIcons.attach,
		emojiIcon:                loadedIcons.emoji,
		sendIcon:                 loadedIcons.send,
		shieldIcon:               loadedIcons.shield,
		consoleIcon:              loadedIcons.console,
		chevronLeftIcon:          loadedIcons.chevronLeft,
		zoomInIcon:               loadedIcons.zoomIn,
		zoomOutIcon:              loadedIcons.zoomOut,
		downloadIcon:             loadedIcons.download,
		deleteIcon:               loadedIcons.remove,
		brokenImageIcon:          loadedIcons.brokenImage,
		hourglassIcon:            loadedIcons.hourglass,
		checkIcon:                loadedIcons.check,
		emojiCategoryIcons:       loadedIcons.emojiCategories,
		emojiPicker:              emojiPicker,
		// Generously buffered and fully drained each frame so background
		// producers (file picks, failed-send restores) block-send without
		// dropping cross-conversation events.
		pendingAttach: make(chan pendingAttachMsg, 64),
	}
	w.aliasEditor.SingleLine = true
	w.aliasEditor.Submit = true
	// Depth one: the frame that follows a wake drains EVERY queued link,
	// so a second signal while one is pending would ask for nothing new.
	w.deepLinkWake = make(chan struct{}, 1)

	// Where supported, the checker is built even with the preference off — a
	// disabled one sends nothing — so the Settings tab always has a state to
	// report. Enable restores the stored consent WITHOUT asking for a check:
	// the first one waits out the start delay, which is what keeps the request
	// from coinciding with the node coming up.
	w.releaseChecker = newReleaseChecker(w.invalidate)
	if w.releaseChecker != nil {
		w.releaseChecker.Enable(w.releaseCheckEnabled())
	}

	return w, nil
}

// SetShutdown registers a teardown callback that runs before the process
// exits on the UI-driven paths (window closed, Android DestroyEvent).
//
// It is where the data-integrity part of the teardown (node stop, chatlog
// close) happens, because desktop.Run's own defers cannot do it: on desktop
// those paths exit the process straight from the event-loop goroutine and the
// defers never run, while on Android app.Main returns as soon as the Activity
// is up — there they WOULD run, with the UI still live, which is why Run hands
// ownership to this callback before starting the window. Call before Run.
func (w *Window) SetShutdown(fn func()) {
	w.shutdown = fn
}

// runShutdown invokes the SetShutdown callback exactly once.
func (w *Window) runShutdown() {
	w.shutdownOnce.Do(func() {
		w.flushRecentEmojiPreferences(time.Time{}, true)
		// The console's overflow files used to be removed when its window was
		// destroyed. It has no window any more and its entries live as long as
		// the process, so this is the one place left that can take them.
		if w.consoleModal != nil {
			w.consoleModal.shutdown()
		}
		// Unregister the touch-keyboard pane handler. The console window used
		// to be the only caller of this — it was destroyed and recreated on
		// every open — and with it gone the main window's own registration is
		// the one left to release.
		platformReleaseKeyboardEvents(&w.touchKbd)
		if w.shutdown != nil {
			w.shutdown()
		}
	})
}

// beginUIOp registers a UI-side goroutine that writes through the
// router / chatlog / file bridge with the shutdown tracker. Returns
// false once drainUIOps has closed the gate — the caller must skip the
// operation (the app is exiting). The Add happens under uiOpMu so it
// can never interleave with drainUIOps's close-then-Wait sequence.
// Shared by ALL windows: the console window registers through its
// parent, so console commands and file operations drain here too.
func (w *Window) beginUIOp() bool {
	w.uiOpMu.RLock()
	defer w.uiOpMu.RUnlock()
	if w.uiOpClosed {
		return false
	}
	w.sendWG.Add(1)
	return true
}

// endUIOp releases a slot taken by beginUIOp.
func (w *Window) endUIOp() { w.sendWG.Done() }

// invalidate asks the window for a redraw, from any goroutine. It is the one
// safe way to say that: the app.Window is created inside Run, so w.window is
// nil for the whole of construction and for anything a test drives directly,
// and app.Window.Invalidate is documented as safe to call concurrently.
func (w *Window) invalidate() {
	if w.window != nil {
		w.window.Invalidate()
	}
}

// uiStop returns the channel closed when drainUIOps begins: cancellable
// UI operations select on it to abort promptly on shutdown.
func (w *Window) uiStop() chan struct{} {
	w.uiStopOnce.Do(func() {
		w.uiStopCh = make(chan struct{})
	})
	return w.uiStopCh
}

// uiOpContext returns a context cancelled when shutdown begins, for the
// UI operations that run long enough to be worth aborting. It carries no
// deadline of its own: an operation that needs one sets it where it knows
// what it is bounding.
func (w *Window) uiOpContext() (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.Background())
	stop := w.uiStop()
	go func() {
		select {
		case <-stop:
			cancel()
		case <-ctx.Done():
		}
	}()
	return ctx, cancel
}

// uiStopping reports whether shutdown has begun. Used by operations that
// run OUTSIDE the gate (the file-picker phases) to bail out instead of
// touching a Window/Activity that is being destroyed. Advisory: the gate
// can close right after the check, so it narrows the window rather than
// closing it — the authoritative refusal is beginUIOp.
func (w *Window) uiStopping() bool {
	select {
	case <-w.uiStop():
		return true
	default:
		return false
	}
}

// pickerAllowed gates the blocking platform file dialogs
// (explorer.ChooseFile / CreateFile) that run outside the UI-op gate.
//
// Why they are outside the gate: both block until the user picks
// something, which can take minutes. Holding a gate slot across that
// would make every shutdown with an open dialog exceed drainUIOps's
// budget and go unclean.
//
// What this guard does NOT do: it is a check, not a lock, so it cannot
// be atomic with the call that follows. Shutdown may begin in between —
// and on Android that matters, because Gio's Window.Run executes the
// callback DIRECTLY on the calling goroutine once the driver is gone
// (app/window.go: `if w.driver == nil { f(); return }`), so the JNI work
// would run against a stale view rather than being dropped. Fusing check
// and call would mean holding uiOpMu across the dialog, i.e. blocking
// drainUIOps for its lifetime — the very thing this design avoids.
// Closing the gap for real needs a context-aware explorer API upstream
// in gioui.org/x; until then this narrows the window to a few
// instructions and every refusal is logged.
func (w *Window) pickerAllowed(op string) bool {
	if w.uiStopping() {
		log.Warn().Str("op", op).Msg("file dialog skipped: shutdown in progress")
		return false
	}
	return true
}

// drainUIOps closes the UI operation gate (no new tracked goroutines
// can start, in any window) and waits — bounded — for the ones already
// running; reports whether they all completed.
func (w *Window) drainUIOps(timeout time.Duration) bool {
	w.uiOpMu.Lock()
	alreadyClosed := w.uiOpClosed
	w.uiOpClosed = true
	w.uiOpMu.Unlock()
	if !alreadyClosed {
		// Signal cancellable long-running UI operations (SAF export
		// copy loop) so they stop and close their destinations instead
		// of being cut off by os.Exit mid-write.
		close(w.uiStop())
	}

	done := make(chan struct{})
	go func() {
		w.sendWG.Wait()
		close(done)
	}()
	select {
	case <-done:
		return true
	case <-time.After(timeout):
		return false
	}
}

func (w *Window) Run() error {
	go func() {
		defer crashlog.DeferRecover()

		window := new(app.Window)
		w.window = window
		w.fileExplorer = explorer.NewExplorer(window)
		window.Option(
			app.Title(w.t("app.title")+" — "+w.t("app.subtitle")),
			app.Size(unit.Dp(768), unit.Dp(550)),
		)

		w.touchKbd.setInvalidate(window.Invalidate)

		w.readerBackground = true
		w.router.SetReaderBackground(true)
		w.startPolling(window)

		if err := w.loop(window); err != nil {
			// Run the teardown before crashlog gets the panic: the
			// chatlog must reach disk consistently even on a UI-loop
			// failure.
			w.runShutdown()
			panic(err)
		}
		// Normal exit (window closed / Android activity destroyed):
		// close the node and the chatlog cleanly instead of letting
		// os.Exit cut sqlite off mid-write.
		w.runShutdown()
		os.Exit(0)
	}()

	// app.Events replaces app.Main: same blocking main-thread loop, plus
	// the iterator through which Gio delivers what the operating system
	// opened — the macOS Apple Event, the Windows relay from a second
	// launch, the Android intent. Without it those events are dropped
	// before they reach any window.
	app.Events(func(e event.Event) bool {
		if opened, ok := e.(app.URLEvent); ok {
			w.enqueueDeepLink(opened.URL.String())
		}
		return true
	})
	return nil
}

// uiHeartbeatInterval is the periodic fallback that guarantees the UI
// redraws even when all UIEvents are dropped during a burst. Without
// this, a sustained ebus write flood can exhaust the notify() retry
// budget, leaving the Gio event loop with no pending Invalidate() calls
// — resulting in a permanent freeze. 2 seconds is imperceptible for
// status updates while keeping CPU cost negligible.
const uiHeartbeatInterval = 2 * time.Second

func (w *Window) startPolling(window *app.Window) {
	w.router.Start()

	// Subscribe to terminal message_delete outcomes so the UI can
	// surface peer rejection (denied / immutable) and retry-budget
	// abandonment, instead of always showing the optimistic
	// "Deleting…" / "Deleted." pair from handleMsgContextMenuActions.
	// The synchronous SendMessageDelete return names the route and
	// reports local errors; the wire-side outcome arrives
	// asynchronously through this event.
	if w.eventBus != nil {
		w.eventBus.Subscribe(ebus.TopicMessageDeleteCompleted, func(outcome ebus.MessageDeleteOutcome) {
			w.handleMessageDeleteOutcome(outcome)
		})
		// Conversation-wide wipe (sidebar "Delete chat for both sides")
		// reaches its terminal status the same way: the UI runs the
		// two-phase BeginConversationDelete + CompleteConversationDelete
		// which only report local errors, while the wire-side
		// outcome arrives later via this event.
		w.eventBus.Subscribe(ebus.TopicConversationDeleteCompleted, func(outcome ebus.ConversationDeleteOutcome) {
			w.handleConversationDeleteOutcome(outcome)
		})
		// A send the node REFUSED rather than failed. The service layer
		// leaves the wording to us — it publishes the error and writes a
		// generic fallback line for runtimes with no UI — because "the
		// store is busy, try again" has to be said in the user's
		// language, like every other status of this feature.
		w.eventBus.Subscribe(ebus.TopicMessageSendFailed, func(result ebus.MessageSendFailedResult) {
			w.handleMessageSendFailed(result)
		})
		// Receiver-side download completion: filetransfer.Manager has
		// just verified and stored the file at its CompletedPath. Play
		// the download-done audio cue so the user notices the transfer
		// finished even when the file tab is not in the foreground.
		// The handler hops onto its own goroutine because the ebus
		// subscriber inbox is bounded (64) and a blocking 5s playback
		// here would let publisher overflow drop other notifications.
		w.eventBus.Subscribe(ebus.TopicFileDownloadCompleted, func(_ ebus.FileDownloadCompletedResult) {
			go playDownloadDone()
		})
		// Identity lookup progress (§4.9): the axes arrive as full-state
		// events; the UI surfaces the ones a user can act on.
		w.eventBus.Subscribe(ebus.TopicIdentityResolutionChanged, func(state ebus.IdentityResolutionState) {
			w.handleIdentityResolutionState(state)
		})
		// A peer's reactions have been merged. The event names the
		// conversation and not the change, because the chip rows are drawn
		// from a whole-conversation cache — reloading it is both the
		// cheapest and the only correct response.
		w.eventBus.Subscribe(ebus.TopicReactionsChanged, func(domain.PeerIdentity) {
			w.noteReactionsChanged()
		})
		// The mark "no PQ until keys" ended by itself: the contact
		// published its layer key. Said on the contact's status line.
		w.subscribeContactProtection(w.eventBus)
	}

	go func() {
		heartbeat := time.NewTicker(uiHeartbeatInterval)
		defer heartbeat.Stop()
		events := w.router.Subscribe()
		stop := w.uiStop()

		for {
			select {
			case <-stop:
				return
			case ev, ok := <-events:
				if !ok {
					return
				}
				if ev.Type == service.UIEventBeep {
					go systemBeep()
				}
				if w.window != nil {
					w.window.Invalidate()
				}
			case <-w.deepLinkWake:
				// A corsa: link reached the inbox from a thread that is
				// not allowed to invalidate (see deepLinkWake). This
				// goroutine is, so the frame is requested here.
				if w.window != nil {
					w.window.Invalidate()
				}
			case <-heartbeat.C:
				// Periodic recovery: ensure the UI redraws at least
				// every uiHeartbeatInterval even if all event-driven
				// Invalidate() calls were lost to channel overflow.
				if w.window != nil {
					w.window.Invalidate()
				}
			}
			// Run independently of frames so a minimized window still updates its icon.
			if badge := w.unreadBadge.Load(); badge != nil {
				badge.update(w.router.Snapshot().TotalUnread)
			}
		}
	}()
}

func (w *Window) loop(window *app.Window) error {
	for {
		e := window.Event()
		w.fileExplorer.ListenEvents(e)
		switch e := e.(type) {
		case app.ConfigEvent:
			background := !e.Config.Focused || e.Config.Mode == app.Minimized
			if background != w.readerBackground {
				w.readerBackground = background
				// Gio reports Android onResume as focus gained. Start while
				// visible and keep the service running through onPause.
				if !background {
					w.applyBackgroundNetwork()
				}
				w.chatReader.reported = nil
				w.router.SetReaderBackground(background)
			}
		case app.DestroyEvent:
			return e.Err
		case app.ViewEvent:
			// Raw macOS executables (including `go run`) have no bundle from
			// which AppKit could load CFBundleIconFile. Install the embedded
			// application icon once the native application/window exists.
			platformSetAppIcon()
			if e.Valid() {
				w.unreadBadge.Store(&unreadBadge{apply: w.platformUnreadBadge(e, w.t("chat.unread_messages"))})
			} else if !isAndroid {
				w.unreadBadge.Store(nil)
			}
			// The window's native handle is now known: bind it and register
			// the touch-keyboard Showing/Hiding handler proactively, so a
			// keyboard the user opens before their first editor tap is tracked.
			platformBindKeyboardWindow(&w.touchKbd, platformViewHWND(e))
			// First moment a native view exists — the only handle from
			// which the platform's launch URI can be read (Android).
			w.readLaunchDeepLinkOnce(e)
		case app.FrameEvent:
			gtx := newWindowContext(&w.ops, w.applyKeyboardInset(e, iosKeyboardState()))
			// Gio leaves Context.Locale zero and documents that it does so
			// (layout.Context), and a zero Locale reads as left-to-right. The
			// language on screen is this application's own choice rather than
			// the host's, so it is the one the shaper has to be told about:
			// without this the Arabic interface is laid out left-to-right,
			// which puts its punctuation, its alignment and the caret in the
			// composer on the wrong side.
			gtx.Locale = textLocale(w.language)
			w.layout(gtx)
			e.Frame(gtx.Ops)
		}
	}
}

func newWindowContext(ops *op.Ops, e app.FrameEvent) layout.Context {
	gtx := app.NewContext(ops, e)
	// Paint the entire surface before layout clips to the safe area.
	// Android's transparent system bars show the pixels behind the insets.
	paint.Fill(gtx.Ops, color.NRGBA{R: 12, G: 15, B: 20, A: 255})
	return gtx
}

func (w *Window) layout(gtx layout.Context) layout.Dimensions {
	w.rootSize = gtx.Constraints.Max // window size, for anchors computed deep in the tree
	// Park each closed context menu's scroll at the top so its NEXT open starts
	// fresh (this runs the frame before/as it opens, since the open is triggered
	// during event handling below); an open menu's own scroll is left alone.
	// A menu that closed while it held keyboard focus hands focus back to the
	// "⋯" button that opened it, here, for the same reason: the close happens
	// during event handling further down, so the frame after it is the first one
	// that can see it. restoreOnClose is a no-op for a menu that never held
	// focus, and yields to anything that has already claimed focus meanwhile.
	//
	// The composer is the fallback for a trigger that is no longer drawn — the
	// "⋯" of a message deleted under its own menu, of a peer the menu just
	// removed, of a row scrolled out of the list. In a blocked chat only
	// the unblock button is drawn in the composer's place.
	composerTarget := w.composerFocusTarget()
	if w.paneCompact && w.snap.ActivePeer.IsZero() {
		// The contact list has no composer. Never raise a keyboard on
		// return from an identity panel whose trigger has disappeared.
		composerTarget = &w.myIdentityButton
	}
	if w.contextMenuPeer.IsZero() {
		w.ctxMenuList.Position = layout.Position{}
		w.lastCtxMenuMode = 0
		w.peerMenuFocus.restoreOnClose(gtx, composerTarget)
	}
	if w.msgContextMsg == nil {
		w.msgCtxMenuList.Position = layout.Position{}
		w.msgMenuFocus.restoreOnClose(gtx, composerTarget)
	}
	if !w.identityPanelVisible {
		w.identityPanelFocus.restoreOnClose(gtx, composerTarget)
	}
	if !w.consoleModalVisible() && w.consoleModal != nil {
		// The console hands the keyboard back to the button that opened it.
		// The composer is the fallback for the same reason the menus use it:
		// it is the one focus target every frame of this window draws.
		w.consoleModal.focusRing.restoreOnClose(gtx, composerTarget)
	}
	if !w.imageViewerVisible() && w.imageViewer != nil {
		// The viewer has no trigger to hand the keyboard back to — the
		// thumbnail that opened it belongs to a row that may be gone — so the
		// composer takes it, which is where focus was before the viewer.
		w.imageViewer.focusRing.restoreOnClose(gtx, composerTarget)
	}
	// Deep links are drained HERE, and not in handleActions with the rest
	// of the input: handleActions returns early while the image viewer or
	// the console modal is open, and a link handed over by the operating
	// system is not a control of the window that a modal can cover. Before
	// the snapshot, so a contact imported by a link is in the list the very
	// frame it arrives.
	w.handleDeepLinks()

	w.snap = w.router.Snapshot()
	// Before rebuildMsgCache, which is what the chip rows are drawn against:
	// a peer's reactions arrive on the event bus goroutine, which can only
	// raise a flag (see noteReactionsChanged), and this is the first point on
	// the goroutine that owns the cache at which they can be read.
	w.reloadStaleReactions()
	w.rebuildPeerLastOnlineIndex()
	w.rebuildMsgCache()
	// AFTER the snapshot, and after rebuildMsgCache: the signature carries
	// chatOrder, which rebuildMsgCache derives from the messages this snapshot
	// brought. Running above either would compare the PREVIOUS frame's digest
	// and then record it as current, so the check would permanently trail
	// reality by one frame here. Nothing between the top of layout and this
	// line reads menuBtnRects, so the move costs nothing, and the scroll/resize
	// half of the check still happens before any row lays out.
	w.invalidateStaleMenuRects() // drop ⋯ rects a reorder, scroll or resize moved
	w.swapComposerDraftOnPeerChange()
	w.resetConversationStateOnPeerChange()
	// After the peer-change reset and before the two stale-singleton drops:
	// the same family of "the message this belongs to is gone", applied to
	// the maps rather than to the reply and the open menu.
	w.dropStateOfRemovedMessages()
	w.dropStaleReply()
	w.dropStaleMsgMenu()
	// Last of the per-frame reconciliations and still before anything lays the
	// list out, which is the half that matters — see chat_jump.go. After the
	// three above because they are what settles whether the jump's target and
	// the conversation it belongs to are still here at all.
	//
	// The roll happens here and not inside the jump: the flag has to be
	// turned over on every frame, or a conversation whose pictures finished
	// long ago would hand the NEXT jump a stale "still arriving".
	w.chatImagesWerePending, w.chatImagesArriving = w.chatImagesArriving, false
	w.applyChatJump(gtx)
	w.tickMessageHighlight(gtx)
	// Evaluate LAST frame's outside-tap records BEFORE any action handlers:
	// a touch outside every editor cancels pending keyboard shows and
	// clears editor focus (→ blur-driven hide), while handlers below that
	// intentionally focus an editor issue their FocusCmd afterwards and win.
	//
	// That clear is the only time focus is emptied on purpose here, so it also
	// cancels the menus' pending restore — the hand-back itself as well as the
	// check on it, since the tap that cleared focus is usually the one on a menu
	// item and the menu is still open right here (its handler closes it below).
	// Without this, restoreOnClose would read the empty focus on a later frame as
	// the close's own doing, hand focus to the trigger and from there to the
	// composer, and cancel the blur-driven hide in trackEditorFocus below —
	// leaving up the keyboard the tap asked to dismiss.
	if w.touchKbd.dismissOnOutsideTap(gtx) {
		w.peerMenuFocus.abandonRestore()
		w.msgMenuFocus.abandonRestore()
		w.identityPanelFocus.abandonRestore()
	}

	// Track cursor position at window level for accurate context menu
	// placement. Runs BEFORE the action handlers below so that a press and
	// release landing in one frame still update the input-source flag the
	// handlers consult (Reply/Alias raising the keyboard).
	// Press positions are additionally kept per PointerID, for EVERY source
	// (touch, mouse, pen) and with the frame each press began on:
	// lastCursorPos ends up holding the LAST event of the frame, which a
	// same-frame drag, a second finger or a mouse moving after a tap would
	// move away from the press point a menu must anchor to. The frame stamp
	// serves the widget.Clickable path, whose Press record carries no
	// PointerID to look up by (see pressWindowPos).
	// Deferred cleanup of the ANCHOR map only: card handlers run AFTER
	// this tracker in the same frame, so a press whose Release arrived in
	// the same frame must stay resolvable for them — anchor entries are
	// removed one frame later. The touch ACTIVE set (touchPressPos) is by
	// contrast updated immediately in the event loop below: keeping a
	// released finger in it would make the next finger pressed in the
	// same frame read as multi-touch and instantly cancel its long-press.
	if w.pressCancelAll {
		clear(w.pointerPressPos)
		w.pressCancelAll = false
		w.pressCleanup = w.pressCleanup[:0]
	}
	for _, id := range w.pressCleanup {
		delete(w.pointerPressPos, id)
	}
	w.pressCleanup = w.pressCleanup[:0]

	defer clip.Rect(image.Rectangle{Max: gtx.Constraints.Max}).Push(gtx.Ops).Pop()
	event.Op(gtx.Ops, &w.cursorTracker)
	for {
		ev, ok := gtx.Event(pointer.Filter{
			Target: &w.cursorTracker,
			Kinds:  pointer.Move | pointer.Press | pointer.Drag | pointer.Release | pointer.Cancel,
		})
		if !ok {
			break
		}
		pe, ok := ev.(pointer.Event)
		if !ok {
			continue
		}
		switch pe.Kind {
		case pointer.Press:
			w.lastCursorPos = pe.Position.Round()
			w.lastInputTouch = pe.Source == pointer.Touch
			w.lastPressAt = gtx.Now
			w.pointerPressPos[pe.PointerID] = pressPoint{pos: pe.Position.Round(), at: gtx.Now}
			if pe.Source == pointer.Touch {
				if len(w.touchPressPos) > 0 {
					// Second concurrent touch: remember the moment so
					// long-press guards see it even when this finger
					// releases within the same frame.
					w.multiTouchAt = gtx.Now
				}
				w.touchPressPos[pe.PointerID] = pe.Position.Round()
				w.touchKbd.noteWindowTouchPress(pe.PointerID)
			}
		case pointer.Move, pointer.Drag:
			w.lastCursorPos = pe.Position.Round()
		case pointer.Release:
			delete(w.touchPressPos, pe.PointerID) // active set: immediate
			w.pressCleanup = append(w.pressCleanup, pe.PointerID)
		case pointer.Cancel:
			// Gio broadcasts Cancel with a zero PointerID on pointer grabs
			// and WM_CANCELMODE — deleting only pe.PointerID would leave
			// the real touch IDs stranded in the map, and every later
			// touch would read as multi-touch, killing long-press. Clear
			// the whole active-touch set.
			clear(w.touchPressPos) // active set: immediate
			w.pressCancelAll = true
		}
	}

	// Not while the console covers it: the reply row's Cancel is a background
	// widget, and reading its clicks would put it in the focus traversal.
	if !w.consoleModalVisible() && !w.identityPanelVisible && w.playTerms == nil && (!googlePlayBuild || w.reportConfirm == nil) {
		w.handleReplyContextClicks(gtx)
	}
	w.handlePendingActions()
	// Before the actions: a menu opened this frame asks for its contact's
	// protection, and the items it draws read the answer.
	w.syncContactProtection()
	w.openDueNotices()
	w.handleActions(gtx)

	// Symmetric keyboard hide: when every editor of this window has lost
	// focus (tap on a button, chat, etc.), ask the keyboard we opened to
	// hide — Gio's ShowTextInput is a no-op on Windows in both directions.
	w.touchKbd.trackEditorFocus(gtx, w.anyEditorFocused(gtx))

	// Publish what THIS frame measures, at its end — deferred so it happens
	// however the function returns. The header yields on what the composer and
	// its label actually came out to; keyboardYieldingChrome below reads the
	// number the previous frame left, and endTailFrame explains why the frame
	// that measures a new one has to ask for the frame that uses it.
	defer w.touchKbd.endTailFrame(gtx)

	// Hand focus to the composer after a contact was picked. This used to sit
	// inside messageInputCard, which was fine until keyboardTailRow started
	// laying the composer out a second time to measure it: a one-shot action
	// performed during layout depends on how many times the layout runs, and
	// the measuring pass is deliberately unable to complete it (gtx.Execute is
	// dropped on a disabled source). It belongs to the frame, not to a widget,
	// so it runs here — once, whatever the layout does. It stays after
	// trackEditorFocus so noteExplicitEditorFocus still suppresses the NEXT
	// frame's dismiss evaluation, exactly as it did from inside the composer.
	//
	// Focusing a tag before the frame registers it is fine: the router only
	// drops focus at Frame time for tags the frame never mentioned, and the
	// composer is laid out below. What is NOT free is the move from the middle
	// of the frame to the top — see the invalidate at the end of this function.
	//
	// A context menu standing over the composer VOIDS the request instead of
	// postponing it, and does so here rather than at the setters. Here,
	// because every setter runs from inside a widget laid out BEFORE the menu
	// opens in the same frame — the row's Clickable completes at the top of
	// layoutRecipientButton while openMenu runs further down it, and the "⋯"
	// button is nested inside the row's own Clickable, so both fire — which
	// leaves the setters no menu to see. Voided rather than deferred, because
	// a request kept alive until the menu closes would hand focus to the
	// composer on the very frame restoreOnClose hands it back to the trigger.
	focusComposer, raiseKeyboard := consumeComposerFocus(w.focusComposerPending, w.composerKeyboardPending, w.contextMenuOpen())
	w.focusComposerPending = false
	w.composerKeyboardPending = false
	if focusComposer && w.playTerms == nil && !w.identityPanelVisible && !w.client.UserBlocks().Contains(w.snap.ActivePeer) {
		w.touchKbd.noteExplicitEditorFocus()
		gtx.Execute(key.FocusCmd{Tag: &w.messageEditor})
		if raiseKeyboard {
			// Touch-driven contact selection: FocusCmd alone won't raise the
			// keyboard on Windows, so ask explicitly.
			showTouchKeyboard(&w.touchKbd)
		}
	}

	// When the Windows touch keyboard overlaps this window, the keyboard
	// inset goes on layoutMain — the panel that actually carries the
	// composer — and not on the window padding here. The header and the
	// spacer under it yield together once what the keyboard leaves free is
	// too short to hold them and an input row both; the spacer has to go
	// with the header, because keeping it spends 6dp of exactly the strip
	// the composer is short of in the case this is for.
	//
	// keyboardYieldingChrome carries the argument for why the padding had
	// to move and why the yield is the part that does the work.
	inset := layout.Inset{
		Top:    unit.Dp(windowPadYDp),
		Bottom: unit.Dp(windowPadYDp),
		Left:   unit.Dp(windowPadXDp),
		Right:  unit.Dp(windowPadXDp),
	}
	// The viewer is not one more Stacked overlay beside the others: it covers
	// the console too (a thumbnail in the console's Files tab opens it), so
	// everything the window draws — the console included — goes underneath it
	// and is laid out with input disabled while it is up.
	dims := layout.Stack{}.Layout(gtx,
		layout.Expanded(func(gtx layout.Context) layout.Dimensions {
			if w.playTerms != nil {
				gtx = gtx.Disabled()
			}
			return w.layoutWindowSurfaces(w.disableUnderImageViewer(gtx), inset)
		}),
		layout.Stacked(w.layoutPlayTerms),
		layout.Stacked(func(gtx layout.Context) layout.Dimensions {
			if !w.imageViewerVisible() {
				return layout.Dimensions{}
			}
			return w.viewer().layout(gtx)
		}),
	)

	// Every one of the four places that raises focusComposerPending does it
	// from inside a widget — a contact tapped in the list — which happens
	// while this frame is being laid out, long after the block at the top has
	// run. Handling it therefore waits for the next frame, and nothing else
	// guarantees there will be one: Gio draws in response to input, and the
	// tap that set the flag has already been drawn. Ask for that frame, or the
	// composer would take focus (and on a touch tap raise the keyboard) only
	// whenever the user happened to move next. While the flag lived inside the
	// composer this could not arise — it was set and consumed in the same
	// frame, in list-then-composer order.
	if w.focusComposerPending {
		gtx.Execute(op.InvalidateCmd{})
	}
	return dims
}

// layoutWindowSurfaces draws the window itself and every overlay that lives
// inside it: the main panel, the two context menus, the language dropdown,
// identity details and the console.
//
// It was extracted from layout() when the image viewer arrived, because the
// viewer is the one surface that goes OVER all of these rather than beside
// them, and a stack of eight children where one of them disables the other
// seven reads as an accident.
func (w *Window) layoutWindowSurfaces(gtx layout.Context, inset layout.Inset) layout.Dimensions {
	return layout.Stack{}.Layout(gtx,
		layout.Expanded(func(gtx layout.Context) layout.Dimensions {
			gtx = w.disableUnderConsoleModal(gtx)
			if w.identityPanelVisible || w.pqDialogOpen() || w.reportConfirm != nil {
				gtx = gtx.Disabled()
			}
			return inset.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
				return layout.Flex{
					Axis: layout.Vertical,
				}.Layout(gtx,
					layout.Rigid(func(gtx layout.Context) layout.Dimensions {
						return keyboardYieldingChrome(gtx, &w.touchKbd, w.layoutUpdateBadge)
					}),
					// The inset can never exceed what this child is
					// given: while the chrome is drawn the yield test
					// has already established that the free strip holds
					// it with room to spare, and once it yields this
					// child gets the whole container, which bounds the
					// inset anyway.
					layout.Flexed(1, func(gtx layout.Context) layout.Dimensions {
						return layout.Inset{
							Bottom: keyboardInsetDp(gtx, &w.touchKbd),
						}.Layout(gtx, w.layoutMain)
					}),
				)
			})
		}),
		layout.Stacked(func(gtx layout.Context) layout.Dimensions {
			if w.contextMenuPeer.IsZero() {
				return layout.Dimensions{}
			}
			return w.layoutContextMenuOverlay(gtx)
		}),
		layout.Stacked(func(gtx layout.Context) layout.Dimensions {
			if w.msgContextMsg == nil {
				return layout.Dimensions{}
			}
			return w.layoutMsgContextMenuOverlay(gtx)
		}),
		layout.Stacked(func(gtx layout.Context) layout.Dimensions {
			if !w.identityPanelVisible {
				return layout.Dimensions{}
			}
			return w.layoutIdentityPanelOverlay(gtx)
		}),
		layout.Stacked(func(gtx layout.Context) layout.Dimensions {
			if !w.consoleModalVisible() {
				return layout.Dimensions{}
			}
			return w.layoutConsoleOverlay(gtx)
		}),
		layout.Stacked(w.layoutPQDialog),
	)
}

// disableUnderImageViewer takes input away from the window — the console
// included — while the image viewer covers it.
//
// Same mechanism as disableUnderConsoleModal, and the same two guarantees:
// nothing underneath declares a key.FocusFilter, so Tab has only the viewer's
// own controls to walk, and a press that lands beside the picture cannot
// reach a contact row through it.
func (w *Window) disableUnderImageViewer(gtx layout.Context) layout.Context {
	if !w.imageViewerVisible() {
		return gtx
	}
	return gtx.Disabled()
}

// disableUnderConsoleModal takes input away from the window while the console
// modal covers it.
//
// This is what keeps the keyboard inside the modal, and it works because Gio
// decides what Tab can reach from what each widget DECLARES: a widget lays out
// its key.FocusFilter through gtx.Event, and a disabled Source returns from
// gtx.Event without registering anything. Nothing under here is focusable for
// the frames it is disabled, so the focus traversal has only the modal's own
// widgets to walk.
//
// The alternative was a focus ring listing the modal's items, the way the
// context menus do it. It cannot work here: a menu has four rows, while the
// console's tabs carry a Copy button per history entry, a delete/download/
// restart set per file transfer, the donate rows and the recording controls.
// Enumerating them made everything NOT enumerated unreachable — a worse bug
// than the one it fixed. Removing what is outside scales; listing what is
// inside does not.
//
// It also settles the pointer half for free: a press on the contact list under
// the modal is refused here as well as by the shell's backdrop.
func (w *Window) disableUnderConsoleModal(gtx layout.Context) layout.Context {
	if !w.consoleModalVisible() {
		return gtx
	}
	return gtx.Disabled()
}

// composerDraft is the unsent state stashed per conversation: the message
// text and the path of a picked-but-not-yet-sent attachment.
type composerDraft struct {
	text         string
	attachedFile string
}

// SetText records the replaced text in Gio's undo history. Start each draft
// with a fresh history so Undo cannot bring back another chat's text or a
// sent message. The editor's address remains the same Gio focus tag.
func (w *Window) resetComposerText(text string) {
	w.messageEditor = widget.Editor{}
	if text != "" {
		w.messageEditor.Insert(text)
	}
}

// swapComposerDraftOnPeerChange saves the current composer (text + selected
// file) under the conversation being left and restores whatever was stashed
// for the newly opened conversation. A draft is only kept when something was
// actually typed or attached; an empty composer clears the slot so stale
// drafts do not linger. Runs every frame before handlePendingActions so the
// swap settles before any pending attachment delivery is applied.
func (w *Window) swapComposerDraftOnPeerChange() {
	peer := w.snap.ActivePeer
	if peer == w.draftPeer {
		return
	}

	// Stash the composer state we are leaving behind. Any typed character
	// counts (not just non-whitespace) so an in-progress line of spaces or
	// newlines is preserved, as is a picked-but-unsent attachment.
	text := w.messageEditor.Text()
	if text != "" || w.attachedFile != "" {
		if w.drafts == nil {
			w.drafts = make(map[domain.PeerIdentity]composerDraft)
		}
		w.drafts[w.draftPeer] = composerDraft{text: text, attachedFile: w.attachedFile}
	} else {
		delete(w.drafts, w.draftPeer)
	}

	// Restore (or clear) for the conversation we are entering.
	d := w.drafts[peer]
	w.resetComposerText(d.text)
	w.attachedFile = d.attachedFile
	// No attachGen bump here: async attachment deliveries (user picks and
	// failed-send restores) are routed by their target conversation in
	// applyPendingAttach, so a delivery for the peer we just left can no longer
	// clobber this slot — and bumping would wrongly reject a valid restore
	// whose only "staleness" was the user switching away and back.

	w.draftPeer = peer
	w.maybeResolveIdentityKeys(peer)
}

// maybeResolveIdentityKeys starts the on-demand key lookup for a freshly
// opened conversation whose partner has no usable box key yet (§4.9:
// opening the chat is what starts key discovery). The resolver itself is
// single-flight with a cooldown, so a repeated open costs nothing. The RPC
// persists a durable intent (disk), hence the goroutine.
func (w *Window) maybeResolveIdentityKeys(peer domain.PeerIdentity) {
	if peer.IsZero() || w.router == nil {
		return
	}
	if contact, ok := w.snap.NodeStatus.Contacts[peer.String()]; ok && contact.BoxKey != "" {
		return
	}
	go func() {
		ctx, cancel := w.uiOpContext()
		defer cancel()
		if _, err := w.router.ResolveUserIdentity(ctx, peer); err != nil {
			log.Debug().Err(err).Str("peer", peer.String()).Msg("identity_resolve_kick_failed")
		}
	}()
}

// setReplyContext sets (or, with nil, clears) the reply quote. Kept as a single
// mutation point for readability. The composer is cleared synchronously at
// send, so no revision bookkeeping is needed here.
func (w *Window) setReplyContext(m *service.DirectMessage) {
	w.replyToMsg = m
}

// clearReplyQuiet drops the reply quote. Alias of setReplyContext(nil), kept for
// call-site readability at navigational/external reset points.
func (w *Window) clearReplyQuiet() {
	w.replyToMsg = nil
}

// forgetPeerComposerState drops all composer bookkeeping for a conversation
// that has been removed, so re-adding the same identity does not resurrect its
// stashed draft text/file and the next peer swap cannot re-save it. When the
// removed conversation was the open one, the live composer (text, attachment,
// reply) is cleared too. Pending send records for the peer are dropped so a
// late completion cannot touch a rebuilt slot.
func (w *Window) forgetPeerComposerState(peer domain.PeerIdentity, wasActive bool) {
	// The dropped draft and retry entries were the last owners of any
	// picker staging copies they referenced — release them (no-op for
	// regular filesystem paths).
	if d, ok := w.drafts[peer]; ok {
		releaseStagedAttachment(d.attachedFile)
	}
	for _, fs := range w.failedSends[peer] {
		releaseStagedAttachment(fs.file)
	}
	delete(w.drafts, peer)
	delete(w.attachGen, peer)
	delete(w.failedSends, peer)
	delete(w.failedShown, peer)
	// Advance the forget-epoch so an in-flight file pick or restore whose
	// dialog/send started before this removal is dropped by applyPendingAttach
	// instead of resurrecting the deleted conversation's draft.
	if w.peerForgetEpoch == nil {
		w.peerForgetEpoch = make(map[domain.PeerIdentity]uint64)
	}
	w.peerForgetEpoch[peer]++
	if wasActive {
		w.resetComposerText("")
		releaseStagedAttachment(w.attachedFile)
		w.attachedFile = ""
		w.clearReplyQuiet()
	}
}

// resetConversationStateOnPeerChange gives back everything the window held
// FOR ONE CONVERSATION when the active one changes: the reply context, the
// message context menu, the per-message widget maps, and the decoded
// picture bitmaps.
//
// It runs every frame so that even switching to an empty chat (where no
// message bubbles are rendered) discards the previous peer's state.
//
// One place, because these are one fact — "the chat on screen is not the
// chat these belong to" — and a map that misses the switch is either a
// widget answering for the wrong message or memory nothing ever frees. The
// name says conversation and not reply for that reason: the reply was
// merely the first of them.
func (w *Window) resetConversationStateOnPeerChange() {
	peer := w.snap.ActivePeer
	if peer == w.lastChatPeer {
		return
	}
	w.clearReplyQuiet()
	w.msgContextMsg = nil
	if !w.identityPanelPeer.IsZero() && w.identityPanelPeer != peer {
		w.closeIdentityPanel()
	}
	w.chatJump = chatJump{}
	w.msgHighlight = msgHighlight{}
	// What was reported belongs to the conversation being left. The one being
	// entered reports from its own first layout, even if that happens to land
	// on the same position.
	w.chatReader = chatReader{}
	// The list position is the left conversation's — its indices are that
	// conversation's messages. The zero position is the end, which is where
	// an opened conversation is shown; carried over, it would lay the new
	// one out wherever the old one was scrolled, and the first report from
	// there would tell the router of a reader who never moved.
	w.chatList.Position = layout.Position{}
	// Reset ALL per-message widget caches HERE, at the top of layout,
	// rather than lazily inside messageSelectable(): the lazy reset ran
	// mid-frame, AFTER the first bubble had already registered its
	// rightClickState via event.Op — recreating the map then orphaned
	// that registered tag, and the first right-click/long-press after a
	// chat switch was delivered to a state no handler would ever read.
	w.messageSelectables = make(map[domain.MessageRef]*widget.Selectable)
	w.msgProtectionTips = make(map[domain.MessageRef]*component.TipArea)
	w.msgRightClick = make(map[domain.MessageRef]*rightClickState)
	w.replyQuoteTags = make(map[domain.MessageRef]*widget.Clickable)
	w.msgMenuBtns = make(map[domain.MessageRef]*widget.Clickable)
	w.msgReactionChips = make(map[domain.MessageRef]*ui.ReactionChipsState)
	// The buttons of file cards are per MESSAGE too, and were the family
	// nothing ever emptied: every attachment the process had ever drawn kept
	// a Clickable each, in every conversation, until it exited. Three of them
	// are shared with the console's Files tab, which lists other chats'
	// transfers — recreated here for the same reason the maps above are, and
	// at the same point: before any row of this frame has registered a tag
	// against the old pointer.
	w.thumbClickBtns = make(map[domain.MessageRef]*widget.Clickable)
	w.fileDownloadBtns = make(map[domain.MessageRef]*widget.Clickable)
	w.fileCancelDownloadBtns = make(map[domain.MessageRef]*widget.Clickable)
	w.fileRestartBtns = make(map[domain.MessageRef]*widget.Clickable)
	w.fileRevealBtns = make(map[domain.MessageRef]*widget.Clickable)
	w.fileOpenBtns = make(map[domain.MessageRef]*widget.Clickable)
	w.fileRowDeleteBtns = make(map[domain.MessageRef]*widget.Clickable)
	// And the bitmaps behind those previews, which are the actual weight —
	// up to 64MB of decoded pixels belonging to a chat that is no longer on
	// screen. The next conversation decodes its own; nothing here is a
	// picture the user is looking at.
	w.thumbCache.clear()
	// The reactions on screen belong to the conversation being left. Reloading
	// rather than clearing keeps the new conversation's chips from appearing a
	// frame late, which reads as them being added by the switch.
	w.reloadReactions()
	// And the conversation being ENTERED may already be known not to take
	// reactions — the refusal can have been learned while another chat was
	// open, and the event that carried it was consumed by that other chat.
	w.announceReactionsAreLocalOnly()
	// The per-message ⋯ buttons just recreated above are new pointers;
	// drop their cached rectangles so the map cannot accumulate entries
	// keyed by buttons that no longer exist.
	w.menuBtnRects = make(map[*widget.Clickable]image.Rectangle)
	// Nothing left to remember where the previous chat's pictures were: the
	// bitmaps they name were just given back.
	w.msgImagePaths = make(map[domain.MessageRef]string)
	w.lastChatPeer = peer
}

// dropStateOfRemovedMessages gives back what the window holds for messages
// the open conversation no longer has.
//
// This is the OTHER half of resetConversationStateOnPeerChange, and it
// exists because the peer does not change when history does: a message
// deleted here, one the peer deleted, or the whole thread wiped on either
// side all leave ActivePeer exactly where it was. Until this pass, the
// bitmaps of erased pictures — up to thumbnailCacheMaxBytes of them — sat
// in the cache until the user happened to switch chats.
//
// The live set is msgCacheByID, which rebuildMsgCache has just derived from
// the snapshot; a key that is not in it names a message that is gone. The
// pass therefore states a fact rather than applying a delta: it is
// idempotent, and a generation it skipped is corrected by the next one.
//
// The pass carries TWO obligations with different triggers, and that is why
// it is written as two steps rather than one condition. What the chat thread
// alone owns is settled once per DM generation, because that is the
// granularity at which the set of messages can change. The three file-card
// buttons the console's Files tab draws too can only be settled while it is
// closed — and closing it moves no generation, so a single generation gate
// would advance past them and never come back. What the console still owes
// is therefore remembered (sharedFileButtonsOwed) rather than inferred from
// the counter.
//
// Both steps take the CacheReady gate: an empty conversation that is merely
// still loading is not a conversation whose messages are gone. Same gate,
// same reason, as dropStaleReply.
//
// msgReactionState is deliberately absent: it is owned by reloadReactions,
// which replaces it wholesale from the database on the very event that
// carries a deletion, and a second writer here would be a second source of
// truth for the same rows.
func (w *Window) dropStateOfRemovedMessages() {
	// The debt stands for as long as the Files tab is open, whether or not
	// this conversation changed: while it is up it is putting keys of its
	// OWN into those three maps — other chats' transfers — and closing it
	// leaves them behind with nobody drawing them. Raised before the gate
	// below, because whether this conversation is readable says nothing
	// about what the console is writing.
	if w.consoleModalVisible() {
		w.sharedFileButtonsOwed = true
	}
	if !w.snap.CacheReady {
		return
	}
	// Re-read on every pass rather than captured with the obligation: the
	// live set is a fact about NOW, and a deferred step that applied an old
	// one would take away state a message re-delivered since has earned.
	live := w.msgCacheByID

	if w.prunedMsgGen != w.snap.DMGeneration {
		w.prunedMsgGen = w.snap.DMGeneration
		// The bitmaps first — they are the weight, and they are the one thing
		// here that cannot be recovered from the message id alone.
		for id, path := range w.msgImagePaths {
			if _, ok := live[id]; ok {
				continue
			}
			w.thumbCache.forget(path)
			if w.imageViewer != nil {
				w.imageViewer.tiles.forget(path)
			}
			delete(w.msgImagePaths, id)
		}
		// The ⋯ rectangles are keyed by the BUTTON, not by the message, so
		// they are dropped through the buttons that are about to go.
		for id, btn := range w.msgMenuBtns {
			if _, ok := live[id]; !ok {
				delete(w.menuBtnRects, btn)
			}
		}
		retainLiveMessages(w.messageSelectables, live)
		retainLiveMessages(w.msgProtectionTips, live)
		retainLiveMessages(w.msgRightClick, live)
		retainLiveMessages(w.replyQuoteTags, live)
		retainLiveMessages(w.msgMenuBtns, live)
		retainLiveMessages(w.msgReactionChips, live)
		retainLiveMessages(w.thumbClickBtns, live)
		retainLiveMessages(w.fileDownloadBtns, live)
		retainLiveMessages(w.fileRestartBtns, live)
		retainLiveMessages(w.fileRowDeleteBtns, live)
		w.sharedFileButtonsOwed = true
	}

	// The console's share, settled once it is closed and the chat thread is
	// their only writer again. With the console closed all along this runs
	// in the very same call — the flag is raised and lowered without a frame
	// in between, so nothing is deferred in the ordinary case. With it open,
	// the debt stands until it closes: that tab lists every peer's
	// transfers, so the open conversation is not authority over their keys,
	// and taking a button away from a row being drawn loses the press in
	// flight.
	if w.sharedFileButtonsOwed && !w.consoleModalVisible() {
		w.sharedFileButtonsOwed = false
		retainLiveMessages(w.fileCancelDownloadBtns, live)
		retainLiveMessages(w.fileRevealBtns, live)
		retainLiveMessages(w.fileOpenBtns, live)
	}
}

// retainLiveMessages drops every entry of a per-message map whose message
// is not in live. Deleting during a range is defined in Go, so this is one
// pass over the map and no allocation.
//
// Every widget and decoded-image association uses the same exact local
// message reference as the conversation cache.
func retainLiveMessages[V any](m map[domain.MessageRef]V, live map[domain.MessageRef]cachedMsg) {
	for id := range m {
		if _, ok := live[id]; !ok {
			delete(m, id)
		}
	}
}

// dropStaleReply clears the reply context when the quoted message no
// longer exists in the active conversation — the peer deleted it (a
// single message_delete or a full conversation wipe) while the user was
// still composing. Without this the composer keeps rendering a quote of
// a message that is gone and the eventual send fails reply-reference
// validation ("reply_to message not found in conversation"). The editor
// text is untouched: only the quote is dropped, matching the delete
// semantics everywhere else in the UI.
//
// The lookup rides msgCacheByID (rebuilt in rebuildMsgCache only when
// the snapshot generation changes), so the per-frame cost is one nil
// check + one map hit while a reply is active. Gated on CacheReady so a
// transiently empty snapshot mid conversation-load cannot wipe a reply
// that is still valid; the peer-switch case is already handled by
// resetConversationStateOnPeerChange above.
func (w *Window) dropStaleReply() {
	if w.replyToMsg == nil || !w.snap.CacheReady {
		return
	}
	if _, ok := w.msgCacheByID[messageRef(*w.replyToMsg)]; ok {
		return
	}
	w.clearReplyQuiet()
}

// dropStaleMsgMenu closes the message context menu when the message it acts on
// is no longer in the conversation. msgContextMsg holds a COPY taken when the
// menu opened, so nothing about it goes stale on its own; the row behind it
// does. An incoming message_delete, a peer-side wipe or a local clear removes
// the row while the overlay keeps offering actions for it: Reply would quote a
// message that is gone (focusing the composer and raising the keyboard on the
// way, only for dropStaleReply to drop the quote a frame later), and Delete
// would dispatch a delete command for an ID the conversation no longer has.
//
// Same mechanism and same gate as dropStaleReply just above, deliberately: one
// map hit per frame while a menu is open, and CacheReady keeps a transiently
// empty snapshot mid conversation-load from closing a menu that is still valid.
// The peer-switch case is already covered by
// resetConversationStateOnPeerChange.
//
// Called from layout() before every handler that reads msgContextMsg, so the
// clear is what those handlers see: handleReplyContextClicks and
// handleMsgContextMenuActions both open with a nil check and return, which is
// how a click already queued against the vanished row is discarded rather than
// acted on. The menu's focus contract needs no help — the close happens below
// layout's own closed-menu check, exactly like every other close, so
// restoreOnClose picks it up on the next frame, which the Invalidate asks for.
//
// The identity menu needs no twin of this. Its subject leaves only through
// RemovePeer, whose one caller is the confirmation inside that very menu, and
// that handler closes the menu itself.
func (w *Window) dropStaleMsgMenu() {
	if w.msgContextMsg == nil || !w.snap.CacheReady {
		return
	}
	if _, ok := w.msgCacheByID[messageRef(*w.msgContextMsg)]; ok {
		return
	}
	w.msgContextMsg = nil
	if w.window != nil {
		w.window.Invalidate()
	}
}

// Gio widgets are single-threaded — mutations MUST happen on the UI goroutine.
func (w *Window) handlePendingActions() {
	pa := w.router.ConsumePendingActions()

	// Drain ALL queued attachment updates (triggerFileAttach picks). Each
	// carries its target conversation and is routed by applyPendingAttach, so
	// draining the whole queue never lets one
	// peer's delivery displace another's. All w.attachedFile / w.attachGen
	// mutations stay on the UI goroutine.
	w.drainPendingAttach()

	// A failed TEXT send arrives here from the router (marshaled via
	// PendingActions since the send completes on a background goroutine). A
	// failed FILE send arrives over the pendingFailed channel. Both become
	// retriable failedSend entries — the composer is never touched.
	for _, r := range pa.ComposerRestore {
		// Drop the restore if the contact was removed while this text send was
		// in flight (its forget-epoch advanced past the one captured at send).
		if w.peerForgetEpoch[r.Peer] != r.Epoch {
			continue
		}
		w.addFailedSend(r.Peer, failedSend{body: r.Body, replyTo: r.ReplyTo})
	}
	for drained := false; !drained; {
		select {
		case m := <-w.pendingFailed:
			if w.peerForgetEpoch[m.peer] == m.epoch {
				w.addFailedSend(m.peer, failedSend{body: m.body, replyTo: m.replyTo, file: m.file})
			} else {
				// Contact removed while the failure was in flight: the
				// dropped entry was the last owner of the staged copy.
				releaseStagedAttachment(m.file)
			}
		default:
			drained = true
		}
	}
	// Only the router taking the reader to the end asks for it here — an open,
	// a click on the open conversation with unread waiting — and it ends a
	// jump to a quote that is still settling (see showConversationEnd). The
	// user's own send shows the end at the press (triggerSend), not when its
	// RPC answers. Arriving messages ask for no scroll at all: a reader
	// at the end stays pinned there by the list, and one reading further up is
	// left alone (see chat_reader.go).
	w.applyScrollToEnd(pa.ScrollToEnd)
	if !pa.RecipientText.IsZero() {
		w.recipientEditor.SetText(pa.RecipientText.String())
	}
}

// drainPendingAttach applies every attachment delivery currently queued on the
// pendingAttach channel (user picks, failed-send restores). Non-blocking: it
// returns as soon as the channel is empty. Runs on the UI goroutine.
func (w *Window) drainPendingAttach() {
	for {
		select {
		case msg := <-w.pendingAttach:
			w.applyPendingAttach(msg)
		default:
			return
		}
	}
}

// addFailedSend records an unsent message for retry. The composer is never
// touched. Empty entries (no body, no file) are ignored. Callers are
// responsible for the removed-contact guard: both the text (ComposerRestore)
// and file (pendingFailed) drains in handlePendingActions compare the send's
// captured forget-epoch against the peer's current one and skip a stale
// restore, so a failure for a since-deleted contact never reaches here. A
// peer absent from snap.Peers is NOT a drop reason — a Known-ID contact only
// enters snap.Peers after its first successful send, and its failures must
// still be retriable.
func (w *Window) addFailedSend(peer domain.PeerIdentity, fs failedSend) {
	if fs.body == "" && fs.file == "" {
		return
	}
	if w.failedSends == nil {
		w.failedSends = make(map[domain.PeerIdentity][]failedSend)
	}
	w.failedSends[peer] = append(w.failedSends[peer], fs)
}

// shownFailedPrefix splits a peer's failed sends into the entries the banner
// last rendered (the prefix the user saw) and the rest that arrived afterwards.
// Entries are only ever appended, so the shown set is always a leading prefix;
// the count is clamped in case the list shrank (e.g. contact removed).
func (w *Window) shownFailedPrefix(peer domain.PeerIdentity) (shown, unseen []failedSend) {
	list := w.failedSends[peer]
	n := w.failedShown[peer]
	if n > len(list) {
		n = len(list)
	}
	// Copy so the caller can reassign w.failedSends[peer] without aliasing the
	// backing array of the slice it is iterating.
	shown = append([]failedSend(nil), list[:n]...)
	unseen = append([]failedSend(nil), list[n:]...)
	return shown, unseen
}

// setFailedSends replaces a peer's failed-send list (deleting the key when
// empty). failedShown is reset to 0, NOT len(list): the replacement list has
// not been rendered yet, so nothing in it counts as "shown" until the next
// layoutFailedSends records the real count. This is what makes a second
// Retry/Dismiss click queued in the SAME frame a no-op instead of acting on
// the unseen tail the first click preserved.
func (w *Window) setFailedSends(peer domain.PeerIdentity, list []failedSend) {
	if len(list) == 0 {
		delete(w.failedSends, peer)
		delete(w.failedShown, peer)
		return
	}
	w.failedSends[peer] = list
	w.failedShown[peer] = 0
}

// retryFailedSends re-dispatches only the failed sends the banner actually
// showed (see shownFailedPrefix); entries that arrived after the last render
// stay in the banner. Each re-dispatch that fails again re-appends itself
// through the normal failure path.
func (w *Window) retryFailedSends(peer domain.PeerIdentity) {
	retrying, unseen := w.shownFailedPrefix(peer)
	if len(retrying) == 0 {
		return
	}
	if w.needsPlayTerms() {
		w.promptPlayTerms(func(layout.Context) {
			if shown, _ := w.shownFailedPrefix(peer); w.snap.ActivePeer == peer && slices.Equal(shown, retrying) {
				w.retryFailedSends(peer)
			}
		})
		return
	}
	// Retry is the user pressing send again: the end is shown at the press,
	// as for the composer (triggerSend), not when the send RPC answers.
	w.showConversationEnd()
	w.setFailedSends(peer, unseen)
	for _, fs := range retrying {
		if fs.file != "" {
			w.sendFileCore(peer, fs.file, fs.body, fs.replyTo)
			continue
		}
		outgoing := domain.OutgoingDM{Body: fs.body, ReplyTo: fs.replyTo, FromComposer: true, ComposerEpoch: w.peerForgetEpoch[peer]}
		if err := w.router.SendMessageAsync(peer, outgoing); err != nil {
			// Immediate rejection: keep it in the list to retry later.
			w.setFailedSends(peer, append(w.failedSends[peer], fs))
			switch {
			case errors.Is(err, service.ErrConversationDeleteInflight):
			case errors.Is(err, service.ErrRecipientKeysUnknown):
				w.router.SetSendStatus(w.t("status.recipient_keys_unknown"))
			default:
				w.router.SetSendStatus(w.t("status.send_failed", err.Error()))
			}
		}
	}
}

// dismissShownFailedSends clears only the entries the banner showed, keeping
// any that arrived after the last render (the user has not seen those yet).
func (w *Window) dismissShownFailedSends(peer domain.PeerIdentity) {
	shown, unseen := w.shownFailedPrefix(peer)
	// Dismissal discards the entries for good — release any staged
	// picker copies they were the last owners of.
	for _, fs := range shown {
		releaseStagedAttachment(fs.file)
	}
	w.setFailedSends(peer, unseen)
}

// applyPendingAttach commits a pendingAttachMsg to the composer. Must be
// called on the UI goroutine.
//
// The delivery is first routed to the conversation it belongs to (msg.peer).
// If that conversation is not the one currently open, the attachment is stored
// in that peer's draft rather than applied to the live composer — so a file
// picked in (or restored for) contact A never appears on contact B just because
// the user switched while the background dialog/send was in flight.
//
// Generation checks are PER-PEER (attachGen[msg.peer]): a user pick bumps its
// conversation's counter, so an in-flight restore for THAT conversation is
// invalidated — but an attachment action in a different chat never is. A
// restore is honored only when its captured generation still matches the
// target conversation's counter AND that conversation's attachment slot is
// empty, whether the slot is the open composer or a stashed draft.
func (w *Window) applyPendingAttach(msg pendingAttachMsg) {
	// Drop deliveries for a conversation removed since the pick/send started —
	// otherwise a late file-dialog result would resurrect a deleted contact's
	// draft. (Non-removed peers keep epoch 0/unchanged, so normal picks pass.)
	// The rejected delivery was the last owner of its staged copy (a user
	// pick just materialized it; a restore's retry entry is already gone).
	if w.peerForgetEpoch[msg.peer] != msg.epoch {
		releaseStagedAttachment(msg.path)
		return
	}
	if w.attachGen == nil {
		w.attachGen = make(map[domain.PeerIdentity]uint64)
	}
	if msg.peer != w.draftPeer {
		// Belongs to a conversation the user has left — stash into its draft.
		if w.drafts == nil {
			w.drafts = make(map[domain.PeerIdentity]composerDraft)
		}
		d := w.drafts[msg.peer]
		if !msg.restore {
			// User pick: authoritative for its conversation's draft. The
			// displaced attachment (if any) loses its last owner here.
			if d.attachedFile != msg.path {
				releaseStagedAttachment(d.attachedFile)
			}
			d.attachedFile = msg.path
			w.drafts[msg.peer] = d
			w.attachGen[msg.peer]++
		} else if w.attachGen[msg.peer] == msg.generation {
			// Failed-send restore into a since-left conversation's draft. Never
			// drop: attach the file only if the draft slot is free, and always
			// preserve the caption text (prepend if the draft already has some).
			if d.attachedFile == "" {
				d.attachedFile = msg.path
			} else if d.attachedFile != msg.path {
				// Slot occupied: the restored file has no owner left.
				releaseStagedAttachment(msg.path)
			}
			if msg.caption != "" {
				if d.text == "" {
					d.text = msg.caption
				} else {
					d.text = msg.caption + "\n" + d.text
				}
			}
			w.drafts[msg.peer] = d
		} else {
			// Stale restore (a newer pick bumped the generation): its
			// staged copy has no owner anymore.
			releaseStagedAttachment(msg.path)
		}
		return
	}
	if !msg.restore {
		// The displaced live-composer attachment loses its last owner.
		if w.attachedFile != msg.path {
			releaseStagedAttachment(w.attachedFile)
		}
		w.attachedFile = msg.path
		w.attachGen[msg.peer]++
		return
	}
	if msg.generation != w.attachGen[msg.peer] {
		releaseStagedAttachment(msg.path)
		return
	}
	if w.attachedFile == "" && w.messageEditor.Text() == "" {
		// Slot fully empty: replay the file and its caption for retry.
		w.attachedFile = msg.path
		if msg.caption != "" {
			w.messageEditor.SetText(msg.caption)
			end := w.messageEditor.Len()
			w.messageEditor.SetCaret(end, end)
		}
		return
	}
	// The user is already composing here (text and/or a new attachment). Do NOT
	// hijack that composition by re-attaching the old file or overwriting the
	// caption. Preserve the failed caption text losslessly by prepending it.
	// The restored file itself is dropped — release its staged copy.
	if w.attachedFile != msg.path {
		releaseStagedAttachment(msg.path)
	}
	if msg.caption != "" {
		if cur := w.messageEditor.Text(); cur == "" {
			w.messageEditor.SetText(msg.caption)
		} else {
			w.messageEditor.SetText(msg.caption + "\n" + cur)
		}
		end := w.messageEditor.Len()
		w.messageEditor.SetCaret(end, end)
	}
}

func (w *Window) handleActions(gtx layout.Context) {
	if d := w.playTerms; d != nil {
		w.handleBackNavigation(gtx)
		if w.playTerms == d {
			w.handlePlayTerms(gtx, d)
		}
		return
	}
	identityWasOpen := w.identityPanelVisible
	report := w.reportConfirm
	w.handleBackNavigation(gtx)
	if report != nil {
		if w.reportConfirm == report {
			w.handleReportConfirmation(gtx, openBrowser)
		}
		return
	}

	// The image viewer covers everything, the console included, so nothing
	// below it may be read for clicks — reading a widget is what puts it in
	// Gio's focus traversal, and Enter on a Send button nobody can see still
	// posts the draft. Same rule and same exception (Back, above) as the
	// console guard further down.
	if w.imageViewerVisible() {
		return
	}

	// The Console button comes first so that the frame which OPENS the modal
	// stops at the guard below too. Checking only at the top let that one
	// frame run on and register every other control for the next one.
	if !w.consoleModalVisible() && !identityWasOpen {
		for w.consoleButton.Clicked(gtx) {
			w.openConsoleModal(gtx)
		}
	}

	// While the console modal covers the window, none of the window's own
	// controls are there to be used — and reading them is not free. Clicked
	// registers the widget's key.FocusFilter, which is what puts it in Gio's
	// focus traversal, so draining Send or Attach here would keep them
	// Tab-reachable from inside the modal no matter that layoutMain is drawn
	// with input disabled. Enter on a focused Send would then post the hidden
	// draft.
	//
	// Back is the exception above: it is a key filter, not a widget, and it is
	// how the modal is dismissed on Android.
	if w.consoleModalVisible() {
		return
	}
	// A protection dialog covers the window the same way, and for the same
	// reason nothing under it is read.
	if w.pqDialogOpen() {
		return
	}

	if identityWasOpen {
		if w.identityPanelVisible {
			w.handleIdentityPanelActions(gtx)
		}
		return
	}
	w.handleIdentityPanelOpen(gtx)
	if w.identityPanelVisible {
		return
	}

	w.handleEmojiEscapeNavigation(gtx)

	w.handleUpdateButton(gtx, openBrowser)

	// Compact (single-pane) layout only: return from an open chat to the
	// contact list. The button is not laid out in the two-pane mode, so
	// this never fires there.
	for w.compactBackBtn.Clicked(gtx) {
		w.backToContactList(gtx)
	}

	// Only register input for controls that are visible in this chat.
	if w.client.UserBlocks().Contains(w.snap.ActivePeer) {
		w.handleChatUnblock(gtx)
	} else {
		w.handleComposerActions(gtx)
	}
	w.handleContactLinkPaste()

	w.handleContextMenuActions(gtx)
	w.handleMsgContextMenuActions(gtx)
	w.handlePQActions(gtx)
	// Reply set/cancel clicks are handled by handleReplyContextClicks earlier in
	// the frame (before handlePendingActions), not here.
}

func (w *Window) handleComposerActions(gtx layout.Context) {
	w.handleEmojiActions(gtx)

	for w.sendButton.Clicked(gtx) {
		w.triggerSend(gtx)
	}

	for w.failedRetryButton.Clicked(gtx) {
		w.retryFailedSends(w.draftPeer)
	}

	for w.failedDismissButton.Clicked(gtx) {
		w.dismissShownFailedSends(w.draftPeer)
	}

	for w.attachButton.Clicked(gtx) {
		w.triggerFileAttach()
	}

	for w.attachCancelBtn.Clicked(gtx) {
		// Explicit dismissal is the last reference to a staged picker
		// copy (no draft or retry entry holds it while it sits in the
		// live composer slot).
		releaseStagedAttachment(w.attachedFile)
		w.attachedFile = ""
		// Bump this conversation's generation so any in-flight attach delivery
		// is rejected — the user explicitly dismissed the attachment and must
		// not see it reappear later.
		if w.attachGen == nil {
			w.attachGen = make(map[domain.PeerIdentity]uint64)
		}
		w.attachGen[w.draftPeer]++
		if w.window != nil {
			w.window.Invalidate()
		}
	}

	w.handleComposerShortcuts(gtx, w.platformClipboardFile)
}

func (w *Window) handleContextMenuActions(gtx layout.Context) {
	if w.contextMenuPeer.IsZero() {
		return
	}

	if w.ctxMenuReport.Clicked(gtx) && w.peerMenuReportTag() != nil {
		w.closeEmojiSurfaces(gtx)
		w.reportConfirm = &reportConfirmation{peer: w.contextMenuPeer, list: layout.List{Axis: layout.Vertical}}
		w.reportConfirm.focus.open(&w.ctxMenuReport)
		if googlePlayBuild {
			w.reportConfirm.form = w.newReportForm()
			w.touchKbd.noteExplicitEditorFocus()
			w.handleReportForm(gtx, w.reportConfirm)
		}
		w.invalidate()
		return
	}

	if w.ctxMenuBlock.Clicked(gtx) && w.peerMenuBlockTag() != nil {
		peer := w.contextMenuPeer
		if w.setUserBlocked(peer, !w.client.UserBlocks().Contains(peer)) {
			w.closeEmojiSurfaces(gtx)
			w.closePeerMenu()
		}
		return
	}

	if w.ctxMenuCopy.Clicked(gtx) {
		gtx.Execute(clipboard.WriteCmd{
			Type: "text/plain",
			Data: io.NopCloser(strings.NewReader(w.contextMenuPeer.String())),
		})
		w.router.SetSendStatus(w.t("status.identity_copied"))
		w.contextMenuPeer = domain.PeerIdentity{}
		w.showDeleteConfirm = false
		w.showClearChatConfirm = false
		w.showAliasEditor = false
		if w.window != nil {
			w.window.Invalidate()
		}
		return
	}

	for w.ctxMenuAlias.Clicked(gtx) {
		w.showAliasEditor = true
		existing := ""
		if w.prefs != nil {
			existing = w.prefs.Alias(w.contextMenuPeer)
		}
		w.aliasEditor.SetText(existing)
		w.touchKbd.noteExplicitEditorFocus()
		gtx.Execute(key.FocusCmd{Tag: &w.aliasEditor})
		if pointerClickedThisFrame(&w.ctxMenuAlias, gtx) && w.touchDrivenInput(gtx) {
			// The menu item was TAPPED (not activated by Return/Space, which
			// records no press): focusing alone won't bring the keyboard up on
			// Windows (and a pending blur-hide may be closing it).
			showTouchKeyboard(&w.touchKbd)
		}
		if w.window != nil {
			w.window.Invalidate()
		}
	}

	if w.ctxMenuAliasSave.Clicked(gtx) {
		alias := strings.TrimSpace(w.aliasEditor.Text())
		if w.prefs != nil {
			w.prefs.SetAlias(w.contextMenuPeer, alias)
			_ = w.prefs.Save()
		}
		w.contextMenuPeer = domain.PeerIdentity{}
		w.showAliasEditor = false
		if w.window != nil {
			w.window.Invalidate()
		}
		return
	}

	for w.ctxMenuAliasCancel.Clicked(gtx) {
		w.showAliasEditor = false
		if w.window != nil {
			w.window.Invalidate()
		}
	}

	for w.ctxMenuDelete.Clicked(gtx) {
		w.showDeleteConfirm = true
		if w.window != nil {
			w.window.Invalidate()
		}
	}

	if w.ctxMenuDeleteConfirm.Clicked(gtx) {
		peer := w.contextMenuPeer
		w.contextMenuPeer = domain.PeerIdentity{}
		w.showDeleteConfirm = false

		// Capture the ordered recipient list before deletion so we can
		// pick the nearest neighbor for auto-selection in the UI layer.
		recipients := w.snapRecipients()
		removedIdx := -1
		for i, r := range recipients {
			if r == peer {
				removedIdx = i
				break
			}
		}

		wasActive, err := w.router.RemovePeer(peer)
		if err != nil {
			w.router.SetSendStatus(w.t("status.delete_failed", err))
		}
		// Two different failures. A history delete that fails before
		// anything is touched leaves the contact where it was — the
		// composer state, the alias and the selection must stay with it.
		// A final sweep that fails leaves the contact GONE from the
		// sidebar, the cache and the trust store, and only its history in
		// doubt: stopping here would strand the draft, the attachment and
		// the alias of a conversation the user can no longer open, and
		// leave the deleted chat selected.
		if err != nil && !errors.Is(err, service.ErrHistorySweepFailed) {
			if w.window != nil {
				w.window.Invalidate()
			}
			return
		}

		// Drop every trace of this conversation's composer state so a later
		// re-add starts clean (no resurrected draft text/file) and the next
		// peer swap cannot re-save a draft for the peer just deleted.
		w.forgetPeerComposerState(peer, wasActive)
		// Including what the user was told about their app: a re-added contact
		// is a new conversation and hears it again if it is still true.
		w.forgetPeerReactionNotice(peer)

		// Remove saved alias together with the identity.
		if w.prefs != nil {
			w.prefs.SetAlias(peer, "")
			_ = w.prefs.Save()
		}

		if wasActive && removedIdx >= 0 && len(recipients) > 1 {
			remaining := make([]domain.PeerIdentity, 0, len(recipients)-1)
			remaining = append(remaining, recipients[:removedIdx]...)
			remaining = append(remaining, recipients[removedIdx+1:]...)
			nextIdx := removedIdx
			if nextIdx >= len(remaining) {
				nextIdx = len(remaining) - 1
			}
			w.router.SelectPeer(remaining[nextIdx])
			w.recipientEditor.SetText(remaining[nextIdx].String())
			w.focusComposerPending = true
		}

		if w.window != nil {
			w.window.Invalidate()
		}
		return
	}

	for w.ctxMenuDeleteCancel.Clicked(gtx) {
		w.showDeleteConfirm = false
		if w.window != nil {
			w.window.Invalidate()
		}
	}

	// "Delete chat for both sides" — opens its own confirm step. Mirrors
	// the "Delete identity" two-click flow above; kept as a separate
	// state flag so the user can see at a glance which destructive
	// action they are about to confirm (the two share the menu card
	// surface).
	for w.ctxMenuClearChat.Clicked(gtx) {
		w.showClearChatConfirm = true
		if w.window != nil {
			w.window.Invalidate()
		}
	}

	if w.ctxMenuClearChatConfirm.Clicked(gtx) {
		peer := w.contextMenuPeer
		w.contextMenuPeer = domain.PeerIdentity{}
		w.showClearChatConfirm = false

		// No reachability check: the local thread is erased the
		// moment the wipe runs, and the peer's half is a durable
		// request the scheduler carries until they answer. Refusing
		// here would leave the user staring at a conversation they
		// asked to destroy because somebody else is offline.
		w.dispatchConversationDeleteAsync(peer)

		if w.window != nil {
			w.window.Invalidate()
		}
		return
	}

	for w.ctxMenuClearChatCancel.Clicked(gtx) {
		w.showClearChatConfirm = false
		if w.window != nil {
			w.window.Invalidate()
		}
	}
}

// Handle selection, clipboard and send together, in key order. Gio can
// report letters in the active layout (Ф/С/Ч/М on a Russian keyboard).
// Match exact modifiers so Shift+Enter still inserts a newline in Gio.
func (w *Window) handleComposerShortcuts(gtx layout.Context, readFile func() (string, error)) {
	editor := &w.messageEditor
	if w.composerKeyFilters == nil {
		w.composerKeyFilters = []event.Filter{
			key.Filter{Focus: editor, Name: key.NameEnter},
			key.Filter{Focus: editor, Name: key.NameReturn},
		}
		for _, name := range []key.Name{"A", "Ф", "C", "С", "X", "Ч", "V", "М"} {
			w.composerKeyFilters = append(w.composerKeyFilters, key.Filter{Focus: editor, Name: name, Required: key.ModShortcut})
			if key.ModShortcut != key.ModCtrl {
				w.composerKeyFilters = append(w.composerKeyFilters, key.Filter{Focus: editor, Name: name, Required: key.ModCtrl})
			}
		}
	}
	canSubmit := true
	for {
		ev, ok := gtx.Event(w.composerKeyFilters...)
		if !ok {
			break
		}
		ke, ok := ev.(key.Event)
		if !ok || ke.State != key.Press || w.contextMenuOpen() {
			continue
		}
		switch ke.Name {
		case "A", "Ф":
			editor.SetCaret(editor.Len(), 0)
		case "C", "С", "X", "Ч":
			if text := editor.SelectedText(); text != "" {
				gtx.Execute(clipboard.WriteCmd{Type: "application/text", Data: io.NopCloser(strings.NewReader(text))})
				if ke.Name == "X" || ke.Name == "Ч" {
					editor.Delete(1)
				}
			}
		case "V", "М":
			// A rejected paste leaves the old attachment in place. Text
			// arrives in a later frame. Drain Enter without sending stale
			// content in either case.
			if !w.pasteIntoComposer(gtx, readFile) {
				canSubmit = false
			}
		case key.NameEnter, key.NameReturn:
			if canSubmit {
				w.triggerSend(gtx)
			}
		}
	}
}

// triggerSend sends what the composer holds.
//
// It takes the frame context because sending ENDS the composing gesture, and
// the emoji surfaces that gesture put on screen have to come down with it —
// closing them is focus and keyboard work, which only exists on a frame.
func (w *Window) triggerSend(gtx layout.Context) {
	// Before the send and not after it: every branch below returns somewhere,
	// and a picker left standing over a sent message is the same wrong state
	// whether the send succeeded, was blocked by a wipe, or turned out to be a
	// contact link.
	w.closeEmojiSurfaces(gtx)

	to := domain.PeerIdentityFromWire(strings.TrimSpace(w.snap.ActivePeer.String()))
	if to.IsZero() {
		to = domain.PeerIdentityFromWire(strings.TrimSpace(w.recipientEditor.Text()))
	}

	if w.client.UserBlocks().Contains(to) {
		return
	}

	// Synchronous composer barrier while a wipe is
	// in flight for this peer. The service layer also rejects the
	// send via ErrConversationDeleteInflight (see SendMessageAsync /
	// SendFileAnnounce), but checking here saves the file-attach
	// path from clearing the attachment and spinning up
	// prepareFileForTransmit only to fail later with a generic
	// "file prepare failed" status that does not explain why.
	if !to.IsZero() && w.router.IsConversationDeletePending(to) {
		w.router.SetSendStatus(w.t("status.compose_blocked_during_wipe"))
		return
	}

	body := strings.TrimSpace(w.messageEditor.Text())
	if w.attachedFile == "" {
		if body == "" {
			return
		}
		// Importing a contact link does not send anything.
		if contactlink.IsContactLink(body) {
			if w.importContactLink(body) {
				w.resetComposerText("")
			}
			return
		}
	}
	if w.needsPlayTerms() {
		if !to.IsZero() {
			w.promptComposerTerms()
		}
		return
	}
	if w.attachedFile != "" {
		// At the press, as for text below.
		w.showConversationEnd()
		w.triggerFileSend(to)
		return
	}

	outgoing := domain.OutgoingDM{Body: body, FromComposer: true, ComposerEpoch: w.peerForgetEpoch[to]}
	if w.replyToMsg != nil {
		outgoing.ReplyTo = domain.MessageID(w.replyToMsg.ID)
	}
	// At the press, which is the user's act — not when the send RPC answers,
	// by which time they may have jumped to a quote or scrolled up, and that
	// later act is theirs to keep. The list, at its end, then shows the
	// message as it lands.
	w.showConversationEnd()
	if err := w.router.SendMessageAsync(to, outgoing); err != nil {
		// Immediate rejection: keep the composer intact so the user can retry.
		// Outgoing barrier while a wipe is in progress for this peer
		// — render a localised hint so the user understands the input is
		// intentionally blocked until the wipe terminates.
		if errors.Is(err, service.ErrConversationDeleteInflight) {
			w.router.SetSendStatus(w.t("status.compose_blocked_during_wipe"))
			return
		}
		// A keyless recipient is a waiting state, not a failure: the message
		// text survives in the composer and key discovery runs on its own.
		if errors.Is(err, service.ErrRecipientKeysUnknown) {
			w.router.SetSendStatus(w.t("status.recipient_keys_unknown"))
			return
		}
		w.router.SetSendStatus(w.t("status.send_failed", err.Error()))
		return
	}
	// Dispatched: clear the composer synchronously (UI goroutine). If the send
	// later fails on the background goroutine, the router hands the text back
	// via PendingActions.ComposerRestore, and handlePendingActions records it
	// as a retriable failedSend (surfaced in the "not sent" banner) rather than
	// re-filling the composer, which may have moved on to another conversation.
	w.resetComposerText("")
	w.clearReplyQuiet()
}

// triggerFileAttach opens the native file picker dialog via Gio explorer
// in a background goroutine (ChooseFile is blocking). The selected path
// is delivered to the UI goroutine via pendingAttach channel, drained in
// handlePendingActions — Window fields are never mutated from the
// background goroutine.
func (w *Window) triggerFileAttach() {
	if w.fileExplorer == nil {
		return
	}
	// Capture the conversation the pick belongs to now, on the UI goroutine,
	// before the blocking dialog runs. If the user switches away while the
	// dialog is open, applyPendingAttach routes the file to this peer's draft
	// rather than the composer that happens to be open when it resolves. The
	// forget-epoch lets applyPendingAttach drop the result if the conversation
	// is deleted while the dialog is open.
	pickPeer := w.snap.ActivePeer
	pickEpoch := w.peerForgetEpoch[pickPeer]
	go func() {
		// Same picker-phase rules as exportReceivedFile: outside the
		// UI-op gate (the dialog is unbounded in time), guarded by
		// pickerAllowed so a goroutine scheduled after DestroyEvent does
		// not open a dialog on a dying Activity.
		if !w.pickerAllowed("attach") {
			return
		}
		rc, err := w.fileExplorer.ChooseFile()
		if err != nil {
			// A dismissed picker is not an error and says nothing. Anything
			// else is, and it used to say nothing either — which is how a
			// picker that could not start on Android (its Java classes were
			// missing from the APK) presented as a button that does nothing
			// at all. See ANDROID_JAVA_PKGS in the Makefile.
			if !errors.Is(err, explorer.ErrUserDecline) {
				log.Error().Err(err).Msg("desktop: file picker failed")
				w.router.SetSendStatus(w.t("file.prepare_failed", err.Error()))
				w.invalidate()
			}
			return
		}
		// Picker done — everything below (materializeAttachment copies
		// the whole stream to disk, then the delivery) is real work that
		// shutdown must drain, so take a gate slot now. Mirrors the
		// export path. Refused means the app is exiting: drop the pick
		// instead of starting a copy that os.Exit would truncate.
		// Registered before the rc.Close defer so the slot is released
		// only after the stream is actually closed.
		if !w.beginUIOp() {
			_ = rc.Close()
			log.Warn().Msg("file attach dropped: shutdown in progress")
			return
		}
		defer w.endUIOp()
		defer func() { _ = rc.Close() }()

		// On desktop platforms the returned io.ReadCloser is *os.File,
		// which gives us the full path needed for SHA-256 hashing,
		// filename extraction, and copy to transmit directory. On
		// Android (and iOS) the explorer returns a content stream with
		// no filesystem path — materialize it into a temp file under
		// the app data dir so the rest of the pipeline sees a real path.
		var path string
		if f, ok := rc.(*os.File); ok {
			path = f.Name()
		} else {
			materialized, err := materializeAttachment(rc)
			if err != nil {
				w.router.SetSendStatus(w.t("file.prepare_failed", err.Error()))
				if w.window != nil {
					w.window.Invalidate()
				}
				return
			}
			path = materialized
		}

		// Deliver the pick to the UI goroutine via the buffered channel. It
		// carries pickPeer, so applyPendingAttach routes it to that
		// conversation (live composer or draft) regardless of what is open
		// when it is drained. The channel is generously buffered and fully
		// drained each frame, so a blocking send never displaces another
		// conversation's pending event.
		w.pendingAttach <- pendingAttachMsg{path: path, restore: false, peer: pickPeer, epoch: pickEpoch}
		if w.window != nil {
			w.window.Invalidate()
		}
	}()
}

// exportReceivedFile copies the stored file at path to a user-chosen
// destination, offering displayName in the save dialog. The two are
// separate on purpose: for OUTGOING files the on-disk path is a
// content-addressed transmit blob (<sha256>.ext), so deriving the name
// from the path would offer the user "<sha256>.pdf" instead of
// "report.pdf". Callers pass the announce payload's FileName; an empty
// displayName falls back to the path's base name.
//
// The copy goes through the platform save dialog (explorer.CreateFile
// — on Android the SAF ACTION_CREATE_DOCUMENT picker). This is the Android substitute for
// openFile/revealFileInDir: app-private storage is invisible to other
// apps and gogio ships no FileProvider, so a user-driven export is the
// supported way to hand a received document to the rest of the system.
// CreateFile blocks on the dialog — run everything on a background
// goroutine, mirroring triggerFileAttach.
func (w *Window) exportReceivedFile(path, displayName string) {
	if w.fileExplorer == nil || path == "" {
		return
	}
	go func() {
		// The picker phase runs OUTSIDE the UI-op gate on purpose:
		// CreateFile blocks until the user chooses a destination, which
		// can take minutes. Holding a gate slot across it would make
		// every shutdown with an open picker time out (12s) and go
		// unclean — while the phase itself touches no chatlog, no
		// router state and no disk of ours. The gate is taken for the
		// COPY, which is what must be drained.
		//
		// Bail out before doing any work if shutdown already began: this
		// goroutine may only get scheduled after DestroyEvent.
		if !w.pickerAllowed("export") {
			return
		}
		src, err := os.Open(path)
		if err != nil {
			w.router.SetSendStatus(w.t("file.export_failed", err.Error()))
			if w.window != nil {
				w.window.Invalidate()
			}
			return
		}
		defer func() { _ = src.Close() }()

		// exportFileName is platform-selected: the Android variant asks
		// the device MimeTypeMap (the registry Gio's exporter actually
		// uses) and appends ".bin" when the extension does not resolve —
		// an ACTION_CREATE_DOCUMENT intent without a valid type may find
		// no handler, and for app-private storage there is no other way
		// out. See open_android.go.
		name := strings.TrimSpace(displayName)
		if base := filepath.Base(name); name == "" || base == "." || base == string(filepath.Separator) {
			name = filepath.Base(path)
		} else {
			// Never let a peer-supplied name escape the picker's file
			// name field (path separators, traversal).
			name = base
		}

		// Last check before handing control to the platform picker; see
		// pickerAllowed for what this does and does not guarantee.
		if !w.pickerAllowed("export") {
			return
		}
		dst, err := w.fileExplorer.CreateFile(exportFileName(name))
		if err != nil {
			// Dialog dismissed — not an error worth surfacing.
			if !errors.Is(err, explorer.ErrUserDecline) {
				w.router.SetSendStatus(w.t("file.export_failed", err.Error()))
				if w.window != nil {
					w.window.Invalidate()
				}
			}
			return
		}

		// Destination chosen — from here on the operation writes bytes
		// and must be drained on shutdown.
		if !w.beginUIOp() {
			// Shutdown started while the picker was open: close the
			// (empty) destination and skip the copy rather than start
			// one that cannot finish.
			_ = dst.Close()
			log.Warn().Str("path", path).Msg("file export skipped: shutdown in progress")
			return
		}
		defer w.endUIOp()

		// Chunked copy so shutdown can interrupt it BETWEEN chunks: a
		// plain io.Copy is uncancellable, and exiting the process
		// mid-copy would leave a silently truncated document. The
		// gioui.org/x/explorer File is NOT safe for concurrent use, so
		// there is deliberately no out-of-band Close from another
		// goroutine — Close racing a Write drops JNI refs the Write is
		// still touching and can native-crash Gio's Android backend.
		// The stop check is therefore between chunks only: a Write or
		// Close BLOCKED inside a slow content provider cannot be
		// interrupted, and after the 12s drain os.Exit may cut it,
		// leaving a partial file (SAF exposes no delete-API for the
		// picked document). On a normal-speed provider the abort is
		// prompt; either way the destination is Closed on the copy
		// goroutine and the outcome is logged.
		stop := w.uiStop()
		buf := make([]byte, 256<<10)
		var copyErr error
		aborted := false
	copyLoop:
		for {
			select {
			case <-stop:
				aborted = true
				break copyLoop
			default:
			}
			n, rerr := src.Read(buf)
			if n > 0 {
				if _, werr := dst.Write(buf[:n]); werr != nil {
					copyErr = werr
					break copyLoop
				}
			}
			if rerr == io.EOF {
				break copyLoop
			}
			if rerr != nil {
				copyErr = rerr
				break copyLoop
			}
		}
		closeErr := dst.Close()
		if copyErr == nil {
			copyErr = closeErr
		}
		switch {
		case aborted:
			log.Warn().Str("path", path).Msg("file export aborted by shutdown; destination may be incomplete")
		case copyErr != nil:
			w.router.SetSendStatus(w.t("file.export_failed", copyErr.Error()))
		default:
			w.router.SetSendStatus(w.t("file.export_done"))
		}
		if w.window != nil {
			w.window.Invalidate()
		}
	}()
}

// triggerFileSend prepares the attached file and sends a file_announce DM.
// Any text in the message editor is included as the file caption (user-visible
// description alongside the file card).
func (w *Window) triggerFileSend(to domain.PeerIdentity) {
	if to.IsZero() {
		return
	}
	srcPath := w.attachedFile
	caption := w.messageEditor.Text()
	var replyTo domain.MessageID
	if w.replyToMsg != nil {
		replyTo = domain.MessageID(w.replyToMsg.ID)
	}
	// Clear the composer synchronously (UI goroutine). On failure the file is
	// NOT put back into the composer — it becomes a retriable failedSend entry.
	w.attachedFile = ""
	w.resetComposerText("")
	w.clearReplyQuiet()
	w.sendFileCore(to, srcPath, caption, replyTo)
}

// sendFileCore imports the file and sends a file_announce DM. Shared by the
// composer path (triggerFileSend) and retry (retryFailedSends); it reads no
// composer state, so it never touches the UI's editor. On any failure the send
// is recorded as a retriable failedSend via the pendingFailed channel.
func (w *Window) sendFileCore(to domain.PeerIdentity, srcPath, caption string, replyTo domain.MessageID) {
	if to.IsZero() {
		return
	}
	// Forget-epoch so a failure entry is dropped if this contact is deleted
	// while the send is in flight.
	sendEpoch := w.peerForgetEpoch[to]
	// Router removal generation captured BEFORE the (potentially seconds-long)
	// local file import below, so a delete during import abandons the send
	// instead of re-importing the contact and resurrecting it in the sidebar.
	sendPeerGen := w.router.PeerGeneration(to)
	w.router.SetSendStatus(w.t("file.sending"))

	// failFile records the failed file send for retry (marshaled to the UI
	// goroutine), instead of putting the file back into the composer. It runs on
	// a background goroutine — including the router's async onAsyncFailure
	// callback, which has no other repaint trigger — so it must schedule a frame
	// itself, otherwise the "not sent" banner would appear only on the next
	// unrelated redraw (heartbeat).
	failFile := func() {
		w.pendingFailed <- pendingFailedMsg{peer: to, body: caption, replyTo: replyTo, file: srcPath, epoch: sendEpoch}
		if w.window != nil {
			w.window.Invalidate()
		}
	}

	if !w.beginUIOp() {
		return
	}
	go func() {
		defer w.endUIOp()
		result, err := prepareFileForTransmit(
			w.client.StoreFileForTransmit,
			w.client.TransmitFileSize,
			w.client.RemoveUnreferencedTransmitFile,
			srcPath,
		)
		if err != nil {
			failFile()
			w.router.SetSendStatus(w.t("file.prepare_failed", err))
			if w.window != nil {
				w.window.Invalidate()
			}
			return
		}

		outgoing, err := buildFileAnnounceOutgoing(result, caption)
		if err == nil {
			// Preserve the reply context on the file DM (both first send and
			// retry); buildFileAnnounceOutgoing does not set it.
			outgoing.ReplyTo = replyTo
		}
		if err != nil {
			// Blob is stored but no token/mapping will ever reference it.
			w.client.RemoveUnreferencedTransmitFile(result.FileHash)
			failFile()
			w.router.SetSendStatus(w.t("file.prepare_failed", err))
			if w.window != nil {
				w.window.Invalidate()
			}
			return
		}

		// Fast short-circuit: if the contact was deleted while the file was
		// being imported/hashed, abandon the send WITHOUT running PrepareAndSend
		// (no network send, no ensureRecipientContact re-import). Drop the
		// prepared blob; do not restore the attachment (the conversation and its
		// composer state are gone).
		if w.router.PeerGeneration(to) != sendPeerGen {
			w.client.RemoveUnreferencedTransmitFile(result.FileHash)
			// No failedSend entry will be created and the composer slot
			// was cleared at trigger time — this goroutine held the last
			// reference to a staged picker copy.
			releaseStagedAttachment(srcPath)
			if w.window != nil {
				w.window.Invalidate()
			}
			return
		}

		meta := domain.FileAnnouncePayload{
			FileHash:    result.FileHash,
			FileName:    result.FileName,
			FileSize:    result.FileSize,
			ContentType: result.ContentType,
		}
		// Pass sendPeerGen (captured before the import) as the stale-send
		// baseline so the router's own guard measures against it, not against a
		// freshly captured generation — closing the TOCTOU between the check
		// above and the router capturing its baseline.
		// On settled async success the staged picker copy (if the source
		// was one) loses its last owner: the transmit store holds its own
		// blob and no retry entry exists. The failure callback must NOT
		// release it — the retry queue re-reads the source path.
		releaseStaged := func() {
			releaseStagedAttachment(srcPath)
		}
		if err := w.router.SendFileAnnounceFromComposerDone(to, outgoing, meta, failFile, releaseStaged, sendPeerGen); err != nil {
			// SendFileAnnounce failed synchronously (e.g. fileBridge == nil,
			// or a wipe started while
			// prepareFileForTransmit was running and tripped the outgoing
			// barrier) before the goroutine that calls PrepareAndSend
			// could take ownership. The blob has no ref and no pending —
			// clean it up.
			w.client.RemoveUnreferencedTransmitFile(result.FileHash)
			failFile()
			// The wipe-pending barrier is a deliberate refusal, not a
			// file-prep bug; surface the same status the text-send path
			// uses (compose_blocked_during_wipe) so the user sees the
			// real reason their attachment was not sent. Other errors
			// (genuine prep / transport failures) still fall through to
			// the generic "file.prepare_failed" overlay.
			if errors.Is(err, service.ErrConversationDeleteInflight) {
				w.router.SetSendStatus(w.t("status.compose_blocked_during_wipe"))
			} else {
				w.router.SetSendStatus(w.t("file.prepare_failed", err))
			}
		}
		if w.window != nil {
			w.window.Invalidate()
		}
	}()
}

// navigationDismissTarget identifies the top in-app surface handled by Back
// or Escape before navigation is allowed to reach the platform.
type navigationDismissTarget uint8

const (
	dismissNothing navigationDismissTarget = iota
	dismissImageViewer
	dismissPlayTerms
	dismissConsoleModal
	dismissIdentityPanel
	dismissMessageMenu
	dismissIdentityMenu
	dismissEmojiPicker
	dismissCompactChat
)

// topNavigationDismissTarget is the single source of truth for overlay priority
// shared by Back and Escape. It follows reverse draw order, then falls through
// to the non-modal picker and finally compact-chat navigation.
func (w *Window) topNavigationDismissTarget(gtx layout.Context) navigationDismissTarget {
	switch {
	case w.imageViewerVisible():
		return dismissImageViewer
	case w.playTerms != nil:
		return dismissPlayTerms
	case w.consoleModalVisible():
		return dismissConsoleModal
	case w.identityPanelVisible:
		return dismissIdentityPanel
	case w.msgContextMsg != nil:
		return dismissMessageMenu
	case !w.contextMenuPeer.IsZero():
		return dismissIdentityMenu
	case w.emojiPicker.visible:
		return dismissEmojiPicker
	case w.isCompactLayout(gtx) && !w.snap.ActivePeer.IsZero():
		return dismissCompactChat
	default:
		return dismissNothing
	}
}

// handleBackNavigation consumes the system Back key (Android hardware /
// gesture Back; XF86 Back keys on desktops route here too) while there
// is something in-app to dismiss, top-most first:
//
//  1. an open overlay, in REVERSE draw order — the overlays are Stacked
//     identity menu → message menu → my identity (see layout()), so identity
//     details close first, followed by the message menu and then the identity
//     menu (backing out of its confirmation / alias sub-views one step at a
//     time, exactly like Escape — reusing escapePeerMenu keeps the
//     focus-restore invariants of the menu machinery intact);
//  2. the non-modal emoji picker;
//  3. in the compact layout, an open chat — Back returns to the contact
//     list (DeselectPeer).
//
// The filter is registered ONLY while such a target exists: an
// unconsumed Back reaches the platform (Java_org_gioui_GioView_onBack
// sees processEvent return false) and closes the Activity — the expected
// behaviour on the contact list with nothing open. Overlay dismissal is
// not gated on the compact mode: menus overlay both layouts.
func (w *Window) handleBackNavigation(gtx layout.Context) {
	if w.topNavigationDismissTarget(gtx) == dismissNothing {
		return
	}
	for {
		ev, ok := gtx.Event(key.Filter{Name: key.NameBack})
		if !ok {
			break
		}
		ke, ok := ev.(key.Event)
		if !ok || ke.State != key.Press {
			continue
		}
		switch w.topNavigationDismissTarget(gtx) {
		case dismissImageViewer:
			w.escapeImageViewer()
		case dismissPlayTerms:
			w.dismissPlayTerms()
			return
		case dismissConsoleModal:
			w.escapeConsoleModal(gtx)
		case dismissIdentityPanel:
			w.closeIdentityPanel()
		case dismissMessageMenu:
			w.escapeMsgMenu()
		case dismissIdentityMenu:
			w.escapePeerMenu()
		case dismissEmojiPicker:
			w.closeEmojiPicker(gtx)
			w.dropEmojiToggleClicks(gtx)
		case dismissCompactChat:
			w.backToContactList(gtx)
		}
	}
}

// compactLayoutMaxDp is the width breakpoint for the single-pane layout.
// Below it the two-pane 30/70 split leaves the sidebar unusably narrow
// (~100dp on a 360dp phone), so the UI shows either the contact list or
// the open chat, with an explicit back affordance between them.
const compactLayoutMaxDp = 600

const desktopPanelRadius = unit.Dp(8)

// isCompactLayout reports whether the available width calls for the
// single-pane phone layout.
func (w *Window) isCompactLayout(gtx layout.Context) bool {
	return gtx.Constraints.Max.X < gtx.Dp(unit.Dp(compactLayoutMaxDp))
}

func (w *Window) layoutMain(gtx layout.Context) layout.Dimensions {
	status := w.snap.NodeStatus
	recipients := w.snapRecipients()
	compact := w.isCompactLayout(gtx)
	// Published for the contact rows below, which cannot ask it themselves
	// (see paneCompact).
	w.paneCompact = compact
	w.ensureSelectedRecipient(recipients, compact)

	if compact {
		return w.layoutMainCompact(gtx, status, recipients)
	}

	// At the single-pane breakpoint 30% would leave barely 180dp for
	// the identity, avatar, contact name and menu.
	sidebar := max(gtx.Dp(236), (gtx.Constraints.Max.X-gtx.Dp(6))*3/10)
	return layout.Flex{Gap: gtx.Dp(6)}.Layout(gtx,
		layout.Rigid(func(gtx layout.Context) layout.Dimensions {
			gtx.Constraints.Min.X, gtx.Constraints.Max.X = sidebar, sidebar
			return w.layoutContactsCard(gtx, status, recipients)
		}),
		layout.Flexed(1, func(gtx layout.Context) layout.Dimensions {
			return layoutPanel(gtx, layout.Inset{}, desktopPanelRadius, func(gtx layout.Context) layout.Dimensions {
				return w.layoutChatCard(gtx, w.layoutDesktopChatHeader)
			})
		}),
	)
}

// layoutMainCompact is the single-pane phone variant of layoutMain: the
// contact list when no conversation is active, the open chat otherwise. Which
// is why nothing on this layout may select a peer except the tap that means
// "open this chat" — see openMenu in layoutRecipientButton.
// Navigation back to the list goes through the header button
// (compactBackBtn → DeselectPeer, handled in handleActions). The
// keyboardTailRow wrappers mirror the two-pane layout: header and
// composer are the rows the touch keyboard must not cover. The contact-list
// pane also keeps the aggregate network badge pinned at the bottom: without
// the composer visible, compact layouts would otherwise hide the connection
// count entirely.
func (w *Window) layoutMainCompact(gtx layout.Context, status service.NodeStatus, recipients []domain.PeerIdentity) layout.Dimensions {
	if w.snap.ActivePeer.IsZero() {
		return layout.Flex{
			Axis: layout.Vertical,
		}.Layout(gtx,
			layout.Flexed(1, func(gtx layout.Context) layout.Dimensions {
				return w.layoutContactsCard(gtx, status, recipients)
			}),
			layout.Rigid(layout.Spacer{Height: unit.Dp(6)}.Layout),
			layout.Rigid(func(gtx layout.Context) layout.Dimensions {
				return w.layoutComposerFooter(gtx, status)
			}),
		)
	}

	return w.layoutChatCard(gtx, func(gtx layout.Context) layout.Dimensions {
		return layout.UniformInset(chatHeaderInset).Layout(gtx, func(gtx layout.Context) layout.Dimensions {
			return w.layoutChatHeader(gtx, true)
		})
	})
}

// layoutPendingDeletesCaption renders what this conversation still owes —
// messages waiting to be sent, messages waiting for the peer to delete.
//
// A deletion removes the bubble immediately, so once the user has
// clicked there is no message left to hang a per-row indicator on. This
// caption is the only place a request handed to an offline peer stays
// visible, which is why it lives in the header rather than in the
// transient status line: the status line is gone with the next event,
// and the request can outlive it by days.
func (w *Window) layoutPendingDeletesCaption(gtx layout.Context, peer domain.PeerIdentity) layout.Dimensions {
	caption := w.headerPendingCaption(peer)
	if caption == "" {
		return layout.Dimensions{}
	}
	lbl := material.Caption(w.theme, caption)
	lbl.Color = pqWaitingColor()
	lbl.MaxLines = 2
	return layout.Inset{Top: 4}.Layout(gtx, lbl.Layout)
}

// headerPendingCaption is the whole caption: what is still to be SENT and
// what is still to be DELETED, in that order, joined into one line.
//
// Both halves name themselves. A bare "2 · 3" — or even "2 waiting" — does
// not say which is which, and the two mean opposite things: one is work
// this node still owes the wire, the other is work the peer owes us.
func (w *Window) headerPendingCaption(peer domain.PeerIdentity) string {
	parts := make([]string, 0, 3)
	if queued := w.awaitingDeliveryCaption(peer); queued != "" {
		parts = append(parts, queued)
	}
	// What holds the queue, when it is the recipient's key: right after the
	// count it explains.
	if waiting := w.queueWaitingCaption(peer); waiting != "" {
		parts = append(parts, waiting)
	}
	if deletes := w.pendingDeletesCaption(peer); deletes != "" {
		parts = append(parts, deletes)
	}
	return strings.Join(parts, " ")
}

// awaitingDeliveryCaption is what the header says about messages the
// recipient does not have yet, or "" when there are none.
//
// Two kinds count, and the second is the reason the first is not enough. A
// `queued` message never reached the wire — the recipient was not there.
// A `sent` one did reach a writer, but no delivery receipt has come back,
// and after a few minutes that stops meaning "in flight" and starts
// meaning the same thing to the user: it has not arrived. The threshold
// keeps the ordinary case — a receipt is normally back in well under a
// second — from ever showing a number.
//
// The caption says NOT DELIVERED rather than "waiting to be sent", which
// would be false for the second kind: the node has handed that one over
// and is waiting for the answer. Not-delivered is the one sentence true of
// both, and it is also what makes the threshold's clock defensible — it
// runs from when the user wrote the message, not from a transition the
// snapshot does not carry, and "written N minutes ago and still not with
// them" is exactly the claim being made.
//
// Counted from the OPEN conversation's messages, which is all the header
// has: the snapshot carries statuses for the active peer only. That is
// also the only place this caption is drawn.
func (w *Window) awaitingDeliveryCaption(peer domain.PeerIdentity) string {
	if peer != w.snap.ActivePeer {
		return ""
	}
	me := w.snap.MyAddress
	now := time.Now()
	awaiting := 0
	for _, message := range w.snap.ActiveMessages {
		if message.Sender != me {
			continue
		}
		switch message.ReceiptStatus {
		case "queued", "retrying", string(domain.DeliveryStatusAwaitingKey):
			awaiting++
		case "sent":
			if now.Sub(message.Timestamp) >= staleSendThreshold {
				awaiting++
			}
		}
	}
	if awaiting == 0 {
		return ""
	}
	return w.tCount("chat.queue_pending", awaiting)
}

// staleSendThreshold is how long a message may sit at `sent` before the
// header counts it as still waiting. A receipt from a reachable recipient
// is normally back in under a second; minutes without one mean the send
// has not actually completed, whatever the tick said.
const staleSendThreshold = 3 * time.Minute

// pendingDeletesCaption is what the header says about deletions this peer
// still owes us, or "" when they owe none.
//
// A pending whole-thread wipe wins over the per-message count: it is the
// larger request and it subsumes them, so reporting "3 messages" while a
// wipe of the entire conversation is outstanding would understate what is
// waiting.
func (w *Window) pendingDeletesCaption(peer domain.PeerIdentity) string {
	state, ok := w.snap.Peers[peer]
	if !ok || state == nil {
		return ""
	}
	if state.PendingConversationDelete {
		return w.t("chat.wipe_pending")
	}
	if state.PendingDeletes == 0 {
		return ""
	}
	return w.tCount("chat.deletes_pending", state.PendingDeletes)
}

func (w *Window) layoutContactsCard(gtx layout.Context, status service.NodeStatus, recipients []domain.PeerIdentity) layout.Dimensions {
	// Rows the recipients list will be laid out with below — zero takes the
	// empty-state early return, which lays out no list. Recorded here rather
	// than at the list itself so that return cannot skip it: see
	// setMenuListItems. The digest is taken from THIS slice, the one the card
	// goes on to lay out, rather than re-derived from the snapshot, so it
	// cannot describe an order other than the one drawn; it is written before
	// setMenuListItems because that call re-checks the signature.
	w.contactsOrder = peerOrderDigest(recipients)
	w.setMenuListItems(&w.contactsItems, len(recipients))
	// The identity-search hits are the OTHER rows in this card that carry a ⋯
	// button, and they are resolved HERE, above the card, for the same reason
	// the count above is: the digest has to describe the rows that get laid
	// out, and it has to land before the first of them does — a keyboard or
	// Narrator activation is answered from menuBtnRects while they lay out.
	// Reading the editor at this point rather than inside the card's content
	// changes nothing, since both are before the editor lays out and takes this
	// frame's keystrokes.
	searchResults := w.resolveIdentitySearchRows(status, recipients)

	inset := layout.Inset{Top: chatHeaderInset, Left: unit.Dp(8), Right: unit.Dp(8), Bottom: unit.Dp(8)}
	radius := desktopPanelRadius
	if w.paneCompact {
		inset.Top = unit.Dp(12)
		radius = 0
	}
	return layoutPanel(gtx, inset, radius, func(gtx layout.Context) layout.Dimensions {
		children := []layout.FlexChild{
			layout.Rigid(func(gtx layout.Context) layout.Dimensions {
				return w.layoutMyIdentityButton(gtx, len(recipients))
			}),
			layout.Rigid(layout.Spacer{Height: unit.Dp(4)}.Layout),
			layout.Rigid(func(gtx layout.Context) layout.Dimensions {
				return w.identitySearchCard(gtx, status, searchResults)
			}),
			layout.Rigid(layout.Spacer{Height: unit.Dp(12)}.Layout),
			layout.Rigid(w.layoutKnownIdentitiesHeader),
			layout.Rigid(layout.Spacer{Height: unit.Dp(8)}.Layout),
		}

		if len(recipients) == 0 {
			children = append(children, layout.Rigid(func(gtx layout.Context) layout.Dimensions {
				label := material.Body1(w.theme, w.t("clients.empty"))
				label.Color = color.NRGBA{R: 165, G: 177, B: 194, A: 255}
				return label.Layout(gtx)
			}))
			return layout.Flex{Axis: layout.Vertical}.Layout(gtx, children...)
		}

		list := material.List(w.theme, &w.contactsList)
		children = append(children, layout.Flexed(1, func(gtx layout.Context) layout.Dimensions {
			return list.Layout(gtx, len(recipients), func(gtx layout.Context, index int) layout.Dimensions {
				return w.layoutRecipientButton(gtx, status, recipients[index], true)
			})
		}))
		return layout.Flex{Axis: layout.Vertical}.Layout(gtx, children...)
	})
}

func (w *Window) layoutMyIdentityButton(gtx layout.Context, known int) layout.Dimensions {
	minHeight := min(gtx.Dp(unit.Dp(96)), gtx.Constraints.Max.Y)
	if gtx.Constraints.Min.Y < minHeight {
		gtx.Constraints.Min.Y = minHeight
	}
	border := widget.Border{
		Color:        color.NRGBA{R: 54, G: 69, B: 89, A: 255},
		CornerRadius: unit.Dp(10),
		Width:        unit.Dp(1),
	}
	return border.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
		button := material.ButtonLayout(w.theme, &w.myIdentityButton)
		button.Background = color.NRGBA{R: 22, G: 31, B: 42, A: 255}
		button.CornerRadius = unit.Dp(10)
		return button.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
			return layout.Inset{Top: unit.Dp(12), Bottom: unit.Dp(12), Left: unit.Dp(12), Right: unit.Dp(10)}.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
				return layout.Flex{Axis: layout.Horizontal, Alignment: layout.Middle}.Layout(gtx,
					layout.Rigid(func(gtx layout.Context) layout.Dimensions {
						side := gtx.Dp(unit.Dp(44))
						iconGTX := gtx
						iconGTX.Constraints.Min = image.Pt(side, side)
						iconGTX.Constraints.Max = image.Pt(side, side)
						defer clip.Ellipse(image.Rect(0, 0, side, side)).Push(gtx.Ops).Pop()
						ui.Fill(iconGTX, color.NRGBA{R: 25, G: 119, B: 67, A: 255})
						return layout.Center.Layout(iconGTX, func(gtx layout.Context) layout.Dimensions {
							return ui.Icon(gtx, w.fingerprintIcon, unit.Dp(25), color.NRGBA{R: 240, G: 250, B: 244, A: 255})
						})
					}),
					layout.Rigid(layout.Spacer{Width: unit.Dp(12)}.Layout),
					layout.Flexed(1, func(gtx layout.Context) layout.Dimensions {
						return layout.Flex{Axis: layout.Vertical}.Layout(gtx,
							layout.Rigid(func(gtx layout.Context) layout.Dimensions {
								label := material.Body1(w.theme, w.t("clients.my_identity"))
								label.Color = color.NRGBA{R: 247, G: 249, B: 252, A: 255}
								label.Font.Weight = 600
								label.MaxLines = 1
								return label.Layout(gtx)
							}),
							layout.Rigid(layout.Spacer{Height: unit.Dp(2)}.Layout),
							layout.Rigid(func(gtx layout.Context) layout.Dimensions {
								dims, _ := w.layoutMyIdentityAddress(gtx)
								return dims
							}),
							layout.Rigid(layout.Spacer{Height: unit.Dp(5)}.Layout),
							layout.Rigid(func(gtx layout.Context) layout.Dimensions {
								label := material.Caption(w.theme, w.t("clients.known", known))
								label.Color = color.NRGBA{R: 180, G: 194, B: 211, A: 255}
								label.MaxLines = 1
								return label.Layout(gtx)
							}),
						)
					}),
					layout.Rigid(layout.Spacer{Width: unit.Dp(8)}.Layout),
					layout.Rigid(func(gtx layout.Context) layout.Dimensions {
						return ui.Icon(gtx, w.chevronIcon, unit.Dp(22), color.NRGBA{R: 218, G: 228, B: 240, A: 255})
					}),
				)
			})
		})
	})
}

func (w *Window) layoutMyIdentityAddress(gtx layout.Context) (layout.Dimensions, widget.TextInfo) {
	// An address is an identifier: left to right in every interface language.
	gtx = leftToRight(gtx)
	style := material.Caption(w.theme, w.snap.MyAddress.String())
	textMacro := op.Record(gtx.Ops)
	paint.ColorOp{Color: color.NRGBA{R: 167, G: 181, B: 199, A: 255}}.Add(gtx.Ops)
	textMaterial := textMacro.Stop()
	label := widget.Label{WrapPolicy: text.WrapGraphemes}
	return label.LayoutDetailed(gtx, style.Shaper, style.Font, style.TextSize, style.Text, textMaterial)
}

func (w *Window) layoutKnownIdentitiesHeader(gtx layout.Context) layout.Dimensions {
	label := material.Caption(w.theme, strings.ToUpper(w.t("clients.known_title")))
	label.Color = color.NRGBA{R: 143, G: 158, B: 178, A: 255}
	return label.Layout(gtx)
}

// identitySearchState is what the window holds between frames about the
// address search: the answer, the question it answers, the node's discovery
// counter it was taken at, the question currently in flight, and the
// generation that lets a late reply tell whether it is still wanted.
type identitySearchState struct {
	answeredQuery   string
	answeredVersion uint64
	// answeredExcludes is the membership digest of the contacts the
	// request was made with. The node applies the exclusions, so an answer
	// describes one particular exclusion set and stops being true when that
	// set changes — removing a contact must put its address back into
	// the search, and neither the query nor the discovery counter moves
	// when it does.
	answeredExcludes uint64
	results          []domain.PeerIdentity
	// pending* describe the request in flight, so a frame can tell "the
	// question I am about to ask is already being asked" from "the question
	// changed while a stale one is still running".
	pending         string
	pendingVersion  uint64
	pendingExcludes uint64
	gen             uint64
}

// identitySearchMaxRows caps how many search hits get a row. The cap belongs to
// resolveIdentitySearchRows and not to the card, because it has to be applied to
// the same slice the digest is taken from: a cap in the card would let the rows
// actually drawn disagree with the signature guarding their cached rectangles.
const identitySearchMaxRows = 4

// identitySearchTextTopInset compensates for the editor's font metrics so its
// visible glyphs, rather than its line box, align with the search icon.
const identitySearchTextTopInset = unit.Dp(2)

// resolveIdentitySearchRows returns the identity-search hits this frame will lay
// out, and records them in the menu-rect signature.
//
// The recording is the point, and it closes a real hole. searchKnownIdentities
// sorts its output by identity, so editing the query does not merely lengthen or
// shorten the list — it can put a different hit in a given row while the count,
// the row heights, both scroll Positions, the contacts digest and the window
// size all stay exactly as they were. These rows carry the per-contact ⋯
// buttons (layoutRecipientButton), whose rectangles menuBtnRects caches by
// button identity, so without this a keyboard or Narrator activation after a
// query change would open a real menu at the coordinates of a row that has
// since moved. See menuRectSig.
func (w *Window) resolveIdentitySearchRows(status service.NodeStatus, recipients []domain.PeerIdentity) []domain.PeerIdentity {
	query := strings.TrimSpace(w.identitySearchEditor.Text())
	results := searchKnownIdentities(
		w.identitySearchMatches(query, status.KnownIDsVersion, recipients),
		status.ReachableIDs, recipients, w.snap.MyAddress, query,
	)
	if len(results) > identitySearchMaxRows {
		results = results[:identitySearchMaxRows]
	}
	w.searchOrder = peerOrderDigest(results)
	w.setMenuListItems(&w.searchItems, len(results))
	return results
}

// identitySearchMatches returns the node's answer for query, asking for it
// in the background when what is held does not answer it.
//
// It never blocks the frame. The address search used to be a filter over a
// list the status snapshot carried, so it cost nothing to run in layout and
// everything to maintain: the node republished the whole list on every
// identity it discovered. Now the question goes to the node, which means it
// has to leave the render path — a frame may not wait on an RPC, however
// local. So the frame draws what is already known (an answer for this query
// that may be one discovery old, or nothing at all on the first keystroke)
// and the reply invalidates the window when it lands.
//
// An answer is held against three things, all of which can make it untrue:
// the query, the node's discovery counter, and the membership digest of
// the contacts the answer was filtered against. The node applies those
// exclusions, so removing a contact must bring its address back into the
// search even though the query and the counter are exactly as they were.
//
// Answers to superseded questions are dropped: the request generation is
// compared on arrival, so a slow reply for a question the user has already
// moved past can never overwrite the current one, and the reply records the
// exclusion set it was ASKED with rather than whatever is current when it
// lands. A question with an in-flight request is not asked again while it
// is in flight, and one whose answer failed is not retried until something
// in the key changes — a render loop must not turn a persistent error into
// a request per frame.
func (w *Window) identitySearchMatches(query string, version uint64, recipients []domain.PeerIdentity) []domain.PeerIdentity {
	if query == "" {
		// The generation advances even here, so an answer already on its
		// way to a question the user has just erased is discarded on
		// arrival rather than left sitting in the state.
		w.identitySearchMu.Lock()
		w.identitySearch = identitySearchState{gen: w.identitySearch.gen + 1}
		w.identitySearchMu.Unlock()
		return nil
	}

	excludes := peerSetDigest(recipients)
	w.identitySearchMu.Lock()
	state := &w.identitySearch
	answered := state.answeredQuery == query &&
		state.answeredVersion == version &&
		state.answeredExcludes == excludes
	if answered || (state.pending == query && state.pendingExcludes == excludes && state.pendingVersion == version) {
		matches := state.results
		if state.answeredQuery != query {
			// In flight for this query, nothing held for it yet: draw no
			// rows rather than the previous query's.
			matches = nil
		}
		w.identitySearchMu.Unlock()
		return matches
	}
	state.gen++
	gen := state.gen
	state.pending = query
	state.pendingVersion = version
	state.pendingExcludes = excludes
	stale := state.results
	if state.answeredQuery != query {
		stale = nil
	}
	w.identitySearchMu.Unlock()

	ask := w.searchIdentities
	if ask == nil && w.router != nil {
		ask = w.router.SearchIdentities
	}
	if ask != nil && w.beginUIOp() {
		go func() {
			defer w.endUIOp()
			results, err := ask(query, recipients...)
			w.identitySearchMu.Lock()
			if w.identitySearch.gen == gen {
				w.identitySearch.pending = ""
				// Recorded even on failure, so the next frame does not ask
				// again for the same question; a new query, a new discovery
				// or a change to the contacts moves it on. The keys
				// stored are the ones the request was MADE with — an answer
				// describes the world it was asked about, not the one it
				// arrived in.
				w.identitySearch.answeredQuery = query
				w.identitySearch.answeredVersion = version
				w.identitySearch.answeredExcludes = excludes
				w.identitySearch.results = results
				if err != nil {
					w.identitySearch.results = nil
				}
			}
			w.identitySearchMu.Unlock()
			if err != nil {
				log.Debug().Err(err).Msg("identity_search_failed")
			}
			w.invalidate()
		}()
	} else {
		// Shutting down, or a window with nothing to ask (construction,
		// layout tests): nothing will answer, so do not leave the query
		// marked in flight.
		w.identitySearchMu.Lock()
		if w.identitySearch.gen == gen {
			w.identitySearch.pending = ""
		}
		w.identitySearchMu.Unlock()
	}
	return stale
}

// recordSearchRowAnchor notes where this frame is about to put the search hits.
//
// Gio hands a Rigid child of a vertical Flex a Max main-axis constraint equal
// to the space left beneath its top edge, so this number IS that edge, measured
// up from the bottom of the contacts card. It is the only readback an
// immediate-mode layout offers here — there is no transform to inspect — and it
// is enough, because every way the rows can move is a height change somewhere
// above them, and every such change lands in it. See menuRectSig for what it
// closes and what it does not.
//
// Zero rows records zero rather than the live constraint: with no rows there is
// no edge, and remembering one would clear the whole cache every time an empty
// search box drifted for reasons that moved nothing.
//
// The invalidation this triggers happens in the middle of the frame, which is
// safe and has to be: no ⋯ rectangle is captured before this point (the sidebar
// is the first column laid out, and these are its first rows), while a
// keyboard or Narrator activation dispatched from the rows below is answered
// out of menuBtnRects as they lay out.
func (w *Window) recordSearchRowAnchor(gtx layout.Context, rows int) {
	avail := 0
	if rows > 0 {
		avail = gtx.Constraints.Max.Y
	}
	w.searchAvail = avail
	w.invalidateStaleMenuRects()
}

// identitySearchCard lays out the search box and one row per hit. Every hit it
// is handed is laid out: the caller capped the slice and fingerprinted what it
// capped, and those two must describe the same rows.
func (w *Window) identitySearchCard(gtx layout.Context, status service.NodeStatus, results []domain.PeerIdentity) layout.Dimensions {
	return layout.Flex{Axis: layout.Vertical}.Layout(gtx,
		layout.Rigid(func(gtx layout.Context) layout.Dimensions {
			fieldHeight := min(gtx.Dp(unit.Dp(48)), gtx.Constraints.Max.Y)
			gtx.Constraints.Min.Y = fieldHeight
			gtx.Constraints.Max.Y = fieldHeight
			border := widget.Border{
				Color:        color.NRGBA{R: 55, G: 70, B: 91, A: 255},
				CornerRadius: unit.Dp(9),
				Width:        unit.Dp(1),
			}
			return border.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
				ui.FillRounded(gtx, color.NRGBA{R: 20, G: 29, B: 39, A: 255}, unit.Dp(9))
				return layout.Inset{Top: unit.Dp(11), Bottom: unit.Dp(11), Left: unit.Dp(12), Right: unit.Dp(12)}.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
					return layout.Flex{Axis: layout.Horizontal, Alignment: layout.Middle}.Layout(gtx,
						layout.Rigid(func(gtx layout.Context) layout.Dimensions {
							return ui.Icon(gtx, w.searchIcon, unit.Dp(20), color.NRGBA{R: 139, G: 158, B: 183, A: 255})
						}),
						layout.Rigid(layout.Spacer{Width: unit.Dp(10)}.Layout),
						layout.Flexed(1, func(gtx layout.Context) layout.Dimensions {
							return w.layoutIdentitySearchEditor(gtx)
						}),
					)
				})
			})
		}),
		layout.Rigid(func(gtx layout.Context) layout.Dimensions {
			if len(results) == 0 {
				w.recordSearchRowAnchor(gtx, 0)
				return layout.Dimensions{}
			}
			return layout.Inset{Top: unit.Dp(12)}.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
				// Record the actual top edge of the first result, after the gap
				// between the search field and its hits has been applied.
				w.recordSearchRowAnchor(gtx, len(results))
				return layout.Flex{Axis: layout.Vertical}.Layout(gtx, recipientsToChildren(results, func(gtx layout.Context, identity domain.PeerIdentity) layout.Dimensions {
					return w.layoutRecipientButton(gtx, status, identity, false)
				})...)
			})
		}),
	)
}

func (w *Window) identitySearchEditorStyle() material.EditorStyle {
	w.identitySearchEditor.SingleLine = true
	editor := material.Editor(w.theme, &w.identitySearchEditor, w.t("clients.search_placeholder"))
	editor.Color = color.NRGBA{R: 244, G: 247, B: 252, A: 255}
	editor.HintColor = color.NRGBA{R: 139, G: 153, B: 174, A: 255}
	editor.TextSize = unit.Sp(14)
	return editor
}

func (w *Window) layoutIdentitySearchEditor(gtx layout.Context) layout.Dimensions {
	return layout.Inset{Top: identitySearchTextTopInset}.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
		semantic.DescriptionOp(w.t("clients.search_label")).Add(gtx.Ops)
		// What is typed here is an identity, not a sentence: left to right in
		// every interface language, or the caret walks backwards through the
		// fingerprint being corrected.
		gtx = leftToRight(gtx)
		return editorTouchKeyboardArea(gtx, &w.touchKbdTags[1], &w.touchKbd, w.identitySearchEditorStyle().Layout)
	})
}

// The header and the list open the same menu, but return focus to the
// originating button. Opening it from the header never selects a peer.
func (w *Window) openPeerMenu(peer domain.PeerIdentity, pos image.Point, source *widget.Clickable) {
	w.clearReport()
	w.blockSaveFailed = false
	w.contextMenuPeer = peer
	w.contextMenuPos = pos
	w.showDeleteConfirm = false
	w.showClearChatConfirm = false
	w.showAliasEditor = false
	w.peerMenuFocus.open(source)
	w.composerKeyboardPending = false
}

func (w *Window) layoutRecipientButton(gtx layout.Context, status service.NodeStatus, fingerprint domain.PeerIdentity, contactRow bool) layout.Dimensions {
	btn := w.recipientButton(fingerprint)
	rc := w.recipientRightClickState(fingerprint)
	// On a compact sidebar the full localized label (for example,
	// "3 дня назад") must yield to the contact name. Screen readers still get
	// the complete last-online text from the row description below.
	showLastOnlineLabel := shouldShowContactLastOnlineLabel(gtx, contactRow) && !w.client.UserBlocks().Contains(fingerprint)

	return layout.Inset{Bottom: unit.Dp(8)}.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
		fpStr := fingerprint.String()

		// Detect right-click (secondary button) or touch long-press for
		// the context menu. Position comes from the window-level cursor
		// tracker (lastCursorPos) because card-local coordinates don't
		// account for scroll offset and nested layout transforms.
		openMenu := func(pos image.Point) {
			w.openPeerMenuFrom(gtx, fingerprint, pos, w.recipientMenuButton(fingerprint))
			// Two panes: auto-select this identity so the chat appears beside
			// the list the menu was opened from.
			//
			// One pane: NOT selected. There a selection is navigation — the
			// conversation REPLACES the contact list — so asking a contact for
			// its menu would carry the user into that contact's chat and leave
			// them there when the menu closed. Selecting also clears the unread
			// badge and sends seen receipts, which a chat nobody has looked at
			// must not do. Every item of this menu acts on contextMenuPeer
			// (copy, alias, delete identity, delete chat), so none of them
			// needs an active conversation.
			if !w.paneCompact {
				w.recipientEditor.SetText(fpStr)
				w.router.SelectPeer(fingerprint)
			}
		}
		slopPx := float32(gtx.Dp(longPressSlop))
		for {
			ev, ok := gtx.Event(pointer.Filter{
				Target: rc,
				Kinds:  pointer.Press | pointer.Release | pointer.Move | pointer.Drag | pointer.Cancel,
			})
			if !ok {
				break
			}
			pe, ok := ev.(pointer.Event)
			if !ok {
				continue
			}
			rc.handleTouchLongPress(pe, gtx.Now, slopPx, w.pressAnchor(pe))
			if pe.Kind == pointer.Press && pe.Buttons.Contain(pointer.ButtonSecondary) {
				rc.pressed = true
				rc.pressID = pe.PointerID
				// Anchor at THIS pointer's press position: lastCursorPos
				// may already belong to another pointer's later event.
				rc.pressCursor = w.pressAnchor(pe)
			}
			if pe.Kind == pointer.Cancel {
				// A grab or WM_CANCELMODE voided this press — a later
				// Release (possibly of another pointer) must not open the
				// menu at a stale position.
				rc.pressed = false
			}
			if pe.Kind == pointer.Release && rc.pressed && pe.PointerID == rc.pressID {
				// Bound to the pointer that armed the press: on a tablet a
				// finger releasing concurrently with a mouse/pen right-
				// click must not open the menu for it.
				rc.pressed = false
				openMenu(rc.pressCursor)
			}
		}
		w.cancelLongPressOnMultiTouch(rc)
		if rc.longPressTriggered(gtx) {
			openMenu(rc.pressCursor)
		}

		// Desktop nests the dots in the row, so Gio can deliver both clicks.
		// On phones the two targets are siblings with disjoint hit areas.
		menuBtn := w.recipientMenuButton(fingerprint)
		for menuBtn.Clicked(gtx) {
			openMenu(w.menuAnchorForClick(menuBtn, gtx))
		}

		for btn.Clicked(gtx) {
			// Menu open for THIS row, on this frame or the one before: either
			// the "⋯" click handled above, or the tail of a long-press — the
			// timer opens the menu while the finger is still down, and the
			// finger's Release then still completes this Clickable a frame
			// later. A normal tap dismisses any open menu on Press (clearing
			// contextMenuPeer) before its own Release fires, so it is never
			// caught here.
			menuOpenForPeer := !w.contextMenuPeer.IsZero() && w.contextMenuPeer.String() == fpStr
			if menuOpenForPeer {
				// This tap asked for the menu, so it is not also a request to
				// open the conversation: openMenu above has already done
				// whatever this layout wants selected, and the composer is left
				// alone — its focus would land under the overlay and its
				// keyboard would come up over it.
				continue
			}
			w.recipientEditor.SetText(fpStr)
			w.router.SetSendStatus(w.t("status.chat_selected"))
			w.router.SelectPeer(fingerprint)
			w.focusComposerPending = true
			// A touch tap on a contact means "I want to type to them": raise
			// the keyboard, because the FocusCmd below won't on Windows. A
			// mouse/keyboard selection leaves it down (touchDrivenInput is a
			// recency gate on the last touch press).
			if pointerClickedThisFrame(btn, gtx) && w.touchDrivenInput(gtx) {
				w.composerKeyboardPending = true
			}
		}

		bg := ui.PanelFill()
		selected := fingerprint == w.snap.ActivePeer
		if selected {
			bg = color.NRGBA{R: 35, G: 60, B: 90, A: 255}
		} else if btn.Hovered() || gtx.Focused(btn) {
			bg = color.NRGBA{R: 34, G: 46, B: 62, A: 255}
		}

		return w.contactRowButtons(gtx, btn, menuBtn, bg, func(gtx layout.Context) layout.Dimensions {
			// Register right-click tag inside the Clickable's clip area.
			// Clickable only handles ButtonPrimary, so ButtonSecondary
			// events propagate to our tag without conflict.
			event.Op(gtx.Ops, rc)

			// Tight padding matching the window-edge inset (Top/Bottom 4,
			// Left/Right 6) so the card content sits close to its border.
			dims := layout.Inset{Top: unit.Dp(4), Bottom: unit.Dp(4), Left: unit.Dp(6), Right: unit.Dp(6)}.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
				return layout.Flex{Axis: layout.Horizontal, Alignment: layout.Middle}.Layout(gtx,
					layout.Rigid(func(gtx layout.Context) layout.Dimensions {
						return w.layoutContactPresenceAvatar(gtx, status, fingerprint)
					}),
					layout.Rigid(layout.Spacer{Width: unit.Dp(8)}.Layout),
					layout.Flexed(1, func(gtx layout.Context) layout.Dimensions {
						return layout.Flex{Axis: layout.Vertical}.Layout(gtx,
							layout.Rigid(func(gtx layout.Context) layout.Dimensions {
								return layout.Flex{
									Axis:      layout.Horizontal,
									Spacing:   layout.SpaceBetween,
									Alignment: layout.Middle,
								}.Layout(gtx,
									layout.Flexed(1, func(gtx layout.Context) layout.Dimensions {
										// An alias when the contact has one and a
										// fingerprint when it does not; both answer
										// the same way, from their own content.
										name := w.peerDisplayName(fingerprint)
										title := material.Body1(w.theme, name)
										title.Color = color.NRGBA{R: 245, G: 247, B: 250, A: 255}
										title.Font.Weight = 600
										title.MaxLines = 1
										return title.Layout(directedByContent(gtx, name))
									}),
									layout.Rigid(func(gtx layout.Context) layout.Dimensions {
										if !contactRow {
											return layout.Dimensions{}
										}
										ps := w.snap.Peers[fingerprint]
										if ps == nil || ps.Unread == 0 {
											return layout.Dimensions{}
										}
										return layout.Inset{Left: unit.Dp(6)}.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
											return w.layoutUnreadBadge(gtx, ps.Unread)
										})
									}),
									layout.Rigid(func(gtx layout.Context) layout.Dimensions {
										if !showLastOnlineLabel {
											return layout.Dimensions{}
										}
										return layout.Inset{Left: unit.Dp(8)}.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
											return w.layoutContactLastOnline(gtx, status, fingerprint)
										})
									}),
									layout.Rigid(func(gtx layout.Context) layout.Dimensions {
										if isMobile {
											return layout.Dimensions{}
										}
										return layout.Inset{Left: 8}.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
											return w.menuDotsButton(gtx, menuBtn, color.NRGBA{R: 160, G: 175, B: 195, A: 255}, w.t("context.menu_button_contact"))
										})
									}),
								)
							}),
							layout.Rigid(layout.Spacer{Height: unit.Dp(4)}.Layout),
							layout.Rigid(func(gtx layout.Context) layout.Dimensions {
								preview := w.snapPreview(fingerprint)
								if strings.TrimSpace(preview) == "" {
									preview = fpStr
								}
								label := material.Body2(w.theme, ellipsize(preview, 44))
								label.Color = color.NRGBA{R: 187, G: 197, B: 212, A: 255}
								label.MaxLines = 1
								// The preview is somebody's message, and the
								// fingerprint standing in for a thread with none
								// is Latin, so one rule serves both.
								return label.Layout(directedByContent(gtx, preview))
							}),
						)
					}),
				)
			})
			if selected {
				stripe := image.Rect(0, gtx.Dp(6), gtx.Dp(3), dims.Size.Y-gtx.Dp(6))
				paint.FillShape(gtx.Ops, ui.MessageAuthorColor(true), clip.UniformRRect(stripe, gtx.Dp(2)).Op(gtx.Ops))
			}
			// DescriptionOp is deliberately emitted after every child in the
			// clickable area. Gio keeps one description per semantic area, so
			// avatar/timestamp descriptions emitted earlier would overwrite one
			// another depending on layout order.
			semantic.DescriptionOp(w.contactPresenceDescription(gtx.Now, status, fingerprint, contactRow)).Add(gtx.Ops)
			return dims
		})
	})
}

// The header, history and composer share a single fixed backdrop.
// Only the history scrolls. Its height yields to the composer and keyboard.
func (w *Window) layoutChatCard(gtx layout.Context, header layout.Widget) layout.Dimensions {
	gtx.Constraints.Min = gtx.Constraints.Max
	return layout.Background{}.Layout(gtx, ui.ChatWallpaper, func(gtx layout.Context) layout.Dimensions {
		return layout.Flex{Axis: layout.Vertical}.Layout(gtx,
			layout.Rigid(keyboardTailRow(&w.touchKbd, func(gtx layout.Context) layout.Dimensions {
				return ui.ChatHeaderBackdrop(gtx, header)
			})),
			layout.Flexed(1, w.layoutChatHistory),
			layout.Rigid(keyboardTailRow(&w.touchKbd, w.layoutComposerCard)),
		)
	})
}

func (w *Window) layoutChatHistory(gtx layout.Context) layout.Dimensions {
	recipient := w.snap.ActivePeer
	conversation := w.snap.ActiveMessages
	if recipient.IsZero() {
		conversation = nil
	}
	// Invalidate stale menu anchors even on frames without a list.
	w.setMenuListItems(&w.chatItems, len(conversation))

	return layout.UniformInset(8).Layout(gtx, func(gtx layout.Context) layout.Dimensions {
		if len(conversation) != 0 {
			return w.layoutConversation(gtx, recipient, conversation)
		}
		hint := w.t("chat.empty")
		switch {
		case recipient.IsZero():
			hint = w.t("chat.title") + "\n" + w.t("chat.choose")
		case !w.snap.CacheReady:
			hint = w.t("chat.loading")
		}
		return layout.Center.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
			return ui.Filled(gtx, ui.PanelFill(), 12, func(gtx layout.Context) layout.Dimensions {
				return layout.Inset{Top: 6, Bottom: 6, Left: 12, Right: 12}.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
					label := material.Body2(w.theme, hint)
					label.Alignment = text.Middle
					label.Color = ui.MessageStatusColor()
					return label.Layout(gtx)
				})
			})
		})
	})
}

func (w *Window) layoutComposerCard(gtx layout.Context) layout.Dimensions {
	if w.client.UserBlocks().Contains(w.snap.ActivePeer) {
		return w.layoutBlockedComposer(gtx)
	}
	w.chatUnblockPeer = domain.PeerIdentity{}
	recipient := w.snap.ActivePeer
	status := w.snap.NodeStatus
	sendStatus := w.snap.SendStatus
	maxInputHeight := max(gtx.Constraints.Max.Y/3-gtx.Dp(unit.Dp(76)), gtx.Dp(unit.Dp(62)))

	return layout.UniformInset(8).Layout(gtx, func(gtx layout.Context) layout.Dimensions {
		footerMacro := op.Record(gtx.Ops)
		footerDims := w.layoutComposerFooter(gtx, status)
		footerCall := footerMacro.Stop()
		footer := func(gtx layout.Context) layout.Dimensions {
			footerCall.Add(gtx.Ops)
			return footerDims
		}
		footerReserve := footerDims.Size.Y + gtx.Dp(unit.Dp(6))

		return layout.Flex{
			Axis: layout.Vertical,
		}.Layout(gtx,
			layout.Rigid(func(gtx layout.Context) layout.Dimensions {
				if sendStatus == "" {
					return layout.Dimensions{}
				}
				return w.layoutSendStatusRow(gtx, sendStatus)
			}),
			layout.Rigid(func(gtx layout.Context) layout.Dimensions {
				return w.layoutFailedSends(gtx)
			}),
			layout.Rigid(w.layoutQueuePlaque),
			layout.Rigid(func(gtx layout.Context) layout.Dimensions {
				return w.layoutReplyPreview(gtx)
			}),
			layout.Rigid(func(gtx layout.Context) layout.Dimensions {
				return w.messageInputCard(gtx, recipient, maxInputHeight, footerReserve)
			}),
			layout.Rigid(layout.Spacer{Height: unit.Dp(6)}.Layout),
			layout.Rigid(footer),
		)
	})
}

const (
	footerGap       = unit.Dp(12)
	networkPadding  = unit.Dp(8)
	networkIconGap  = unit.Dp(10)
	networkIconSize = unit.Dp(24)
)

func (w *Window) layoutComposerFooter(gtx layout.Context, status service.NodeStatus) layout.Dimensions {
	state, connected, total, pending := networkStatusSummary(status)
	label := w.t("compose.network_status", strings.ToUpper(state), connected, total, pending)
	if label == "compose.network_status" {
		label = "NET " + strings.ToUpper(state) + " | " + strconv.Itoa(connected) + "/" + strconv.Itoa(total) + " peers | " + strconv.Itoa(pending) + " pending"
	}
	breakdown := w.networkBreakdownText(status)
	statusRow := func(gtx layout.Context) layout.Dimensions {
		return w.layoutNetworkStatus(gtx, state, label, breakdown)
	}

	// Android used to get the network bar alone — the console was a second
	// app.Window there, which Android has no way to show. As a modal it is
	// reachable on every platform, so the button is laid out unconditionally.
	consoleButton := func(gtx layout.Context) layout.Dimensions {
		return layout.E.Layout(gtx, w.layoutConsoleButton)
	}
	// Fit the actual counters and translated button, independently of
	// whether the contact list is visible beside this conversation.
	measure := gtx
	measure.Constraints = layout.Constraints{Max: image.Pt(1<<20, 1<<20)}
	m := op.Record(gtx.Ops)
	textWidth := material.Caption(w.theme, label).Layout(directedByContent(measure, label)).Size.X
	if breakdown != "" {
		textWidth = max(textWidth, material.Caption(w.theme, breakdown).Layout(leftToRight(measure)).Size.X)
	}
	m.Stop()
	badgeWidth := textWidth + 2*gtx.Dp(networkPadding) + gtx.Dp(networkIconGap) + gtx.Dp(networkIconSize)
	consoleWidth := w.kit().ToolbarButtonWidth(measure, w.consoleToolbarButton())
	if badgeWidth+gtx.Dp(footerGap)+consoleWidth > gtx.Constraints.Max.X {
		gtx.Constraints.Min.X = gtx.Constraints.Max.X
		return layout.Flex{Axis: layout.Vertical}.Layout(gtx,
			layout.Rigid(w.layoutConsoleButton),
			layout.Rigid(layout.Spacer{Height: unit.Dp(6)}.Layout),
			layout.Rigid(statusRow),
		)
	}

	return layout.Flex{Axis: layout.Horizontal, Alignment: layout.Middle}.Layout(gtx,
		layout.Flexed(1, statusRow),
		layout.Rigid(layout.Spacer{Width: footerGap}.Layout),
		layout.Rigid(consoleButton),
	)
}

// Keep composer notices aligned even when their text is shorter than
// the input field. Only a visible notice reserves space above the editor.
func layoutComposerNotice(gtx layout.Context, fill color.NRGBA, body layout.Widget) layout.Dimensions {
	gtx.Constraints.Min.X = gtx.Constraints.Max.X
	return layout.Inset{Bottom: 4}.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
		return ui.Filled(gtx, fill, 6, func(gtx layout.Context) layout.Dimensions {
			return layout.UniformInset(6).Layout(gtx, body)
		})
	})
}

func (w *Window) layoutSendStatusRow(gtx layout.Context, statusText string) layout.Dimensions {
	return layoutComposerNotice(gtx, ui.ChipFill(false), func(gtx layout.Context) layout.Dimensions {
		label := material.Caption(w.theme, statusText)
		label.State = &w.sendStatusSelectable
		label.Color = ui.MessageStatusColor()
		label.SelectionColor = color.NRGBA{R: 72, G: 96, B: 140, A: 180}
		return label.Layout(directedByContent(gtx, statusText))
	})
}

func (w *Window) layoutNetworkStatus(gtx layout.Context, state, labelText, breakdownText string) layout.Dimensions {
	bg, fg := networkStateColors(state)

	return layout.UniformInset(unit.Dp(0)).Layout(gtx, func(gtx layout.Context) layout.Dimensions {
		inset := layout.Inset{Top: unit.Dp(4), Bottom: unit.Dp(4), Left: networkPadding, Right: networkPadding}
		macro := op.Record(gtx.Ops)
		dims := inset.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
			return layout.Flex{Axis: layout.Horizontal, Alignment: layout.Middle}.Layout(gtx,
				layout.Flexed(1, func(gtx layout.Context) layout.Dimensions {
					return layout.Flex{Axis: layout.Vertical}.Layout(gtx,
						layout.Rigid(func(gtx layout.Context) layout.Dimensions {
							label := material.Caption(w.theme, labelText)
							label.Color = fg
							// A translated phrase carrying counts: its own
							// first strong character decides, which leaves the
							// numbers as a left-to-right run inside it.
							return label.Layout(directedByContent(gtx, labelText))
						}),
						layout.Rigid(func(gtx layout.Context) layout.Dimensions {
							if strings.TrimSpace(breakdownText) == "" {
								return layout.Dimensions{}
							}
							return layout.Inset{Top: unit.Dp(2)}.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
								label := material.Caption(w.theme, breakdownText)
								label.Color = color.NRGBA{R: 214, G: 221, B: 232, A: 220}
								// H/D/S/R counters: telemetry, no language in
								// it at all.
								return label.Layout(leftToRight(gtx))
							})
						}),
					)
				}),
				layout.Rigid(layout.Spacer{Width: networkIconGap}.Layout),
				layout.Rigid(func(gtx layout.Context) layout.Dimensions {
					semantic.DescriptionOp(w.t("compose.network_security")).Add(gtx.Ops)
					return ui.Icon(gtx, w.shieldIcon, networkIconSize, fg)
				}),
			)
		})
		call := macro.Stop()
		defer clip.UniformRRect(image.Rectangle{Max: dims.Size}, gtx.Dp(unit.Dp(12))).Push(gtx.Ops).Pop()
		paint.ColorOp{Color: bg}.Add(gtx.Ops)
		paint.PaintOp{}.Add(gtx.Ops)
		call.Add(gtx.Ops)
		return dims
	})
}

// networkStatusSummary returns the aggregate network status for the main UI
// badge. The node layer is the single source of truth: when ProbeNode returns
// an AggregateStatus from fetch_aggregate_status, we use it directly.
// The local fallback is kept only for backward compatibility with older node
// versions that do not yet serve fetch_aggregate_status.
func networkStatusSummary(status service.NodeStatus) (string, int, int, int) {
	if as := status.AggregateStatus; as != nil {
		return as.Status, as.ConnectedPeers, as.TotalPeers, as.PendingMessages
	}

	// Fallback: local computation for backward compatibility.
	usable := 0  // healthy + degraded — can route messages
	stalled := 0 // connected at TCP level but not routing
	reconnecting := 0
	pending := 0

	for _, item := range status.PeerHealth {
		switch item.State {
		case "healthy", "degraded":
			usable++
		case "stalled":
			stalled++
		case "reconnecting":
			reconnecting++
		}
		pending += item.PendingCount
	}

	connected := usable + stalled
	total := connected + reconnecting

	switch {
	case total == 0:
		return "offline", 0, 0, pending
	case connected == 0:
		return "reconnecting", 0, total, pending
	case usable == 0:
		return "limited", connected, total, pending
	case usable == 1:
		return "limited", connected, total, pending
	case usable*2 < connected:
		return "warning", connected, total, pending
	default:
		return "healthy", connected, total, pending
	}
}

func (w *Window) networkBreakdownText(status service.NodeStatus) string {
	healthy := 0
	degraded := 0
	stalled := 0
	reconnecting := 0
	outbound := 0
	inbound := 0

	for _, item := range status.PeerHealth {
		switch item.State {
		case "healthy":
			healthy++
		case "degraded":
			degraded++
		case "stalled":
			stalled++
		case "reconnecting":
			reconnecting++
		}
		switch item.Direction {
		case "outbound":
			outbound++
		case "inbound":
			inbound++
		}
	}

	if healthy == 0 && degraded == 0 && stalled == 0 && reconnecting == 0 {
		return ""
	}

	text := w.t("compose.network_breakdown", healthy, degraded, stalled, reconnecting)
	if text == "compose.network_breakdown" {
		return "H " + strconv.Itoa(healthy) + " | D " + strconv.Itoa(degraded) + " | S " + strconv.Itoa(stalled) + " | R " + strconv.Itoa(reconnecting) + " | ↑" + strconv.Itoa(outbound) + " ↓" + strconv.Itoa(inbound)
	}
	return text
}

func networkStateColors(state string) (color.NRGBA, color.NRGBA) {
	switch state {
	case "healthy":
		return color.NRGBA{R: 36, G: 92, B: 63, A: 255}, color.NRGBA{R: 231, G: 255, B: 239, A: 255}
	case "limited", "warning":
		return color.NRGBA{R: 140, G: 110, B: 20, A: 255}, color.NRGBA{R: 255, G: 240, B: 180, A: 255}
	case "reconnecting":
		return color.NRGBA{R: 57, G: 67, B: 84, A: 255}, color.NRGBA{R: 231, G: 237, B: 246, A: 255}
	default: // offline, unknown
		return color.NRGBA{R: 51, G: 56, B: 66, A: 255}, color.NRGBA{R: 214, G: 221, B: 232, A: 255}
	}
}

func layoutComposerEditorContent(gtx layout.Context, lines int, content layout.Widget) layout.Dimensions {
	if lines <= 1 {
		return layoutVerticallyCentered(gtx, content)
	}
	return content(gtx)
}

const composerEditorLineHeight = unit.Sp(21)

func composerEditorStyle(theme *material.Theme, editor *widget.Editor, hint string) material.EditorStyle {
	style := material.Editor(theme, editor, hint)
	style.Color = color.NRGBA{R: 244, G: 247, B: 252, A: 255}
	style.SelectionColor = color.NRGBA{R: 44, G: 104, B: 174, A: 255}
	style.HintColor = color.NRGBA{R: 117, G: 130, B: 148, A: 255}
	style.TextSize = unit.Sp(15)
	style.LineHeight = composerEditorLineHeight
	// Gio otherwise applies its default 1.2 multiplier. The editor-height and
	// scrollbar arithmetic below deliberately budgets this exact fixed step.
	style.LineHeightScale = 1
	return style
}

// composerEditorMetrics sizes the editor in WHOLE lines. The growth steps are
// whole lines by construction, but the cap is not: it arrives as a third of
// the window minus the composer's chrome, and a 480dp window leaves 58px where
// two lines cost 42 — the remaining 16px draw the top slice of a third line
// that can never be read. Every window height produced one: 6px at 640dp,
// 12px at 720dp, 6px at 1080dp. So the cap is floored to the line step here,
// where visibleLines is computed from it, and the two cannot disagree about
// what fits.
//
// The floor never eats the last line: baseEditorHeight is the caller's own
// two-line minimum, so a cap below it was already being raised to it.
func composerEditorMetrics(totalLines, maxEditorHeight, baseEditorHeight, lineStep int) (editorHeight, visibleLines int, showScrollbar bool) {
	if lineStep <= 0 {
		lineStep = 1
	}
	maxEditorHeight = max(baseEditorHeight, maxEditorHeight/lineStep*lineStep)
	extraLines := max(0, totalLines-2)
	editorHeight = min(baseEditorHeight+extraLines*lineStep, maxEditorHeight)
	visibleLines = max(1, editorHeight/lineStep)
	return editorHeight, visibleLines, totalLines > visibleLines
}

// composerPickerHeight is the height the emoji picker may take under the
// editor, or 0 when what is left over cannot hold minHeight — the picker's own
// chrome plus one row of cells. Anything between the two would draw a clipped
// strip with no reachable cell in it, so the caller defers the picker rather
// than shrinking it past the point of being usable.
func composerPickerHeight(availableHeight, chromeHeight, editorHeight, footerReserve, minHeight, desiredHeight int) int {
	available := availableHeight - chromeHeight - editorHeight - footerReserve
	if available < minHeight {
		return 0
	}
	return min(desiredHeight, available)
}

func composerSendActionState(hasRecipient, deletePending, hasContent bool) (enabled bool, reasonKey string) {
	switch {
	case !hasRecipient:
		return false, "compose.select_first"
	case deletePending:
		return false, "compose.send_blocked_during_wipe"
	default:
		return hasContent, ""
	}
}

func (w *Window) messageInputCard(gtx layout.Context, recipient domain.PeerIdentity, maxInputHeight, footerReserve int) layout.Dimensions {
	borderColor := color.NRGBA{R: 52, G: 68, B: 89, A: 255}
	backgroundColor := color.NRGBA{R: 25, G: 31, B: 40, A: 255}
	editorBg := backgroundColor
	scrollTrack := color.NRGBA{R: 38, G: 46, B: 58, A: 255}
	scrollThumb := color.NRGBA{R: 112, G: 132, B: 164, A: 255}
	lineStep := gtx.Sp(composerEditorLineHeight)
	baseEditorHeight := 2 * lineStep

	// The card's own frame, named once: the measurement below and the layout
	// further down must describe the same box, and two copies of "1 and 8"
	// would be two chances to describe different ones.
	cardBorder := unit.Dp(1)
	cardPad := layout.Inset{Top: unit.Dp(2), Bottom: unit.Dp(5), Left: unit.Dp(8), Right: unit.Dp(8)}

	// Measure the attachment once at its final width so the picker and
	// editor budget for the same chip that is drawn above the input.
	var attachmentDims layout.Dimensions
	var attachmentCall op.CallOp
	if w.attachedFile != "" {
		attachmentGtx := gtx
		attachmentGtx.Constraints.Max.X = max(0, gtx.Constraints.Max.X-2*gtx.Dp(cardBorder)-gtx.Dp(cardPad.Left)-gtx.Dp(cardPad.Right))
		attachmentGtx.Constraints.Min.X = min(gtx.Constraints.Min.X, attachmentGtx.Constraints.Max.X)
		attachmentGtx.Constraints.Min.Y = 0
		macro := op.Record(gtx.Ops)
		attachmentDims = w.layoutAttachedFilePreview(attachmentGtx)
		attachmentCall = macro.Stop()
	}
	chromeHeight := attachmentDims.Size.Y + gtx.Dp(cardPad.Top) + gtx.Dp(cardPad.Bottom) + 2*gtx.Dp(cardBorder)

	line, _ := w.messageEditor.CaretPos()
	totalLines := max(line+1, strings.Count(w.messageEditor.Text(), "\n")+1)
	maxEditorHeight := maxInputHeight - chromeHeight
	editorHeight, visibleLines, showScrollbar := composerEditorMetrics(totalLines, maxEditorHeight, baseEditorHeight, lineStep)
	pickerHeight := 0
	if w.emojiPicker.visible {
		pickerHeight = w.emojiPickerRoom(gtx, chromeHeight, editorHeight, footerReserve)
	}
	// The card is drawn AT THE SIZE OF ITS CONTENT.
	//
	// It used to be given a height computed in advance — chrome + editor +
	// picker — and painted at exactly that, while the content inside was free
	// to need more. When it did, the content simply drew past the bottom
	// edge, over the border: that is why the outline disappeared under an
	// attachment. A height written beside the thing it is a height OF cannot
	// be kept in step with it, so there is no longer one: ui.Filled paints
	// each layer behind the size its content actually took, and what the
	// editor and the picker are budgeted against is measured above.
	//
	// cardPad's bottom is 5 and not 1 because that is what the card had: the
	// old estimate ran four points over the chrome it stood for, and the
	// difference was drawn as padding under the editor. It is stated as a
	// size the layout asks for now, instead of being the leftover of a number
	// that was wrong.
	return ui.Filled(gtx, borderColor, 18, func(gtx layout.Context) layout.Dimensions {
		return layout.UniformInset(cardBorder).Layout(gtx, func(gtx layout.Context) layout.Dimensions {
			return ui.Filled(gtx, backgroundColor, 17, func(gtx layout.Context) layout.Dimensions {
				return cardPad.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
					return layout.Flex{
						Axis: layout.Vertical,
					}.Layout(gtx,
						layout.Rigid(func(gtx layout.Context) layout.Dimensions {
							attachmentCall.Add(gtx.Ops)
							return attachmentDims
						}),
						layout.Rigid(func(gtx layout.Context) layout.Dimensions {
							return layout.Flex{
								Axis:      layout.Horizontal,
								Alignment: layout.Middle,
							}.Layout(gtx,
								layout.Rigid(func(gtx layout.Context) layout.Dimensions {
									return w.kit().ButtonFrame(gtx, &w.attachButton, ui.ButtonSecondary, unit.Dp(17), func(gtx layout.Context) layout.Dimensions {
										semantic.DescriptionOp(w.t("file.attach")).Add(gtx.Ops)
										return layout.UniformInset(unit.Dp(6)).Layout(gtx, func(gtx layout.Context) layout.Dimensions {
											return ui.Icon(gtx, w.attachIcon, unit.Dp(22), color.NRGBA{R: 157, G: 176, B: 201, A: 255})
										})
									})
								}),
								layout.Rigid(layout.Spacer{Width: unit.Dp(6)}.Layout),
								layout.Flexed(1, func(gtx layout.Context) layout.Dimensions {
									w.messageEditor.SingleLine = false
									w.messageEditor.Submit = false
									hint := w.t("compose.placeholder")
									if gtx.Constraints.Max.X < gtx.Sp(340) {
										hint = w.t("compose.placeholder_short")
									}
									editor := composerEditorStyle(w.theme, &w.messageEditor, hint)

									radius := gtx.Dp(unit.Dp(12))
									defer clip.UniformRRect(image.Rectangle{Max: image.Pt(gtx.Constraints.Max.X, editorHeight)}, radius).Push(gtx.Ops).Pop()
									return layout.Stack{}.Layout(gtx,
										layout.Expanded(func(gtx layout.Context) layout.Dimensions {
											gtx.Constraints.Min.Y = editorHeight
											gtx.Constraints.Max.Y = editorHeight
											ui.Fill(gtx, editorBg)
											return layout.Dimensions{Size: image.Pt(gtx.Constraints.Max.X, editorHeight)}
										}),
										layout.Stacked(func(gtx layout.Context) layout.Dimensions {
											gtx.Constraints.Min.Y = editorHeight
											gtx.Constraints.Max.Y = editorHeight
											return layout.Inset{
												Top:    unit.Dp(0),
												Bottom: unit.Dp(0),
												Left:   unit.Dp(9),
												Right:  unit.Dp(6),
											}.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
												return layout.Flex{
													Axis:      layout.Horizontal,
													Alignment: layout.Middle,
												}.Layout(gtx,
													layout.Flexed(1, func(gtx layout.Context) layout.Dimensions {
														// The draft is the user's own text, so it
														// takes its direction from itself rather
														// than from the interface: an Arabic
														// message typed into an English build
														// reads right to left, and an English one
														// typed into the Arabic build does not.
														// An empty draft keeps the interface's
														// direction, which is where its caret and
														// its hint belong.
														gtx = directedByContent(gtx, w.messageEditor.Text())
														semantic.DescriptionOp(w.t("compose.body")).Add(gtx.Ops)
														return editorTouchKeyboardArea(gtx, &w.touchKbdTags[0], &w.touchKbd, func(gtx layout.Context) layout.Dimensions {
															dims := layoutComposerEditorContent(gtx, totalLines, editor.Layout)
															if w.emojiPicker.takeSoftKeyboardSuppression(gtx.Enabled()) {
																// Editor.Layout may emit Show:true for the FocusEvent
																// caused by opening the picker. Close wins once, on that
																// enabled layout; later taps in the editor can show the
																// keyboard normally while the picker remains open.
																gtx.Execute(key.SoftKeyboardCmd{Show: false})
															}
															return dims
														})
													}),
													layout.Rigid(func(gtx layout.Context) layout.Dimensions {
														if !showScrollbar {
															return layout.Dimensions{}
														}
														return w.layoutComposerScrollbar(gtx, totalLines, visibleLines, editorHeight, scrollTrack, scrollThumb)
													}),
												)
											})
										}),
									)
								}),
								layout.Rigid(layout.Spacer{Width: unit.Dp(4)}.Layout),
								layout.Rigid(func(gtx layout.Context) layout.Dimensions {
									description := w.t("emoji.open")
									background := backgroundColor
									iconColor := color.NRGBA{R: 157, G: 176, B: 201, A: 255}
									if w.emojiPicker.visible {
										description = w.t("emoji.close")
										background = color.NRGBA{R: 34, G: 83, B: 151, A: 255}
										iconColor = color.NRGBA{R: 225, G: 240, B: 255, A: 255}
									}
									btn := material.IconButton(w.theme, &w.emojiPicker.toggleButton, w.emojiIcon, description)
									btn.Background = background
									btn.Color = iconColor
									btn.Size = unit.Dp(22)
									btn.Inset = layout.UniformInset(unit.Dp(6))
									return btn.Layout(gtx)
								}),
								layout.Rigid(layout.Spacer{Width: unit.Dp(4)}.Layout),
								layout.Rigid(func(gtx layout.Context) layout.Dimensions {
									pending := !recipient.IsZero() && w.router.IsConversationDeletePending(recipient)
									hasContent := strings.TrimSpace(w.messageEditor.Text()) != "" || w.attachedFile != ""
									enabled, reasonKey := composerSendActionState(!recipient.IsZero(), pending, hasContent)
									description := w.t("compose.send")
									if reasonKey != "" {
										description = w.t(reasonKey)
									}
									return w.layoutComposerSendButton(gtx, enabled, description, reasonKey != "")
								}),
							)
						}),
						layout.Rigid(func(gtx layout.Context) layout.Dimensions {
							if !w.emojiPicker.visible || pickerHeight <= 0 {
								return layout.Dimensions{}
							}
							return layout.Inset{Top: unit.Dp(6)}.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
								height := max(0, pickerHeight-gtx.Dp(unit.Dp(6)))
								gtx.Constraints.Min.Y = height
								gtx.Constraints.Max.Y = height
								return w.layoutEmojiPicker(gtx)
							})
						}),
					)
				})
			})
		})
	})
}

func (w *Window) layoutComposerSendButton(gtx layout.Context, enabled bool, description string, showReason bool) layout.Dimensions {
	background := color.NRGBA{R: 31, G: 91, B: 176, A: 255}
	foreground := color.NRGBA{R: 245, G: 249, B: 255, A: 255}
	hover := gtx.Enabled() && w.sendButton.Hovered()
	if enabled && (hover || gtx.Focused(&w.sendButton)) {
		background = color.NRGBA{R: 46, G: 133, B: 230, A: 255}
	}
	if !enabled {
		gtx = gtx.Disabled()
		foreground = color.NRGBA{R: 190, G: 201, B: 216, A: 255}
		if hover {
			background = color.NRGBA{R: 114, G: 148, B: 189, A: 255}
			foreground = color.NRGBA{R: 233, G: 240, B: 250, A: 255}
		}
	}
	if !showReason {
		button := material.IconButton(w.theme, &w.sendButton, w.sendIcon, description)
		button.Background = background
		button.Color = foreground
		button.Size = unit.Dp(22)
		button.Inset = layout.UniformInset(unit.Dp(7))
		return button.Layout(gtx)
	}

	gtx.Constraints.Max.X = min(gtx.Constraints.Max.X, gtx.Dp(unit.Dp(200)))
	button := material.ButtonLayout(w.theme, &w.sendButton)
	button.Background = background
	return button.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
		semantic.DescriptionOp(description).Add(gtx.Ops)
		return layout.Inset{Top: unit.Dp(7), Bottom: unit.Dp(7), Left: unit.Dp(9), Right: unit.Dp(9)}.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
			return layout.Flex{Axis: layout.Horizontal, Alignment: layout.Middle}.Layout(gtx,
				layout.Rigid(func(gtx layout.Context) layout.Dimensions {
					label := material.Label(w.theme, unit.Sp(11), description)
					label.Color = foreground
					label.MaxLines = 1
					return label.Layout(gtx)
				}),
				layout.Rigid(layout.Spacer{Width: unit.Dp(6)}.Layout),
				layout.Rigid(func(gtx layout.Context) layout.Dimensions {
					return ui.Icon(gtx, w.sendIcon, unit.Dp(18), foreground)
				}),
			)
		})
	})
}

func (w *Window) layoutComposerScrollbar(gtx layout.Context, totalLines, visibleLines, editorHeight int, track, thumb color.NRGBA) layout.Dimensions {
	if totalLines <= visibleLines {
		return layout.Dimensions{}
	}

	width := gtx.Dp(unit.Dp(4))
	height := editorHeight - gtx.Dp(unit.Dp(4))
	minHeight := gtx.Dp(unit.Dp(16))
	if height < minHeight {
		height = minHeight
	}
	if height <= 0 {
		return layout.Dimensions{}
	}

	caretLine, _ := w.messageEditor.CaretPos()
	maxOffset := totalLines - visibleLines
	scrollOffset := caretLine - (visibleLines - 1)
	if scrollOffset < 0 {
		scrollOffset = 0
	}
	if scrollOffset > maxOffset {
		scrollOffset = maxOffset
	}

	thumbHeight := height * visibleLines / totalLines
	minThumb := gtx.Dp(unit.Dp(10))
	if thumbHeight < minThumb {
		thumbHeight = minThumb
	}
	if thumbHeight > height {
		thumbHeight = height
	}

	thumbOffset := 0
	if maxOffset > 0 && height > thumbHeight {
		thumbOffset = (height - thumbHeight) * scrollOffset / maxOffset
	}

	return layout.Inset{Left: unit.Dp(8), Right: unit.Dp(2)}.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
		gtx.Constraints.Min = image.Pt(width, height)
		gtx.Constraints.Max = image.Pt(width, height)

		defer clip.UniformRRect(image.Rectangle{Max: image.Pt(width, height)}, width/2).Push(gtx.Ops).Pop()
		paint.ColorOp{Color: track}.Add(gtx.Ops)
		paint.PaintOp{}.Add(gtx.Ops)

		thumbRect := image.Rect(0, thumbOffset, width, thumbOffset+thumbHeight)
		defer clip.UniformRRect(thumbRect, width/2).Push(gtx.Ops).Pop()
		paint.ColorOp{Color: thumb}.Add(gtx.Ops)
		paint.PaintOp{}.Add(gtx.Ops)
		return layout.Dimensions{Size: image.Pt(width, height)}
	})
}

// layoutAttachedFilePreview renders a self-contained chip/badge card showing
// the attached file. Visually separated from the editor, it floats above
// the text input like a removable tag (similar to Claude's file attach UI).
func (w *Window) layoutAttachedFilePreview(gtx layout.Context) layout.Dimensions {
	chipBg := color.NRGBA{R: 40, G: 48, B: 62, A: 255}
	chipBorder := color.NRGBA{R: 72, G: 85, B: 110, A: 255}
	nameFg := color.NRGBA{R: 235, G: 240, B: 248, A: 255}
	iconFg := color.NRGBA{R: 160, G: 175, B: 200, A: 255}

	fileName := filepath.Base(w.attachedFile)

	// A path, not a sentence.
	gtx = leftToRight(gtx)

	// Outer inset to separate the chip from the editor below.
	return layout.Inset{Top: unit.Dp(2), Bottom: unit.Dp(4)}.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
		// Draw chip with a 1px border and rounded corners.
		macro := op.Record(gtx.Ops)
		dims := layout.Inset{Top: unit.Dp(1), Bottom: unit.Dp(1), Left: unit.Dp(1), Right: unit.Dp(1)}.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
			innerMacro := op.Record(gtx.Ops)
			innerDims := layout.Inset{Top: unit.Dp(6), Bottom: unit.Dp(6), Left: unit.Dp(10), Right: unit.Dp(6)}.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
				return layout.Flex{
					Axis:      layout.Horizontal,
					Alignment: layout.Middle,
				}.Layout(gtx,
					// File icon.
					layout.Rigid(func(gtx layout.Context) layout.Dimensions {
						lbl := material.Caption(w.theme, w.t("file.icon"))
						lbl.Color = iconFg
						return lbl.Layout(gtx)
					}),
					layout.Rigid(layout.Spacer{Width: unit.Dp(6)}.Layout),
					// File name (truncated if needed by Gio constraints).
					layout.Rigid(func(gtx layout.Context) layout.Dimensions {
						lbl := material.Body2(w.theme, fileName)
						lbl.Color = nameFg
						lbl.MaxLines = 1
						// A path, not a sentence.
						return lbl.Layout(leftToRight(gtx))
					}),
					layout.Rigid(layout.Spacer{Width: unit.Dp(8)}.Layout),
					// Close / cancel button "×".
					layout.Rigid(func(gtx layout.Context) layout.Dimensions {
						btn := w.kit().TextButton(&w.attachCancelBtn, "\u00d7", ui.ButtonSecondary)
						btn.TextSize = unit.Sp(14)
						btn.Inset = layout.UniformInset(unit.Dp(2))
						btn.CornerRadius = unit.Dp(10)
						gtx.Constraints.Min.X = gtx.Dp(unit.Dp(24))
						gtx.Constraints.Max.X = gtx.Dp(unit.Dp(24))
						gtx.Constraints.Min.Y = gtx.Dp(unit.Dp(24))
						gtx.Constraints.Max.Y = gtx.Dp(unit.Dp(24))
						return btn.Layout(gtx)
					}),
				)
			})
			innerCall := innerMacro.Stop()

			// Fill chip background.
			r := gtx.Dp(unit.Dp(8))
			defer clip.UniformRRect(image.Rectangle{Max: innerDims.Size}, r).Push(gtx.Ops).Pop()
			paint.ColorOp{Color: chipBg}.Add(gtx.Ops)
			paint.PaintOp{}.Add(gtx.Ops)
			innerCall.Add(gtx.Ops)
			return innerDims
		})
		call := macro.Stop()

		// Border: draw a slightly larger rounded rect behind the chip.
		borderR := gtx.Dp(unit.Dp(9))
		defer clip.UniformRRect(image.Rectangle{Max: dims.Size}, borderR).Push(gtx.Ops).Pop()
		paint.ColorOp{Color: chipBorder}.Add(gtx.Ops)
		paint.PaintOp{}.Add(gtx.Ops)
		call.Add(gtx.Ops)
		return dims
	})
}

// layoutFileCard renders a file transfer card inside a chat bubble.
// Sender sees: file name, size, bytes transferred, percentage, and a progress bar.
// Receiver sees: file name, size, and a download button (non-functional for now).
// If the message body contains a user caption (not the "[file]" sentinel),
// it is displayed above the file card.
func (w *Window) layoutFileCard(gtx layout.Context, message service.DirectMessage, isMine bool) layout.Dimensions {
	var payload domain.FileAnnouncePayload
	if err := json.Unmarshal([]byte(message.CommandData), &payload); err != nil {
		label := material.Caption(w.theme, w.t("file.invalid"))
		label.Color = color.NRGBA{R: 255, G: 100, B: 100, A: 255}
		return label.Layout(gtx)
	}

	cardBg := color.NRGBA{R: 35, G: 45, B: 60, A: 255}
	nameFg := color.NRGBA{R: 255, G: 255, B: 255, A: 255}
	sizeFg := color.NRGBA{R: 160, G: 175, B: 200, A: 255}
	captionFg := color.NRGBA{R: 230, G: 235, B: 245, A: 255}
	progressBg := color.NRGBA{R: 50, G: 60, B: 80, A: 255}
	progressFg := color.NRGBA{R: 72, G: 150, B: 255, A: 255}

	// Determine if there is a user caption (body != sentinel).
	caption := ""
	if message.Body != domain.FileDMBodySentinel {
		caption = message.Body
	}

	// Query real transfer progress from FileTransferManager.
	fileID := messageRef(message)
	bytesTransferred, _, transferState, transferFound := w.router.FileBridge().ProgressRef(fileID, isMine)
	percent := 0
	if payload.FileSize > 0 && bytesTransferred > 0 {
		percent = int(bytesTransferred * 100 / payload.FileSize)
		if percent > 100 {
			percent = 100
		}
	}

	// Receiver: determine if download is actively transferring data
	// (show progress bar + cancel). Terminal states and waiting_ack
	// do NOT show progress bar.
	receiverDownloadActive := !isMine && (transferState == "downloading" || transferState == "verifying")

	// Sender/receiver terminal states — no progress bar needed.
	senderCompleted := isMine && (transferState == "completed" || transferState == "tombstone")
	receiverTerminal := !isMine && (transferState == "completed" ||
		transferState == "waiting_ack" || transferState == "waiting_route")
	receiverFailed := !isMine && transferState == "failed"

	// Schedule a delayed redraw while transfer is in progress or
	// awaiting confirmation (waiting_ack needs redraw for ack arrival).
	transferInProgress := (isMine && !senderCompleted && transferState != "") ||
		receiverDownloadActive || transferState == "waiting_ack"
	if transferInProgress {
		w.scheduleTransferInvalidate(500 * time.Millisecond)
	}

	macro := op.Record(gtx.Ops)
	dims := layout.Inset{Top: unit.Dp(6), Bottom: unit.Dp(6), Left: unit.Dp(10), Right: unit.Dp(10)}.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
		children := []layout.FlexChild{}

		// User caption above the file card (if present).
		if caption != "" {
			children = append(children,
				layout.Rigid(func(gtx layout.Context) layout.Dimensions {
					lbl := material.Body2(w.theme, caption)
					lbl.Color = captionFg
					return lbl.Layout(directedByContent(gtx, caption))
				}),
				layout.Rigid(layout.Spacer{Height: unit.Dp(6)}.Layout),
			)
		}

		// Image attachments open in the in-app viewer. What the card offers
		// as the way in depends on what it has: the preview when the
		// thumbnail is decoded, and the name row otherwise — a picture whose
		// thumbnail failed, or one still downloading, is exactly what the
		// viewer's fallback and loading states are for, and a card with no
		// click target at all is what made them unreachable.
		var nameRowButton *widget.Clickable
		if isImageContentType(payload.ContentType) {
			filePath := w.router.FileBridge().FilePathRef(fileID, isMine)
			w.rememberImagePath(messageRef(message), filePath)
			// receiverDownloadActive is the "it is on its way" half: the file
			// is not on disk yet, and the viewer says so rather than
			// pretending the attachment is not an image.
			if filePath != "" || receiverDownloadActive {
				openItem := viewerItem{
					messageID: messageRef(message),
					peer:      conversationPeer(message, w.snap.MyAddress),
					path:      filePath,
					contentID: payload.FileHash,
					name:      payload.FileName,
					size:      payload.FileSize,
					mine:      isMine,
				}

				// Ensure clickable widget exists for this message.
				if w.thumbClickBtns == nil {
					w.thumbClickBtns = make(map[domain.MessageRef]*widget.Clickable)
				}
				thumbBtn, ok := w.thumbClickBtns[messageRef(message)]
				if !ok {
					thumbBtn = new(widget.Clickable)
					w.thumbClickBtns[messageRef(message)] = thumbBtn
				}

				for thumbBtn.Clicked(gtx) {
					w.openImageViewer(openItem, gtx.Now)
				}

				// lookup() rather than get(): Entry is non-nil only when the
				// image is decoded and ready (thumbReady), and while decoding
				// is in progress the name row carries the click instead — one
				// Clickable, two possible hosts, only ever one of them in the
				// frame. Pending is the other half, and it is not about this
				// card: a bubble waiting for a picture is a bubble whose
				// height is not final, which is what a jump in flight has to
				// know before it decides it has arrived (see chat_jump.go).
				thumb := w.thumbCache.lookup(openItem.source(), w.window)
				if thumb.Pending {
					w.chatImagesArriving = true
				}
				entry := thumb.Entry
				if entry == nil {
					nameRowButton = thumbBtn
				} else {
					imgOp := entry.op
					imgBounds := entry.bounds
					renderThumb := func(gtx layout.Context) layout.Dimensions {
						dispW, dispH := thumbnailDisplaySize(
							imgBounds.X, imgBounds.Y,
							gtx.Dp(unit.Dp(thumbnailMaxWidth)),
							gtx.Dp(unit.Dp(thumbnailMaxHeight)),
						)

						// Apply rounded clip before rendering the image.
						size := image.Pt(dispW, dispH)
						defer clip.UniformRRect(image.Rectangle{Max: size}, gtx.Dp(unit.Dp(6))).Push(gtx.Ops).Pop()

						imgWidget := widget.Image{
							Src:      imgOp,
							Fit:      widget.ScaleDown,
							Position: layout.NW,
						}
						gtx.Constraints = layout.Exact(size)
						return imgWidget.Layout(gtx)
					}

					children = append(children,
						layout.Rigid(func(gtx layout.Context) layout.Dimensions {
							// Clickable on every platform now. The Android
							// exception here was openFile's: it is a stub
							// there (no FileProvider — see open_android.go),
							// so the tap target would have been dead. The
							// viewer this opens is drawn by the application
							// itself.
							return thumbBtn.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
								// Hand cursor on hover so the click
								// affordance is discoverable — same UX
								// the file-tab thumbnail and the donate
								// link already provide. CursorPointer
								// must be added INSIDE the clickable's
								// layout callback so the cursor area
								// matches the clickable's hit area.
								pointer.CursorPointer.Add(gtx.Ops)
								return renderThumb(gtx)
							})
						}),
						layout.Rigid(layout.Spacer{Height: unit.Dp(6)}.Layout),
					)
				}
			}
		}

		// File icon + name.
		children = append(children,
			layout.Rigid(func(gtx layout.Context) layout.Dimensions {
				row := func(gtx layout.Context) layout.Dimensions {
					return layout.Flex{Axis: layout.Horizontal, Alignment: layout.Middle}.Layout(gtx,
						layout.Rigid(func(gtx layout.Context) layout.Dimensions {
							lbl := material.Body2(w.theme, w.t("file.icon"))
							lbl.Color = color.NRGBA{R: 100, G: 180, B: 255, A: 255}
							return lbl.Layout(gtx)
						}),
						layout.Rigid(layout.Spacer{Width: unit.Dp(6)}.Layout),
						layout.Rigid(func(gtx layout.Context) layout.Dimensions {
							lbl := material.Body2(w.theme, payload.FileName)
							lbl.Font.Weight = font.Bold
							lbl.Color = nameFg
							// A file name, not a sentence.
							return lbl.Layout(leftToRight(gtx))
						}),
					)
				}
				if nameRowButton == nil {
					return row(gtx)
				}
				return nameRowButton.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
					pointer.CursorPointer.Add(gtx.Ops)
					return row(gtx)
				})
			}),
			layout.Rigid(layout.Spacer{Height: unit.Dp(2)}.Layout),
		)

		// File size display: full size for terminal states, progress for active.
		children = append(children,
			layout.Rigid(func(gtx layout.Context) layout.Dimensions {
				var sizeText string
				if senderCompleted || receiverTerminal || receiverFailed {
					sizeText = formatFileSize(payload.FileSize)
				} else {
					sizeText = formatFileSize(bytesTransferred) + " / " + formatFileSize(payload.FileSize) +
						"  (" + strconv.Itoa(percent) + "%)"
				}
				lbl := material.Caption(w.theme, sizeText)
				lbl.Color = sizeFg
				// Byte counts and a percentage: no language in it.
				return lbl.Layout(leftToRight(gtx))
			}),
			layout.Rigid(layout.Spacer{Height: unit.Dp(6)}.Layout),
		)

		// Sender: show progress bar only while serving, hide when completed.
		// Receiver: show download button in "available" state, progress bar + cancel
		// during active download, restart button for failed, nothing for terminal states.
		children = append(children,
			layout.Rigid(func(gtx layout.Context) layout.Dimensions {
				if isMine && !senderCompleted {
					return w.layoutFileProgressBar(gtx, progressBg, progressFg, percent)
				}
				if receiverDownloadActive {
					return w.layoutReceiverProgress(gtx, progressBg, progressFg, percent, messageRef(message))
				}
				if receiverFailed {
					return w.layoutFileRestartButton(gtx, messageRef(message))
				}
				if !isMine && !receiverTerminal && transferFound {
					return w.layoutFileDownloadButton(gtx, messageRef(message))
				}
				return layout.Dimensions{}
			}),
		)

		// Show status label for terminal/informational states.
		var stateLabel string
		var stateLabelColor color.NRGBA
		showLabel := false

		switch {
		// Sender: "downloaded" when receiver confirmed.
		case isMine && transferState == "completed":
			stateLabel = "downloaded"
			stateLabelColor = color.NRGBA{R: 100, G: 220, B: 130, A: 255}
			showLabel = true

		// Receiver: "completed" only after file_downloaded_ack.
		case !isMine && transferState == "completed":
			stateLabel = "completed"
			stateLabelColor = color.NRGBA{R: 100, G: 220, B: 130, A: 255}
			showLabel = true

		// Receiver: waiting for sender ack — show "confirming...".
		case !isMine && transferState == "waiting_ack":
			stateLabel = "confirming..."
			stateLabelColor = color.NRGBA{R: 180, G: 180, B: 180, A: 255}
			showLabel = true

		case !isMine && transferState == "failed":
			stateLabel = "failed"
			stateLabelColor = color.NRGBA{R: 255, G: 100, B: 100, A: 255}
			showLabel = true

		case !isMine && transferState == "waiting_route":
			stateLabel = "sender offline"
			stateLabelColor = color.NRGBA{R: 255, G: 200, B: 80, A: 255}
			showLabel = true

		// Receiver: no mapping exists — registration was rejected
		// (quota, invalid metadata, etc.). Show "unavailable" instead
		// of a misleading Download button.
		case !isMine && !transferFound:
			stateLabel = "unavailable"
			stateLabelColor = color.NRGBA{R: 180, G: 180, B: 180, A: 255}
			showLabel = true
		}

		if showLabel {
			labelText := stateLabel
			labelColor := stateLabelColor
			children = append(children,
				layout.Rigid(layout.Spacer{Height: unit.Dp(2)}.Layout),
				layout.Rigid(func(gtx layout.Context) layout.Dimensions {
					lbl := material.Caption(w.theme, labelText)
					lbl.Color = labelColor
					return lbl.Layout(gtx)
				}),
			)
		}

		// "Show in Folder" + "Open" + "Delete" action buttons for
		// completed transfers where the file is available on disk.
		fileOnDisk := w.router.FileBridge().FilePathRef(fileID, isMine)
		if fileOnDisk != "" {
			revealPath := fileOnDisk
			msgCopy := message
			children = append(children,
				layout.Rigid(layout.Spacer{Height: unit.Dp(4)}.Layout),
				layout.Rigid(func(gtx layout.Context) layout.Dimensions {
					return w.layoutFileActionButtons(gtx, msgCopy, isMine, revealPath, payload.FileName)
				}),
			)
		}

		return layout.Flex{Axis: layout.Vertical}.Layout(gtx, children...)
	})
	call := macro.Stop()

	defer clip.UniformRRect(image.Rectangle{Max: dims.Size}, gtx.Dp(unit.Dp(8))).Push(gtx.Ops).Pop()
	paint.ColorOp{Color: cardBg}.Add(gtx.Ops)
	paint.PaintOp{}.Add(gtx.Ops)
	call.Add(gtx.Ops)
	return dims
}

// scheduleTransferInvalidate coalesces redraw requests for in-progress file
// transfers. layoutFileCard runs every frame; spawning a new timer on each
// frame leads to an unbounded timer/goroutine backlog under active transfers,
// which can starve the Gio event loop and present as a frozen window.
func (w *Window) scheduleTransferInvalidate(delay time.Duration) {
	w.transferInvalidateMu.Lock()
	if w.transferInvalidatePending {
		w.transferInvalidateMu.Unlock()
		return
	}
	w.transferInvalidatePending = true
	w.transferInvalidateMu.Unlock()

	time.AfterFunc(delay, func() {
		w.transferInvalidateMu.Lock()
		w.transferInvalidatePending = false
		window := w.window
		w.transferInvalidateMu.Unlock()

		if window != nil {
			window.Invalidate()
		}
	})
}

// layoutFileProgressBar renders a progress bar for the sender side.
// percent is the current transfer progress (0–100). When percent is 0
// a minimal sliver is shown to indicate the transfer has been initiated.
func (w *Window) layoutFileProgressBar(gtx layout.Context, bg, fg color.NRGBA, percent int) layout.Dimensions {
	barHeight := gtx.Dp(unit.Dp(6))
	barWidth := gtx.Constraints.Max.X
	if barWidth > gtx.Dp(unit.Dp(260)) {
		barWidth = gtx.Dp(unit.Dp(260))
	}

	// Background track.
	stack := clip.UniformRRect(image.Rectangle{Max: image.Pt(barWidth, barHeight)}, gtx.Dp(unit.Dp(3))).Push(gtx.Ops)
	paint.ColorOp{Color: bg}.Add(gtx.Ops)
	paint.PaintOp{}.Add(gtx.Ops)
	stack.Pop()

	// Progress fill based on actual percentage.
	fillPercent := percent
	if fillPercent <= 0 {
		fillPercent = 0
	}
	if fillPercent > 100 {
		fillPercent = 100
	}
	fillWidth := barWidth * fillPercent / 100
	if fillWidth < 2 && fillPercent > 0 {
		fillWidth = 2
	}
	if fillWidth > 0 {
		fillStack := clip.UniformRRect(image.Rectangle{Max: image.Pt(fillWidth, barHeight)}, gtx.Dp(unit.Dp(3))).Push(gtx.Ops)
		paint.ColorOp{Color: fg}.Add(gtx.Ops)
		paint.PaintOp{}.Add(gtx.Ops)
		fillStack.Pop()
	}

	return layout.Dimensions{Size: image.Pt(barWidth, barHeight)}
}

// layoutReceiverProgress renders the progress bar with a cancel button (✕)
// for receiver-side active downloads. The cancel button resets the transfer
// to available state and deletes the partial file.
func (w *Window) layoutReceiverProgress(gtx layout.Context, bg, fg color.NRGBA, percent int, messageID domain.MessageRef) layout.Dimensions {
	if w.fileCancelDownloadBtns == nil {
		w.fileCancelDownloadBtns = make(map[domain.MessageRef]*widget.Clickable)
	}
	cancelBtn, ok := w.fileCancelDownloadBtns[messageID]
	if !ok {
		cancelBtn = new(widget.Clickable)
		w.fileCancelDownloadBtns[messageID] = cancelBtn
	}

	for cancelBtn.Clicked(gtx) {
		fileID := messageID
		if !w.beginUIOp() {
			continue
		}
		go func() {
			defer w.endUIOp()
			if err := w.router.FileBridge().CancelDownloadRef(fileID); err != nil {
				log.Error().Err(err).Str("file_id", messageID.ID).
					Msg("file_download: CancelFileDownload failed")
			}
		}()
	}

	return layout.Flex{Axis: layout.Horizontal, Alignment: layout.Middle, Spacing: layout.SpaceBetween}.Layout(gtx,
		layout.Flexed(1, func(gtx layout.Context) layout.Dimensions {
			return w.layoutFileProgressBar(gtx, bg, fg, percent)
		}),
		layout.Rigid(layout.Spacer{Width: unit.Dp(8)}.Layout),
		layout.Rigid(func(gtx layout.Context) layout.Dimensions {
			matBtn := w.kit().TextButton(cancelBtn, "✕", ui.ButtonSecondary)
			matBtn.Inset = layout.UniformInset(unit.Dp(2))
			matBtn.CornerRadius = unit.Dp(10)
			matBtn.TextSize = unit.Sp(12)
			gtx.Constraints.Min = image.Pt(gtx.Dp(unit.Dp(24)), gtx.Dp(unit.Dp(24)))
			gtx.Constraints.Max = gtx.Constraints.Min
			return matBtn.Layout(gtx)
		}),
	)
}

// layoutFileDownloadButton renders a download button for the receiver side.
// When clicked, triggers FileTransferManager.StartDownload which sends the
// first chunk_request and transitions the receiver state to downloading.
func (w *Window) layoutFileDownloadButton(gtx layout.Context, messageID domain.MessageRef) layout.Dimensions {
	if w.fileDownloadBtns == nil {
		w.fileDownloadBtns = make(map[domain.MessageRef]*widget.Clickable)
	}
	btn, ok := w.fileDownloadBtns[messageID]
	if !ok {
		btn = new(widget.Clickable)
		w.fileDownloadBtns[messageID] = btn
	}

	for btn.Clicked(gtx) {
		fileID := messageID
		if !w.beginUIOp() {
			continue
		}
		go func() {
			defer w.endUIOp()
			if err := w.router.FileBridge().StartDownloadRef(fileID); err != nil {
				log.Error().Err(err).Str("file_id", messageID.ID).
					Msg("file_download: StartFileDownload failed")
			}
		}()
	}

	matBtn := w.kit().TextButton(btn, w.t("file.download"), ui.ButtonPrimary)
	matBtn.Inset = layout.Inset{
		Top: unit.Dp(4), Bottom: unit.Dp(4),
		Left: unit.Dp(12), Right: unit.Dp(12),
	}
	matBtn.CornerRadius = unit.Dp(6)
	matBtn.TextSize = unit.Sp(13)
	return layout.Flex{}.Layout(gtx,
		layout.Rigid(func(gtx layout.Context) layout.Dimensions {
			gtx.Constraints.Min.X = gtx.Dp(unit.Dp(100))
			return matBtn.Layout(gtx)
		}),
	)
}

// layoutFileRestartButton renders a restart button for failed receiver-side
// downloads. When clicked, resets the receiver mapping to available state
// (RestartDownload) and immediately initiates a new download (StartDownload).
func (w *Window) layoutFileRestartButton(gtx layout.Context, messageID domain.MessageRef) layout.Dimensions {
	if w.fileRestartBtns == nil {
		w.fileRestartBtns = make(map[domain.MessageRef]*widget.Clickable)
	}
	btn, ok := w.fileRestartBtns[messageID]
	if !ok {
		btn = new(widget.Clickable)
		w.fileRestartBtns[messageID] = btn
	}

	for btn.Clicked(gtx) {
		fileID := messageID
		if !w.beginUIOp() {
			continue
		}
		go func() {
			defer w.endUIOp()
			if err := w.router.FileBridge().RestartDownloadRef(fileID); err != nil {
				log.Error().Err(err).Str("file_id", messageID.ID).
					Msg("file_download: RestartFileDownload failed")
				return
			}
			if err := w.router.FileBridge().StartDownloadRef(fileID); err != nil {
				log.Error().Err(err).Str("file_id", messageID.ID).
					Msg("file_download: StartFileDownload after restart failed")
			}
		}()
	}

	matBtn := w.kit().TextButton(btn, w.t("file.restart"), ui.ButtonPrimary)
	matBtn.Inset = layout.Inset{
		Top: unit.Dp(4), Bottom: unit.Dp(4),
		Left: unit.Dp(12), Right: unit.Dp(12),
	}
	matBtn.CornerRadius = unit.Dp(6)
	matBtn.TextSize = unit.Sp(13)
	return layout.Flex{}.Layout(gtx,
		layout.Rigid(func(gtx layout.Context) layout.Dimensions {
			gtx.Constraints.Min.X = gtx.Dp(unit.Dp(100))
			return matBtn.Layout(gtx)
		}),
	)
}

// layoutFileActionButtons renders "Show in Folder" and "Open" for
// every completed transfer that has a file on disk, plus a
// "Delete message" button that appears ONLY on outgoing rows
// ("кнопка delete должна быть только на моем файле, который я
// отправляю" — the user wants the inline Delete only on the file
// they own as the sender).
//
// Why outgoing-only: the destructive action propagates over the
// wire (message_delete) and asks the recipient to mirror the
// deletion. The user only wants that round-trip-bearing button
// surfaced on files they originated. Incoming rows keep the row
// clean; users who want to remove an inbound file row still have
// the right-click context-menu Delete, which dispatches the
// local-only path inside DMRouter.SendMessageDelete.
//
// Delete follows messageDeleteRoute: only a card the peer has
// confirmed while the peer is unreachable has nothing left to do,
// and it renders as a static neutral-gray "disabled" pill (no
// Clickable, no hover ripple) — see layoutFileCardDeleteButton +
// layoutFileCardDeleteDisabled.
func (w *Window) layoutFileActionButtons(gtx layout.Context, msg service.DirectMessage, isMine bool, filePath, exportName string) layout.Dimensions {
	// Ensure button maps are initialised.
	if w.fileRevealBtns == nil {
		w.fileRevealBtns = make(map[domain.MessageRef]*widget.Clickable)
	}
	if w.fileOpenBtns == nil {
		w.fileOpenBtns = make(map[domain.MessageRef]*widget.Clickable)
	}
	if w.fileRowDeleteBtns == nil {
		w.fileRowDeleteBtns = make(map[domain.MessageRef]*widget.Clickable)
	}

	revealBtn, ok := w.fileRevealBtns[messageRef(msg)]
	if !ok {
		revealBtn = new(widget.Clickable)
		w.fileRevealBtns[messageRef(msg)] = revealBtn
	}
	openBtn, ok := w.fileOpenBtns[messageRef(msg)]
	if !ok {
		openBtn = new(widget.Clickable)
		w.fileOpenBtns[messageRef(msg)] = openBtn
	}

	revealPath := filePath
	for revealBtn.Clicked(gtx) {
		if isMobile {
			// The reveal slot doubles as the SAF export button on
			// Android — see the layout branch below.
			w.exportReceivedFile(revealPath, exportName)
		} else {
			go revealFileInDir(revealPath)
		}
	}
	for openBtn.Clicked(gtx) {
		go openFile(revealPath)
	}

	// Android exports through SAF. Desktop exposes reveal and open.
	// Keep the full set of actions even when the file bubble is narrow.
	action := func(button *widget.Clickable, key string) layout.Widget {
		style := w.kit().TextButton(button, w.t(key), ui.ButtonSecondary)
		style.Inset = layout.Inset{Top: 3, Bottom: 3, Left: 8, Right: 8}
		style.CornerRadius = 5
		style.TextSize = 11
		return style.Layout
	}
	var actions []layout.Widget
	if isMobile {
		actions = []layout.Widget{action(revealBtn, "file.export")}
	} else {
		actions = []layout.Widget{action(revealBtn, "file.show_in_folder"), action(openBtn, "file.open_file")}
	}
	if isMine {
		actions = append(actions, func(gtx layout.Context) layout.Dimensions { return w.layoutFileCardDeleteButton(gtx, msg) })
	}
	return ui.WrapActions(gtx, 6, actions...)
}

// layoutFileCardDeleteButton renders the per-row Delete button for
// a chat-thread file card. Enablement follows messageDeleteRoute,
// the same classification the context-menu item and the router
// use: an unavailable route renders as a static gray box without
// a Clickable, so there is no hover ripple, no hit area and no
// click ripple — visually unmistakably inert.
//
// Direction comes from the row itself, so a future caller that
// renders the button on inbound cards too (layoutFileActionButtons
// only draws it for outgoing rows today) gets the right rule for
// free.
func (w *Window) layoutFileCardDeleteButton(gtx layout.Context, msg service.DirectMessage) layout.Dimensions {
	peer := conversationPeer(msg, w.router.MyAddress())

	btn, ok := w.fileRowDeleteBtns[messageRef(msg)]
	if !ok {
		btn = new(widget.Clickable)
		w.fileRowDeleteBtns[messageRef(msg)] = btn
	}

	target := messageRef(msg)
	for btn.Clicked(gtx) {
		w.dispatchMessageDeleteAsync(peer, target)
	}

	matBtn := w.kit().TextButton(btn, w.t("context.delete_message"), ui.ButtonDanger)
	matBtn.Inset = layout.Inset{
		Top: unit.Dp(3), Bottom: unit.Dp(3),
		Left: unit.Dp(8), Right: unit.Dp(8),
	}
	matBtn.CornerRadius = unit.Dp(5)
	matBtn.TextSize = unit.Sp(11)
	return matBtn.Layout(gtx)
}

// conversationPeer is the OTHER party of a message, relative to this node:
// the recipient of one we sent, the sender of one we received.
//
// Every action that reaches across a message — deleting it, deleting the
// image it carries — is addressed to that peer, and each of the three places
// that needed it had worked it out again from the same two fields.
func conversationPeer(message service.DirectMessage, me domain.PeerIdentity) domain.PeerIdentity {
	if message.Sender != me {
		return message.Sender
	}
	return message.Recipient
}

// dispatchMessageDeleteAsync runs SendMessageDelete on a background
// goroutine with the standard 10s timeout and surfaces success /
// failure on the router status line. Shared between the chat
// context-menu Delete handler and the per-row Delete button on a
// file card.
//
// The local copy is gone by the time SendMessageDelete returns, so the
// caption only ever describes what is still owed to the peer: a route
// that owes nothing has already published its terminal outcome and must
// not be overwritten, a reachable peer is being asked right now, and an
// unreachable one will be asked when they come back. The route comes
// from the router rather than being guessed here a second time.
func (w *Window) dispatchMessageDeleteAsync(peer domain.PeerIdentity, target domain.MessageRef) {
	w.router.SetSendStatus(w.t("status.message_deleting"))
	if !w.beginUIOp() {
		return
	}
	go func() {
		defer w.endUIOp()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		route, err := w.router.SendMessageDeleteRef(ctx, target)
		if err != nil {
			w.router.SetSendStatus(w.t("status.message_delete_failed", err.Error()))
			return
		}
		caption := w.messageDeleteStatusFor(route, w.peerOnline(peer))
		if caption == "" {
			return
		}
		// Only replace our own "Deleting…" caption: a fast peer ack can
		// publish the terminal outcome before this goroutine resumes,
		// and overwriting that with a progress line would walk the
		// status backwards.
		w.router.SetSendStatusIfCurrent(w.t("status.message_deleting"), caption)
	}()
}

// messageDeleteStatusFor picks the caption for a delete that just
// returned. An empty string means "leave the status line alone": the
// route owes the peer nothing and handleMessageDeleteOutcome has
// already written the terminal status.
func (w *Window) messageDeleteStatusFor(route domain.MessageDeleteRoute, peerReachable bool) string {
	switch {
	case !route.SchedulesPeerDeletion():
		return ""
	case peerReachable:
		return w.t("status.message_delete_dispatched")
	default:
		return w.t("status.message_delete_scheduled")
	}
}

func (w *Window) localNodeErrorRow() string {
	if err := w.runtime.Error(); err != "" {
		return w.t("node.error", err)
	}
	return w.t("node.error", w.t("node.error.none"))
}

func (w *Window) snapPreview(recipient domain.PeerIdentity) string {
	me := w.snap.MyAddress
	ps, ok := w.snap.Peers[recipient]
	if ok && ps.Preview.Body != "" {
		if ps.Preview.Sender == me {
			return w.t("chat.you_label") + " · " + ps.Preview.Body
		}
		return ps.Preview.Body
	}
	return ""
}

// snapRecipients builds the sidebar list from conversations and identities
// the user has named. Saved names keep contacts visible even without chat
// history, including on the first frame after a restart.
func (w *Window) snapRecipients() []domain.PeerIdentity {
	recipients := make([]domain.PeerIdentity, 0, len(w.snap.Peers))
	me := w.snap.MyAddress
	for id := range w.snap.Peers {
		if id != me && !id.IsZero() {
			recipients = append(recipients, id)
		}
	}
	if w.prefs != nil {
		for address, alias := range w.prefs.Aliases {
			if strings.TrimSpace(alias) == "" {
				continue
			}
			id, err := domain.ParsePeerIdentity(address)
			if err == nil && id != me && !id.IsZero() {
				recipients = append(recipients, id)
			}
		}
	}
	sort.Slice(recipients, func(i, j int) bool { return recipients[i].Compare(recipients[j]) < 0 })
	merged := mergeRecipientOrder(recipients, w.snap.PeerOrder)
	sortSidebarPeers(merged, w.snap)
	return merged
}

func (w *Window) recipientButton(id domain.PeerIdentity) *widget.Clickable {
	if btn, ok := w.recipientButtons[id]; ok {
		return btn
	}

	btn := new(widget.Clickable)
	w.recipientButtons[id] = btn
	return btn
}

// rightClickState is a tag for receiving secondary-button pointer events
// on a recipient card. Each recipient gets its own tag so Gio routes
// events correctly. It also tracks touch long-press state, which opens
// the same context menu on touch screens (see touch_input.go).
type rightClickState struct {
	pressed bool

	touchDown      bool
	longPressFired bool
	matured        bool       // hold reached longPressDuration by EVENT time on Release (frame may be delayed)
	pressID        pointer.ID // pointer that armed the secondary-button press
	touchID        pointer.ID
	touchStart     time.Time     // frame time at press (ongoing frame-time maturation)
	pressTime      time.Duration // EVENT time at press (release-time maturation, robust to a delayed frame)
	touchPos       f32.Point
	pressCursor    image.Point // window-level cursor at press time (menu anchor)
}

// cachedMsg holds pre-indexed message metadata for O(1) reply quote rendering.
type cachedMsg struct {
	Ref       domain.MessageRef
	Body      string
	Sender    domain.PeerIdentity
	Timestamp time.Time
	Index     int // position in ActiveMessages slice for scroll-to
	// IsImageFile marks a file_announce DM with an image content type.
	// Precomputed here so reply quotes never parse the announce JSON on
	// the frame path — the payload is immutable for a given message ID,
	// which is exactly the granularity of this cache.
	IsImageFile bool
	// FileHash is the announced content hash of that image, read from the
	// SAME parse as IsImageFile. It is meaningless unless IsImageFile is
	// set. Reply quotes hand it to the thumbnail cache so the preview is
	// the picture this message brought rather than the one that later took
	// its file name — see imageSource.
	FileHash string
}

// menuAnchorForClick returns the screen anchor for a menu opened by a ⋯
// button. widget.Clickable fires for a POINTER click (which records a press in
// History, ended this frame) and for a KEYBOARD/accessibility activation
// (which records none). For a pointer click the window-level cursor is correct;
// for a non-pointer one it is stale, so the button's own window rectangle —
// captured opportunistically during layout (recordMenuButtonRect) — is the
// anchor, falling back to a fixed visible spot only for a button that has
// never been pointer-touched.
// menuRectSig captures the layout state that governs where the "⋯" buttons
// sit. When any of it changes the buttons have moved, so cached menuBtnRects
// are stale.
//
// Scroll offset and window size are NOT enough, which is the trap this struct
// used to fall into. A message arriving, a message being deleted, or a card
// above growing (a quote resolving, a longer body replacing a shorter one)
// moves every button below it while First, Offset and the window size all stay
// exactly as they were — and the next keyboard/Narrator activation would then
// open the menu at coordinates the frame no longer has. So the signature also
// carries, per list, the WHOLE layout.Position and the item count it was laid
// out with:
//
//   - Position.Length is Gio's total content size (laidOutTotalLength*len/
//     numLaidOut + gaps), so it moves when a visible card's height moves.
//   - Position.Count / OffsetLast move when the viewport itself shrinks — a
//     growing multi-line composer pushes the chat list up without touching
//     rootSize or the scroll offset.
//   - the item count is the exact answer for add/remove, which Length only
//     answers by estimate; an estimate that can in principle round back onto
//     its old value is not something a cache invariant should rest on.
//
// Geometry plus counts still miss REORDERING. sortSidebarPeers re-ranks the
// contacts list whenever a peer goes online or offline, gains or loses unread,
// or its preview timestamp moves; with rows of equal height that permutation
// leaves Position, the count and rootSize all byte-identical while every "⋯"
// button changes row. menuBtnRects is keyed by button IDENTITY, so the same
// widget.Clickable now sits somewhere else and its cached rectangle points at
// whatever moved into the old spot — a mis-placed menu, not a missing one.
// Chat has its own version: an optimistic local message replaced by the
// confirmed one carries a new ID and a corrected timestamp, so the count can
// stay put while the order does not.
//
// Hence the two order digests, FNV-1a over the row identities IN ORDER — peer
// identities for contacts, message IDs for chat. A permutation changes them; so
// does a swap that leaves the count alone. They are not a substitute for the
// counts, which stay: the count is an exact, collision-free answer for the
// add/remove case, and a 64-bit digest is only overwhelmingly likely to be.
//
// The identity-search hits get the same pair, and they need it more than either
// list does, because NOTHING else here can see them move. They are not a list —
// up to identitySearchMaxRows Rigid rows between the search box and the
// contacts list — so no layout.Position describes them, the contacts count and
// digest below them do not change when they do, and the query that selects them
// appears nowhere in this struct. Editing it re-runs searchKnownIdentities,
// whose output is sorted by identity: a hit changes row, or the whole set turns
// over, while the contacts underneath are untouched and the card can come out
// exactly as tall. And these rows are contacts rows — layoutRecipientButton —
// so their ⋯ IS the widget.Clickable that peer would use anywhere else, cached
// under that same key. A rectangle left over from the previous query therefore
// does not merely go unused: it opens a real menu beside the row that has since
// moved into the old place.
//
// Everything named so far describes CONTENT and VIEWPORT, and both are blind
// to a pure translation: a card that slides bodily up or down while holding
// the same rows in the same order changes not one of them. Two things do that
// on a tablet. The touch keyboard makes keyboardYieldingChrome drop the window
// header, and everything under it rises by the header's height. A language
// change re-wraps the labels the contacts card carries above its search box —
// its title, "you", "known: N", the copy-identity button — and the rows below
// them move by the difference.
//
// Where a list is actually laid out this is caught anyway, though by accident
// rather than by design: the Flexed list under those rows absorbs the slack,
// so a translation of the card is also a change of the list's viewport, and
// layout.Position carries OffsetLast (= viewport - laid-out size) and Count.
// The accident runs out exactly where it matters. With no contacts the card
// takes its empty-state early return and lays out no list at all, so
// contactsList.Position is frozen at whatever the last frame that DID lay it
// out left — and that is precisely the state in which the identity-search hits
// are the only rows on screen carrying a ⋯ button. The two lists have no such
// hole, because for them "not laid out" implies a recorded count of zero,
// which has already dropped their rectangles.
//
// Hence searchAvail, the one positional term: gtx.Constraints.Max.Y as handed
// to the Rigid child that lays the hits out, which Gio defines as the space
// remaining beneath that child's top edge. Measured, not enumerated — it
// answers "did anything above these rows change height", whatever that
// something was, rather than listing the causes known today. The floor it is
// measured from is the bottom of the contacts card, which moves only with the
// window size (already here) and with the keyboard inset; the latter changes
// only on the same transitions that move the rows anyway, and a clear too many
// is the safe direction. It also pins the contacts list below: that list's top
// is this edge plus a block whose height is a function of searchItems.
//
// Deliberately NOT snapshot generation, which would be a single compare and
// exact. RouterSnapshot.Generation bumps on every published snapshot including
// the 1s resource sample and the 500ms peer-health delta, so the cache would be
// cleared two or three times a second while nothing moved — and unlike a scroll
// or a resize, a spurious clear here is NOT free. recordMenuButtonRect captures
// only on the frame a press BEGINS on that button (that is the one frame where
// the origin is derivable); nothing re-measures a button that is merely on
// screen. Clearing on a timer would therefore leave almost every
// keyboard/Narrator activation falling back to the fixed anchor, which is
// deleting the feature rather than correcting it. RouterSnapshot.DMGeneration
// (the message cache's gate) is rejected for the same reason and not merely
// the same argument: it still advances on every message sent or received and
// every sidebar refresh, none of which has to move a single ⋯ button, and one
// spurious clear costs a whole activation. The digests change when the
// rows change and at no other time.
//
// The residual is a sub-pixel-scale height change that survives Length's
// integer division. It is left uncovered on purpose: it can move a button by
// about a pixel, which is not a mis-placed menu, and the only exact alternative
// is re-measuring every button every frame.
type menuRectSig struct {
	chat, contacts           layout.Position
	chatItems, contactsItems int
	chatOrder, contactsOrder uint64
	rootW, rootH             int

	// The identity-search hits, which have no list and therefore no Position:
	// which rows, and where they sit.
	searchItems int
	searchOrder uint64
	searchAvail int
}

func (w *Window) currentMenuRectSig() menuRectSig {
	return menuRectSig{
		chat:          w.chatList.Position,
		contacts:      w.contactsList.Position,
		chatItems:     w.chatItems,
		contactsItems: w.contactsItems,
		chatOrder:     w.chatOrder,
		contactsOrder: w.contactsOrder,
		rootW:         w.rootSize.X,
		rootH:         w.rootSize.Y,
		searchItems:   w.searchItems,
		searchOrder:   w.searchOrder,
		searchAvail:   w.searchAvail,
	}
}

// FNV-1a 64-bit parameters. Chosen over maphash/crc for having no state, no
// allocation and no import: these run inside layout.
const (
	menuDigestOffset uint64 = 14695981039346656037
	menuDigestPrime  uint64 = 1099511628211
)

// peerOrderDigest fingerprints the sidebar rows in the order they will be laid
// out. PeerIdentity is a fixed 20 bytes, so concatenation is unambiguous and no
// separator is needed. Recomputed every frame rather than cached against a
// snapshot generation: the sidebar is bounded by the contact count, and the
// caller already merges and SORTS this very slice on every frame
// (snapRecipients), so a linear pass over it adds no term the frame did not
// already pay — and hashing the slice HANDED TO THE CARD, instead of
// re-deriving it from the snapshot, is what guarantees the digest describes the
// order actually laid out. A conversation has no such bound, which is why the
// chat digest rides rebuildMsgCache instead.
// peerSetDigest fingerprints peers as a SET: the same identities in a
// different order give the same answer. That is what the identity search
// needs from it — the node excludes the contacts by membership, so an
// answer stops being true when one is added or removed, and not when an
// arriving message reorders the sidebar. peerOrderDigest below answers the
// other question, and the two are deliberately separate.
func peerSetDigest(peers []domain.PeerIdentity) uint64 {
	var digest uint64
	for i := range peers {
		h := menuDigestOffset
		for _, b := range peers[i] {
			h ^= uint64(b)
			h *= menuDigestPrime
		}
		digest ^= h
	}
	return digest
}

func peerOrderDigest(peers []domain.PeerIdentity) uint64 {
	h := menuDigestOffset
	for i := range peers {
		for _, b := range peers[i] {
			h ^= uint64(b)
			h *= menuDigestPrime
		}
	}
	return h
}

// setMenuListItems records the row count a list is about to be laid out with
// and re-checks the rect cache immediately. Called from the top of the owning
// card, not from the List call site.
//
// The timing is the whole point, and getting it wrong was a real defect. For the
// GEOMETRY half of the signature the call in layout() can only ever compare the
// previous frame against the one before it, because a list's layout.Position
// does not exist until the list has laid out; for scroll and resize that
// one-frame lag is unavoidable. For CONTENT it is not: the row count is an
// INPUT, known before a single row lays out — and a keyboard/Narrator activation
// is resolved through menuAnchorForClick while those rows lay out, so recording
// the count ahead of them closes the window entirely instead of leaving the
// first frame after an insert or delete reading coordinates the new content has
// already moved. The two order digests are inputs on the same terms: the
// contacts one is written here, beside the count, from the very slice the card
// is about to lay out, and the chat one is already current by the time layout()
// takes the signature, since rebuildMsgCache recomputes it immediately after the
// snapshot is adopted.
//
// Hence the card and not the List: a card can return early on paths that lay
// out no list at all, and those returns are never far enough down to reach the
// List. Call it on them too, with zero. "The list is not there this frame"
// moves the buttons exactly as surely as reordering it, and an early return
// that simply skips the assignment leaves the stale count in place — which is
// how a rect could survive the last contact being deleted and still be handed
// out after one was added back.
//
// The identity-search hits go through here too (resolveIdentitySearchRows)
// although they are not a list. What the name is about is the discipline, not
// the widget: a set of rows that carries ⋯ buttons, counted and fingerprinted
// before the first of them lays out.
//
// One accepted cost: the signature is global, so the contacts card changing
// count also clears any chat rect, and the chat card (laid out second) can
// clear contacts rects captured earlier in the SAME frame. Both directions only
// ever discard, never fabricate, and a missing rect falls back to the anchor —
// so the loss is conservatism, not correctness, and it is not worth a per-list
// cache to recover.
func (w *Window) setMenuListItems(dst *int, n int) {
	*dst = n
	w.invalidateStaleMenuRects()
}

// invalidateStaleMenuRects drops all cached button rectangles when the layout
// state that positioned them has changed since capture — a list scrolled, its
// CONTENT changed or was REORDERED, or the window resized. Idempotent (it
// compares before it clears), so it is safe to call several times per frame, and
// it is: once in layout() just after the new snapshot lands, again from
// setMenuListItems at the head of each card that owns a list, and once from
// recordSearchRowAnchor as the identity-search hits are about to lay out.
//
// The call sites cover different things. Content — the per-list counts and
// the two order digests — is caught within the frame that changes it: the
// layout() call takes the chat digest the moment rebuildMsgCache derives it from
// the new snapshot, and setMenuListItems adds the counts and the contacts digest
// before the first row of either list lays out, which is before any
// keyboard/Narrator activation can be resolved through menuAnchorForClick. So is
// searchAvail, and for a reason worth naming: it is a constraint handed DOWN to
// the rows, an input known before they lay out, not a measurement read back
// after — which is why the one positional term in the signature is the one term
// that does not lag. Scroll offset and viewport can only be caught on the NEXT
// frame, since they are outputs of the layout being checked; the exposure is
// therefore the remainder of the frame in which the list actually moved, and
// only for a non-pointer activation dispatched during it. Closing that too would
// mean re-measuring every button every frame.
//
// The lag also errs the other way — a rect captured on a frame that itself
// moved the list is dropped on the next one even though it was correct at
// capture. That direction is harmless: the cache is a convenience for
// non-pointer activations and its absence falls back to a deterministic
// on-screen anchor, whereas a surviving stale rect silently mis-places every
// later keyboard/Narrator menu.
func (w *Window) invalidateStaleMenuRects() {
	sig := w.currentMenuRectSig()
	if !w.menuRectSigSet || sig != w.menuLayoutSig {
		if len(w.menuBtnRects) > 0 {
			clear(w.menuBtnRects)
		}
		w.menuLayoutSig = sig
		w.menuRectSigSet = true
	}
}

// pointerClickedThisFrame reports whether btn was activated by a POINTER
// release this frame. widget.Clickable.Clicked also fires for a Return/Space
// or accessibility (Narrator) activation, which records NO press in History —
// so a caller that raises the touch keyboard on a click must gate on this,
// otherwise a hardware Return within touchInputRecency of an unrelated touch
// (lastInputTouch is not cleared by key events) would wrongly pop the keyboard
// while the user types on real keys. Same package, so consoleModal uses it too.
func pointerClickedThisFrame(btn *widget.Clickable, gtx layout.Context) bool {
	h := btn.History()
	return len(h) > 0 && h[len(h)-1].End.Equal(gtx.Now)
}

// pressWindowPos resolves the WINDOW-space position of the pointer press that
// widget.Clickable recorded as p. It exists because Gio v0.10's widget.Press
// carries no PointerID: the button knows WHERE it was pressed in its OWN
// coordinates and WHEN, but not by whom. The frame is the correlation — Gio
// stamps Press.Start with the gtx.Now of the frame the press began, the same
// value the root cursor tracker stamps into pointerPressPos — and the map
// holds each pointer's own press point rather than a single global one.
//
// Reports false unless the match is UNIQUE. Two pointers pressing on one frame
// leaves nothing here to tell them apart, and guessing is precisely the bug
// this replaces: the menu opening under the wrong finger. Callers fall back to
// what they did before, which is no worse in that case and correct in every
// other. (The map still holds a pointer released THIS frame — entries are
// dropped one frame later — so a click's press is always resolvable, however
// many frames the press was held.)
func (w *Window) pressWindowPos(p widget.Press) (image.Point, bool) {
	var pos image.Point
	n := 0
	for _, pp := range w.pointerPressPos {
		if pp.at.Equal(p.Start) {
			pos, n = pp.pos, n+1
		}
	}
	return pos, n == 1
}

func (w *Window) menuAnchorForClick(btn *widget.Clickable, gtx layout.Context) image.Point {
	if pointerClickedThisFrame(btn, gtx) {
		// Anchor at THIS click's own press point. lastCursorPos is the last
		// pointer event of the frame from ANY source, so a second finger, a
		// mouse or a pen moving after the tap on "⋯" would drop the menu under
		// it — the same defect the long-press and right-click paths already fix
		// by going through pressAnchor. Those have a pointer.Event and can look
		// up by PointerID; a Clickable has only its press record, so resolve by
		// the frame the press began on instead.
		h := btn.History()
		if pos, ok := w.pressWindowPos(h[len(h)-1]); ok {
			return pos
		}
		return w.lastCursorPos // two pointers pressed that frame: nothing better exists
	}
	// Keyboard/accessibility: no fresh cursor. Anchor at the button's own
	// window rectangle if we captured it during a prior pointer interaction
	// (see menuDotsButton) — drop the menu just below the button's lower-left,
	// exactly where a real context menu appears. placeMenu flips/clamps it if
	// there is no room below.
	if r, ok := w.menuBtnRects[btn]; ok {
		return image.Pt(r.Min.X, r.Max.Y)
	}
	// Never pointer-touched (pure keyboard/Narrator navigation): fall back to
	// a deterministic, always-visible spot (placeMenu clamps it on-screen).
	// Use the ROOT window size — gtx here is a list item's nested context whose
	// Max.Y is near-unbounded, so its quarter would be off-screen.
	return image.Pt(w.rootSize.X/4, w.rootSize.Y/4)
}

// recordMenuButtonRect stores btn's window-space rectangle when THIS frame
// carries a pointer press on it: the press appears in History with local
// coordinates, and pressWindowPos resolves the SAME press to its window
// coordinates (by the frame it began on — not via lastCursorPos, which by then
// may hold a different pointer's later event), so their difference is the
// button's window origin. This is the only readback
// Gio's immediate-mode layout allows — there is no transform inspection — so
// the rectangle is captured opportunistically here and reused by
// menuAnchorForClick for later non-pointer activations.
func (w *Window) recordMenuButtonRect(btn *widget.Clickable, gtx layout.Context, dims layout.Dimensions) {
	h := btn.History()
	if len(h) == 0 {
		return
	}
	p := h[len(h)-1]
	if !p.Start.Equal(gtx.Now) {
		return // capture only on the frame the press BEGAN. The origin is a
		// DIFFERENCE between two coordinates of one instant: p.Position, this
		// press in the button's own space, and pressWindowPos(p), the same
		// press in window space. p.Position is frozen at the press, but the
		// button is re-laid-out every frame — on a later frame (drag, release)
		// a scrolling list has moved it, and the difference would name an
		// origin the button no longer has. Note this is a freshness guard
		// only: the correlation itself is p.Start, which pressWindowPos
		// matches against the tracker's press stamps and which stays valid for
		// as long as the press does.
	}
	win, ok := w.pressWindowPos(p)
	if !ok {
		// Two pointers pressed this frame, so which window point belongs to
		// THIS press is unknowable. Record nothing: a wrong rectangle is worse
		// than none — it would silently mis-place every later keyboard/Narrator
		// menu, while none falls back to the deterministic on-screen anchor and
		// the next unambiguous press captures the real one.
		return
	}
	origin := win.Sub(p.Position)
	w.menuBtnRects[btn] = image.Rectangle{Min: origin, Max: origin.Add(dims.Size)}
}

// menuDotsButton lays out a "⋯" glyph as a menu button. It uses a PLAIN
// Clickable (no material ink/hover), so there is no grey press box, and gives
// the glyph a small symmetric inset for a finger-reachable hit area WITHOUT a
// fixed 40dp square — that square was taller than the header row it sits in and
// pushed the timestamp down and the glyph in from the edge. desc is the
// localized accessibility name (a glyph-only button says nothing to Narrator).
func (w *Window) menuDotsButton(gtx layout.Context, btn *widget.Clickable, fg color.NRGBA, desc string) layout.Dimensions {
	dims := btn.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
		// Restore the accessibility role the plain Clickable drops (material's
		// added it): Narrator needs to know this is an interactive Button, not
		// just a labelled glyph. This is a semantic op only — no visuals, no ink.
		semantic.Button.Add(gtx.Ops)
		semantic.DescriptionOp(desc).Add(gtx.Ops)
		return layout.Inset{
			Top: unit.Dp(2), Bottom: unit.Dp(2),
			Left: unit.Dp(6), Right: unit.Dp(2),
		}.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
			lbl := material.Body1(w.theme, "⋯")
			lbl.Color = fg
			return lbl.Layout(gtx)
		})
	})
	// Capture this button's window rectangle when a pointer press this frame
	// makes it derivable, for later keyboard/Narrator activations.
	w.recordMenuButtonRect(btn, gtx, dims)
	return dims
}

// msgMenuButton returns the per-message "⋯" button — a guaranteed touch
// path to the context menu. Long-press works only while the finger stays
// within Gio's grab threshold (see handleTouchLongPress); the button works
// always.
func (w *Window) msgMenuButton(id domain.MessageRef) *widget.Clickable {
	if b, ok := w.msgMenuBtns[id]; ok {
		return b
	}
	b := new(widget.Clickable)
	w.msgMenuBtns[id] = b
	return b
}

// recipientMenuButton mirrors msgMenuButton for contact cards.
func (w *Window) recipientMenuButton(id domain.PeerIdentity) *widget.Clickable {
	if b, ok := w.recipientMenuBtns[id]; ok {
		return b
	}
	b := new(widget.Clickable)
	w.recipientMenuBtns[id] = b
	return b
}

func (w *Window) msgRightClickState(id domain.MessageRef) *rightClickState {
	if s, ok := w.msgRightClick[id]; ok {
		return s
	}
	s := new(rightClickState)
	w.msgRightClick[id] = s
	return s
}

func (w *Window) recipientRightClickState(id domain.PeerIdentity) *rightClickState {
	if s, ok := w.recipientRightClick[id]; ok {
		return s
	}
	s := new(rightClickState)
	w.recipientRightClick[id] = s
	return s
}

func (w *Window) ensureSelectedRecipient(recipients []domain.PeerIdentity, compact bool) {
	selected := w.snap.ActivePeer

	if len(recipients) == 0 {
		if strings.TrimSpace(selected.String()) != "" {
			w.recipientEditor.SetText(selected.String())
		} else {
			w.recipientEditor.SetText("")
		}
		return
	}

	for _, recipient := range recipients {
		if recipient == selected {
			w.recipientEditor.SetText(recipient.String())
			return
		}
	}

	if strings.TrimSpace(selected.String()) != "" {
		w.recipientEditor.SetText(selected.String())
		return
	}

	// Single-pane layout: an empty selection means "show the contact
	// list" — never auto-open a conversation. Auto-selecting here would
	// make the list unreachable (DeselectPeer would be undone on the
	// next frame) and would auto-mark messages seen for a chat that is
	// not actually on screen.
	if compact {
		return
	}

	// Auto-select first recipient. AutoSelectPeer sends seen receipts
	// the same way SelectPeer does — the chat is on screen.
	w.router.AutoSelectPeer(recipients[0])
	w.recipientEditor.SetText(recipients[0].String())
	w.focusComposerPending = true
}

func mergeRecipientOrder(recipients, order []domain.PeerIdentity) []domain.PeerIdentity {
	if len(recipients) == 0 {
		return nil
	}
	known := make(map[domain.PeerIdentity]struct{}, len(recipients))
	for _, recipient := range recipients {
		known[recipient] = struct{}{}
	}
	out := make([]domain.PeerIdentity, 0, len(recipients))
	used := make(map[domain.PeerIdentity]struct{}, len(recipients))
	for _, recipient := range order {
		if _, ok := known[recipient]; !ok {
			continue
		}
		if _, ok := used[recipient]; ok {
			continue
		}
		used[recipient] = struct{}{}
		out = append(out, recipient)
	}
	for _, recipient := range recipients {
		if _, ok := used[recipient]; ok {
			continue
		}
		used[recipient] = struct{}{}
		out = append(out, recipient)
	}
	return out
}

func (w *Window) layoutUnreadBadge(gtx layout.Context, count int) layout.Dimensions {
	height := gtx.Dp(unit.Dp(24))
	width := gtx.Dp(unit.Dp(28))
	labelText := intToString(count)
	if count > 9 {
		labelText = "9+"
		width = gtx.Dp(unit.Dp(34))
	}
	gtx.Constraints.Min = image.Pt(width, height)
	gtx.Constraints.Max = image.Pt(width, height)
	return layout.Stack{}.Layout(gtx,
		layout.Expanded(func(gtx layout.Context) layout.Dimensions {
			rr := clip.UniformRRect(image.Rectangle{Max: image.Pt(width, height)}, height/2)
			stack := clip.Stroke{
				Path:  rr.Path(gtx.Ops),
				Width: float32(gtx.Dp(unit.Dp(1))),
			}.Op().Push(gtx.Ops)
			defer stack.Pop()
			paint.ColorOp{Color: color.NRGBA{R: 221, G: 228, B: 240, A: 255}}.Add(gtx.Ops)
			paint.PaintOp{}.Add(gtx.Ops)
			return layout.Dimensions{Size: image.Pt(width, height)}
		}),
		layout.Stacked(func(gtx layout.Context) layout.Dimensions {
			label := material.Caption(w.theme, labelText)
			label.Color = color.NRGBA{R: 232, G: 237, B: 247, A: 255}
			return layout.Inset{Left: unit.Dp(10), Top: unit.Dp(3)}.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
				return layout.Center.Layout(gtx, label.Layout)
			})
		}),
	)
}

type contactPresenceState uint8

const (
	contactPresenceUnknown contactPresenceState = iota
	contactPresenceOffline
	// contactPresenceProbing — a path exists and the contact has not
	// answered yet. Deliberately not green: it is a claim we have not
	// earned.
	contactPresenceProbing
	// contactPresenceOnline — the contact signed something for us. This is
	// the only state drawn as a solid green avatar.
	contactPresenceOnline
	// contactPresenceOnlineInferred — believed present because a route to
	// them exists, for a contact that cannot answer a liveness probe at all.
	// Drawn as a DOTTED ring so the difference between "they answered" and
	// "we assume so" is visible rather than merely recorded.
	//
	// It disappears with the route fallback itself — see
	// node/presence_route_fallback.go, TODO(presence-route-fallback-removal).
	contactPresenceOnlineInferred
)

// contactPresence reads what the node believes. It no longer COMPUTES
// anything: deciding presence from a routing projection is what produced up to
// ten minutes of false green, and that decision now lives in the node with the
// evidence it needs to make it properly.
func contactPresence(status service.NodeStatus, fingerprint domain.PeerIdentity) contactPresenceState {
	if status.Presence != nil {
		presence := status.Presence.Get(fingerprint)
		switch presence.State {
		case domain.PresenceOnline:
			if presence.IsProven() {
				return contactPresenceOnline
			}
			return contactPresenceOnlineInferred
		case domain.PresenceOffline:
			return contactPresenceOffline
		case domain.PresenceProbing:
			return contactPresenceProbing
		default:
			return contactPresenceUnknown
		}
	}

	// The node did not answer fetch_presence. That happens against a node
	// older than this interface (remote-RPC mode can pair them), and the
	// honest reading of the reachability set is exactly what it always was —
	// an inference from routing, so it is reported as the inferred state and
	// not as a proven one.
	if status.ReachableIDs == nil {
		return contactPresenceUnknown
	}
	if status.ReachableIDs[fingerprint] {
		return contactPresenceOnlineInferred
	}
	return contactPresenceOffline
}

func (w *Window) layoutContactPresenceAvatar(gtx layout.Context, status service.NodeStatus, fingerprint domain.PeerIdentity) layout.Dimensions {
	return w.layoutPresenceAvatar(gtx, status, fingerprint, 38, 23)
}

func (w *Window) layoutPresenceAvatar(gtx layout.Context, status service.NodeStatus, fingerprint domain.PeerIdentity, avatarSize, avatarIconSize unit.Dp) layout.Dimensions {
	style := contactPresenceAvatarStyle(contactPresence(status, fingerprint))
	blocked := w.client.UserBlocks().Contains(fingerprint)
	if blocked {
		style = presenceAvatarStyle{shape: avatarShapeFilled,
			edge: color.NRGBA{R: 45, G: 56, B: 71, A: 255},
			icon: color.NRGBA{R: 142, G: 155, B: 173, A: 255}}
	}
	icon := w.personIcon
	if style.outlineIcon {
		icon = w.personOutlineIcon
	}

	side := gtx.Dp(avatarSize)
	gtx.Constraints.Min = image.Pt(side, side)
	gtx.Constraints.Max = image.Pt(side, side)
	bounds := image.Pt(side, side)
	// Explicit centering prevents the smaller foreground icon from inheriting
	// Stack's north-west zero-value alignment inside the avatar circle.
	dims := layout.Stack{Alignment: layout.Center}.Layout(gtx,
		layout.Expanded(func(gtx layout.Context) layout.Dimensions {
			return layoutPresenceDisc(gtx, bounds, style)
		}),
		layout.Stacked(func(gtx layout.Context) layout.Dimensions {
			if icon == nil {
				return layout.Dimensions{}
			}
			return ui.Icon(gtx, icon, avatarIconSize, style.icon)
		}),
	)
	if blocked {
		w.drawBlockedBadge(gtx, avatarSize)
	}
	return dims
}

// The contact avatar and chat header use the same presence evidence
// and distinguish proven, inferred and unknown states at both sizes.
func layoutPresenceDisc(gtx layout.Context, bounds image.Point, style presenceAvatarStyle) layout.Dimensions {
	switch style.shape {
	case avatarShapeFilled:
		defer clip.Ellipse{Max: bounds}.Push(gtx.Ops).Pop()
		paint.ColorOp{Color: style.edge}.Add(gtx.Ops)
		paint.PaintOp{}.Add(gtx.Ops)
	case avatarShapeOutline:
		// Strokes straddle their path. Keep the outside half inside the
		// avatar's clip, including odd pixel widths on HiDPI screens.
		width := max(1, gtx.Dp(1.5))
		ring := image.Rectangle{Max: bounds}.Inset((width + 1) / 2)
		paint.FillShape(gtx.Ops, style.edge, clip.Stroke{
			Path: clip.Ellipse(ring).Path(gtx.Ops), Width: float32(width),
		}.Op())
	case avatarShapeStriped:
		// A STRIPED green disc: still green, still a whole avatar,
		// but visibly not the solid one.
		//
		// The first version put small white dots on the rim of the
		// solid disc, and at 38dp that reads as "online" with a
		// smudge — the distinction the source exists to show was
		// invisible in the only place it matters. Stripes cover the
		// whole face, so the difference survives the size the
		// contact list actually uses: green says "we believe they
		// are here", the breaks say "we did not hear it from them".
		_ = layoutStripedDisc(gtx, bounds, style.edge)
	}
	return layout.Dimensions{Size: bounds}
}

// avatarShape is how the presence ring around a contact is drawn.
type avatarShape uint8

const (
	avatarShapeFilled avatarShape = iota
	avatarShapeOutline
	// avatarShapeStriped is the striped disc used for a presence this node
	// inferred rather than witnessed.
	avatarShapeStriped
)

// presenceAvatarStyle is the whole visual decision for one presence state,
// separated from the drawing so that "these two states look different" is a
// property a test can assert rather than something a reader has to trace
// through paint operations.
type presenceAvatarStyle struct {
	shape avatarShape
	// edge is the colour of the disc, the outline or the dots.
	edge        color.NRGBA
	icon        color.NRGBA
	outlineIcon bool
}

var (
	presenceGreen = color.NRGBA{R: 25, G: 137, B: 65, A: 255}
	presenceSlate = color.NRGBA{R: 96, G: 118, B: 146, A: 255}
	presenceGrey  = color.NRGBA{R: 83, G: 101, B: 124, A: 255}
	presenceMuted = color.NRGBA{R: 174, G: 193, B: 216, A: 255}
	presenceLight = color.NRGBA{R: 246, G: 249, B: 252, A: 255}
)

// contactPresenceAvatarStyle maps a presence state to its appearance. Every
// state must look different from every other one — TestPresenceStatesLookDifferent
// holds that, because a distinction the interface does not draw is a
// distinction that does not exist for the person using it.
func contactPresenceAvatarStyle(state contactPresenceState) presenceAvatarStyle {
	switch state {
	case contactPresenceOnline:
		// Witnessed: a solid green disc. The only state that earns it.
		return presenceAvatarStyle{shape: avatarShapeFilled, edge: presenceGreen, icon: presenceLight}
	case contactPresenceOnlineInferred:
		// Inferred from the routing table: green, because the belief is
		// "they are here"; striped, because nothing they did supports it.
		// The outline icon carries the same message a second time, so the
		// difference survives a viewer who cannot separate the two greens.
		return presenceAvatarStyle{shape: avatarShapeStriped, edge: presenceGreen, icon: presenceLight, outlineIcon: true}
	case contactPresenceProbing:
		// Asked, not yet answered.
		return presenceAvatarStyle{shape: avatarShapeFilled, edge: presenceSlate, icon: presenceLight}
	case contactPresenceUnknown:
		return presenceAvatarStyle{shape: avatarShapeOutline, edge: presenceMuted, icon: presenceMuted, outlineIcon: true}
	default:
		// Offline.
		return presenceAvatarStyle{shape: avatarShapeFilled, edge: presenceGrey, icon: presenceLight}
	}
}

// Stripe geometry for the inferred-presence avatar: 45° diagonals of equal
// width and gap. Wide enough to survive a 38dp circle — a finer pitch turns
// into a texture at this size and stops reading as "not the plain one".
const (
	avatarStripeWidth = unit.Dp(4)
	avatarStripePitch = unit.Dp(8)
)

// avatarStripeShade darkens the base colour for the stripe.
//
// Low contrast on purpose: the avatar must still read as green at a glance —
// the state IS "present" — while being unmistakably not the plain disc. A
// high-contrast stripe would read as a different state rather than as the same
// state held with less confidence.
func avatarStripeShade(base color.NRGBA) color.NRGBA {
	const factor = 0.72
	return color.NRGBA{
		R: uint8(float32(base.R) * factor),
		G: uint8(float32(base.G) * factor),
		B: uint8(float32(base.B) * factor),
		A: base.A,
	}
}

// layoutStripedDisc fills the avatar circle and lays 45° stripes across it.
// It returns how many stripes it actually drew.
//
// Both the fill and the stripes are clipped to the same circle, so the stripes
// end exactly at its edge instead of squaring off the avatar.
//
// The count is returned so a test can assert the stripes are really there. The
// style struct alone cannot: it would still say "striped" if the loop below
// drew nothing, and an avatar that claims to be striped while rendering as a
// plain green disc is the exact failure this whole distinction exists to
// prevent — the user is shown a witnessed presence when we only inferred one.
func layoutStripedDisc(gtx layout.Context, bounds image.Point, base color.NRGBA) int {
	defer clip.Ellipse{Max: bounds}.Push(gtx.Ops).Pop()
	paint.ColorOp{Color: base}.Add(gtx.Ops)
	paint.PaintOp{}.Add(gtx.Ops)

	width := float32(gtx.Dp(avatarStripeWidth))
	pitch := float32(gtx.Dp(avatarStripePitch))
	if width <= 0 || pitch <= width {
		return 0
	}
	stripe := avatarStripeShade(base)
	side := float32(max(bounds.X, bounds.Y))

	// Each stripe is a parallelogram whose top and bottom edges are offset by
	// the height, which is what makes the edge run at 45°. Starting one full
	// side to the left covers the corner the slant would otherwise miss.
	drawn := 0
	for offset := -side; offset <= 2*side; offset += pitch {
		var path clip.Path
		path.Begin(gtx.Ops)
		path.MoveTo(f32.Pt(offset, 0))
		path.LineTo(f32.Pt(offset+width, 0))
		path.LineTo(f32.Pt(offset+width-side, side))
		path.LineTo(f32.Pt(offset-side, side))
		path.Close()

		band := clip.Outline{Path: path.End()}.Op().Push(gtx.Ops)
		paint.ColorOp{Color: stripe}.Add(gtx.Ops)
		paint.PaintOp{}.Add(gtx.Ops)
		band.Pop()
		drawn++
	}
	return drawn
}

func shouldShowContactLastOnlineLabel(gtx layout.Context, contactRow bool) bool {
	return contactRow && gtx.Constraints.Max.X >= gtx.Dp(unit.Dp(280))
}

// contactLastOnlineAt returns the best identity-scoped activity timestamp the
// desktop currently owns. A live route is represented by the online avatar,
// so it returns no timestamp instead of a moving wall clock. Outgoing
// messages are never peer-presence evidence.
//
// Evidence comes in two classes, and they are ranked rather than compared.
//
// OBSERVATIONS are what this node saw with its own clock: Contact.LastOnlineAt
// (a lost route, or a DM the sender handed us over its own session) and the
// peer-health timestamps. Within the class the newest wins.
//
// MESSAGE-DERIVED evidence is RouterPeerState.LastIncomingAt: the newest
// message this contact wrote, recomputed by the router from the chatlog and
// never persisted. It carries the SENDER's clock — the one party who gains
// from appearing recently online — so it is spent only when no observation
// exists at all.
//
// The trade that ranking makes, stated plainly: freshness is given up for
// provenance. A week-old peer-health stamp beats a message the contact sent
// an hour ago through a relay, so a contact who is only ever reachable
// indirectly can read as older than they are. Forward-dated timestamps are
// already refused on the way in (the store skips rows dated after now, and
// the router's merge refuses them again), so this is not about the lie a
// sender can tell in one message — it is about not letting a value the peer
// chose outrank one this node witnessed.
//
// None of them is the preview. The preview is the last row of the thread,
// which is our own message in every conversation we answered last — the
// ordinary case — and reading presence from it silently loses the contact's
// own message behind our reply.
// contactLastOnlineAt is the "last seen" stamp shown under a contact who is not
// here now. It returns zero for a contact who IS here — there is nothing to say
// about when they were last around while they are around.
//
// "Here" is decided by the same presence projection the avatar uses. It used to
// be decided by ReachableIDs independently, and the two could disagree: a stale
// route made this function hide the timestamp while presence had already turned
// the avatar grey, leaving a grey contact with no explanation under it. One
// question, one answer.
func contactLastOnlineAt(status service.NodeStatus, state *service.RouterPeerState, fingerprint domain.PeerIdentity, peerHealthLastOnline time.Time) time.Time {
	switch contactPresence(status, fingerprint) {
	case contactPresenceOnline, contactPresenceOnlineInferred:
		return time.Time{}
	}
	observed := peerHealthLastOnline
	if contact, ok := status.Contacts[fingerprint.String()]; ok && contact.LastOnlineAt.Valid() {
		if persisted := contact.LastOnlineAt.Time(); persisted.After(observed) {
			observed = persisted
		}
	}
	if !observed.IsZero() {
		return observed
	}

	if state != nil && state.LastIncomingAt.Valid() {
		return state.LastIncomingAt.Time()
	}
	return time.Time{}
}

func (w *Window) rebuildPeerLastOnlineIndex() {
	if w.peerLastOnlineByIdentity == nil {
		w.peerLastOnlineByIdentity = make(map[domain.PeerIdentity]time.Time)
	} else {
		clear(w.peerLastOnlineByIdentity)
	}
	for _, peer := range w.snap.NodeStatus.PeerHealth {
		identity := domain.PeerIdentityFromWire(peer.PeerID)
		if identity.IsZero() {
			continue
		}
		last := w.peerLastOnlineByIdentity[identity]
		last = newerOptionalTime(last, peer.LastDisconnectedAt)
		last = newerOptionalTime(last, peer.LastUsefulReceiveAt)
		last = newerOptionalTime(last, peer.LastPongAt)
		last = newerOptionalTime(last, peer.LastConnectedAt)
		if !last.IsZero() {
			w.peerLastOnlineByIdentity[identity] = last
		}
	}
}

func newerOptionalTime(current time.Time, candidate domain.OptionalTime) time.Time {
	if candidate.Valid() && candidate.Time().After(current) {
		return candidate.Time()
	}
	return current
}

func formatContactLastOnline(now, last time.Time, language string) string {
	if now.IsZero() || last.IsZero() {
		return ""
	}
	last = last.In(now.Location())
	today := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, now.Location())
	lastDay := time.Date(last.Year(), last.Month(), last.Day(), 0, 0, 0, 0, now.Location())

	daysAgo := calendarDayDistance(today, lastDay)
	switch {
	case daysAgo <= 0:
		return last.Format("15:04")
	case daysAgo == 1:
		return translate(language, "clients.last_online_yesterday")
	case daysAgo <= 6:
		return translateCount(language, "clients.last_online_days", daysAgo)
	default:
		return last.Format(translate(language, "clients.last_online_date_format"))
	}
}

func calendarDayDistance(later, earlier time.Time) int {
	laterYear, laterMonth, laterDay := later.Date()
	earlierYear, earlierMonth, earlierDay := earlier.Date()
	laterUTC := time.Date(laterYear, laterMonth, laterDay, 0, 0, 0, 0, time.UTC)
	earlierUTC := time.Date(earlierYear, earlierMonth, earlierDay, 0, 0, 0, 0, time.UTC)
	return int(laterUTC.Sub(earlierUTC) / (24 * time.Hour))
}

func (w *Window) contactPresenceDescription(now time.Time, status service.NodeStatus, fingerprint domain.PeerIdentity, includeLastOnline bool) string {
	if w.client.UserBlocks().Contains(fingerprint) {
		return w.t("block.status")
	}
	presence := contactPresence(status, fingerprint)
	// Every state a sighted user can tell apart must be speakable, or the
	// distinction the source exists to draw is sighted-only.
	//
	// An earlier version said "Online" for both online states and folded
	// `probing` into `unknown`. The stripes are not available to a screen
	// reader, so that made a normative difference — proven versus inferred —
	// invisible to exactly the users who cannot see it.
	switch presence {
	case contactPresenceOnline:
		return w.t("clients.presence.online")
	case contactPresenceOnlineInferred:
		return w.t("clients.presence.online_inferred")
	case contactPresenceProbing:
		return w.t("clients.presence.probing")
	}
	if !includeLastOnline {
		if presence == contactPresenceUnknown {
			return w.t("clients.presence.unknown")
		}
		return w.t("clients.presence.offline")
	}

	last := contactLastOnlineAt(status, w.snap.Peers[fingerprint], fingerprint, w.peerLastOnlineByIdentity[fingerprint])
	formatted := formatContactLastOnline(now, last, w.language)
	if formatted == "" {
		if presence == contactPresenceUnknown {
			return w.t("clients.presence.unknown")
		}
		return w.t("clients.presence.offline")
	}
	if presence == contactPresenceUnknown {
		return w.t("clients.presence.unknown_last_online", formatted)
	}
	return w.t("clients.last_online", formatted)
}

func (w *Window) layoutContactLastOnline(gtx layout.Context, status service.NodeStatus, fingerprint domain.PeerIdentity) layout.Dimensions {
	last := contactLastOnlineAt(status, w.snap.Peers[fingerprint], fingerprint, w.peerLastOnlineByIdentity[fingerprint])
	formatted := formatContactLastOnline(gtx.Now, last, w.language)
	if formatted == "" {
		return layout.Dimensions{}
	}
	label := material.Caption(w.theme, formatted)
	label.Color = color.NRGBA{R: 162, G: 177, B: 198, A: 255}
	label.MaxLines = 1
	return label.Layout(gtx)
}

// layoutReachableIndicator draws a small circle reflecting the routing table
// reachability of the identity. Three visual states:
//
//   - ReachableIDs == nil         → gray outline only (probe failed / data unavailable)
//   - ReachableIDs[id] == true    → green filled (at least one live route)
//   - ReachableIDs[id] == false   → gray filled  (no live route)
func (w *Window) layoutReachableIndicator(gtx layout.Context, status service.NodeStatus, fingerprint domain.PeerIdentity) layout.Dimensions {
	sz := gtx.Dp(unit.Dp(10))
	bounds := image.Pt(sz, sz)

	if status.ReachableIDs == nil {
		// Stroke-only circle: no reachability data available.
		strokeWidth := float32(gtx.Dp(unit.Dp(1.5)))
		stk := clip.Stroke{
			Path:  clip.Ellipse{Max: bounds}.Path(gtx.Ops),
			Width: strokeWidth,
		}.Op().Push(gtx.Ops)
		paint.ColorOp{Color: color.NRGBA{R: 96, G: 110, B: 130, A: 255}}.Add(gtx.Ops)
		paint.PaintOp{}.Add(gtx.Ops)
		stk.Pop()
		return layout.Dimensions{Size: bounds}
	}

	indicatorColor := color.NRGBA{R: 96, G: 110, B: 130, A: 255} // gray — unreachable
	if status.ReachableIDs[fingerprint] {
		indicatorColor = color.NRGBA{R: 72, G: 199, B: 142, A: 255} // green — reachable
	}
	defer clip.Ellipse{Max: bounds}.Push(gtx.Ops).Pop()
	paint.ColorOp{Color: indicatorColor}.Add(gtx.Ops)
	paint.PaintOp{}.Add(gtx.Ops)
	return layout.Dimensions{Size: bounds}
}

func ellipsize(s string, limit int) string {
	s = strings.TrimSpace(strings.ReplaceAll(s, "\n", " "))
	if limit <= 0 || len([]rune(s)) <= limit {
		return s
	}
	runes := []rune(s)
	if limit <= 1 {
		return string(runes[:limit])
	}
	return string(runes[:limit-1]) + "…"
}

func intToString(v int) string {
	return strconv.Itoa(v)
}

func (w *Window) layoutConversation(gtx layout.Context, recipient domain.PeerIdentity, conversation []service.DirectMessage) layout.Dimensions {
	w.chatViewportH = gtx.Constraints.Max.Y

	// The row count behind menuRectSig is recorded in layoutChatHistory, above the
	// early returns that lay out no list — not here, where those paths never
	// reach it.
	// The divider goes INSIDE the element of the message it sits above, not
	// in an element of its own: list indices stay message indices, which is
	// what the reply jump and the reader position are both built on.
	firstUnread, hasDivider := w.snap.UnreadMarker.FirstUnread()
	w.chatReader.beginFrame()
	list := material.List(w.theme, &w.chatList)
	dims := list.Layout(gtx, len(conversation), func(gtx layout.Context, index int) layout.Dimensions {
		message := conversation[index]
		divided := unreadDividerAbove(firstUnread, hasDivider, message)
		child := layout.Flex{Axis: layout.Vertical}.Layout(gtx,
			layout.Rigid(func(gtx layout.Context) layout.Dimensions {
				if index > 0 && sameChatDay(message.Timestamp, conversation[index-1].Timestamp) {
					return layout.Dimensions{}
				}
				return w.layoutChatDate(gtx, message.Timestamp)
			}),
			layout.Rigid(func(gtx layout.Context) layout.Dimensions {
				if !divided {
					return layout.Dimensions{}
				}
				return w.kit().UnreadDivider(gtx, w.t("chat.unread_messages"))
			}),
			layout.Rigid(func(gtx layout.Context) layout.Dimensions {
				return layout.Inset{Bottom: unit.Dp(10)}.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
					last := index == len(conversation)-1 || conversation[index+1].Sender != message.Sender ||
						!sameChatDay(conversation[index+1].Timestamp, message.Timestamp) ||
						unreadDividerAbove(firstUnread, hasDivider, conversation[index+1])
					return w.layoutChatBubble(gtx, recipient, message, last)
				})
			}),
		)
		// The heights a jump and the reader position need, taken where the
		// list itself measured them — insets and divider included, because
		// they are part of what the list scrolls past. Nothing else knows
		// these numbers: a bubble's height is its text, its quote, its
		// thumbnail and its reaction row, and none of those are known until
		// they are laid out.
		w.chatJump.measure(index, child.Size.Y)
		w.chatReader.measure(index, child.Size.Y)
		return child
	})
	// After the list, never before it: this is where a jump finds out whether
	// the target went where it was put, and where the reader's position is
	// read — Position only means either once the pass that rewrites it has
	// finished.
	w.noteChatJumpDrawn(len(conversation))
	w.reportReaderPosition(gtx, recipient, conversation)
	return dims
}

func sameChatDay(a, b time.Time) bool {
	ay, am, ad := a.Local().Date()
	by, bm, bd := b.Local().Date()
	return ay == by && am == bm && ad == bd
}

func (w *Window) layoutChatDate(gtx layout.Context, at time.Time) layout.Dimensions {
	if at.IsZero() {
		return layout.Dimensions{}
	}
	gtx.Constraints.Min.X = gtx.Constraints.Max.X
	return layout.Inset{Top: 4, Bottom: 10}.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
		return layout.Center.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
			return ui.Filled(gtx, ui.PanelFill(), 12, func(gtx layout.Context) layout.Dimensions {
				return layout.Inset{Top: 3, Bottom: 3, Left: 11, Right: 11}.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
					label := material.Caption(w.theme, at.Local().Format("02.01.2006"))
					label.Color = ui.MessageStatusColor()
					return label.Layout(leftToRight(gtx))
				})
			})
		})
	})
}

func (w *Window) layoutChatBubble(gtx layout.Context, recipient domain.PeerIdentity, message service.DirectMessage, last bool) layout.Dimensions {
	mine := message.Sender == w.snap.MyAddress
	side, author := layout.W, w.peerDisplayName(recipient)
	if mine {
		side, author = layout.E, w.t("chat.you_label")
	}
	// Align against the entire list row, even when both bubbles are short.
	gtx.Constraints.Min.X = gtx.Constraints.Max.X
	return side.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
		width := gtx.Constraints.Max.X
		limit := width * 4 / 5
		if message.Command == domain.DMCommandFileAnnounce || message.ReplyTo != "" {
			limit = max(limit, width-gtx.Dp(24))
		}
		bubble := func(gtx layout.Context) layout.Dimensions {
			gtx.Constraints.Max.X = min(gtx.Constraints.Max.X, limit)
			return w.chatBubbleCard(gtx, message, mine, author)
		}
		if mine {
			return bubble(gtx)
		}
		return layout.Flex{Alignment: layout.End, Gap: gtx.Dp(7)}.Layout(gtx,
			layout.Rigid(func(gtx layout.Context) layout.Dimensions {
				if !last {
					return layout.Spacer{Width: 30}.Layout(gtx)
				}
				return w.layoutPresenceAvatar(gtx, w.snap.NodeStatus, recipient, 30, 18)
			}), layout.Rigid(bubble))
	})
}

func (w *Window) chatBubbleCard(gtx layout.Context, message service.DirectMessage, isMine bool, author string) layout.Dimensions {
	// Read right-click / touch long-press events from the previous frame.
	rc := w.msgRightClickState(messageRef(message))
	openMsgMenu := func(pos image.Point) {
		msgCopy := message
		w.msgContextMsg = &msgCopy
		w.msgContextPos = pos
		// Same contract as the identity menu: the menu takes focus, and hands
		// it back to this bubble's "⋯" button when it closes.
		w.msgMenuFocus.open(w.msgMenuButton(messageRef(message)))
	}
	slopPx := float32(gtx.Dp(longPressSlop))
	for {
		ev, ok := gtx.Event(pointer.Filter{
			Target: rc,
			Kinds:  pointer.Press | pointer.Release | pointer.Move | pointer.Drag | pointer.Cancel,
		})
		if !ok {
			break
		}
		pe, ok := ev.(pointer.Event)
		if !ok {
			continue
		}
		rc.handleTouchLongPress(pe, gtx.Now, slopPx, w.pressAnchor(pe))
		if pe.Kind == pointer.Press && pe.Buttons.Contain(pointer.ButtonSecondary) {
			// Anchor at THIS pointer's press position (see recipient site).
			openMsgMenu(w.pressAnchor(pe))
		}
	}
	w.cancelLongPressOnMultiTouch(rc)
	if rc.longPressTriggered(gtx) {
		openMsgMenu(rc.pressCursor)
	}

	// Only plain text with a short receipt can share a line with its status.
	inline := message.Command != domain.DMCommandFileAnnounce && !strings.Contains(message.Body, "\n") &&
		(message.ReceiptStatus == "" || message.ReceiptStatus == "delivered" || message.ReceiptStatus == "seen")
	macro := op.Record(gtx.Ops)
	dims := w.kit().MessageBubble(gtx, ui.MessageBubble{
		Mine:         isMine,
		Quote:        w.bubbleQuote(message, isMine),
		Menu:         w.bubbleMenu(message, openMsgMenu),
		InlineStatus: inline,
		Body:         w.bubbleBody(message, isMine),
		Reactions:    w.bubbleReactions(message),
		Status:       w.bubbleStatus(message, isMine),
		Highlight:    w.msgHighlight.levelFor(messageRef(message)),
	})
	bubbleCall := macro.Stop()

	// Create a clip area sized to the bubble so that event.Op is scoped
	// exclusively to this message. Without it, all message tags share the parent list's
	// area, causing the wrong message to be selected on right-click.
	defer clip.Rect(image.Rectangle{Max: dims.Size}).Push(gtx.Ops).Pop()
	event.Op(gtx.Ops, rc)
	semantic.DescriptionOp(author + " · " + message.Timestamp.Local().Format(chatTimestampLayout)).Add(gtx.Ops)
	bubbleCall.Add(gtx.Ops)

	return dims
}

// bubbleQuote is the reply block, or nil when the message answers nothing.
func (w *Window) bubbleQuote(message service.DirectMessage, isMine bool) layout.Widget {
	if message.ReplyTo == "" {
		return nil
	}
	return func(gtx layout.Context) layout.Dimensions {
		return w.layoutReplyQuote(gtx, message.ReplyTo, isMine)
	}
}

// Keep a separate click target for touch and keyboard use. The message
// text remains selectable and right-click/long press still cover the card.
func (w *Window) bubbleMenu(message service.DirectMessage, openMenu func(image.Point)) layout.Widget {
	return func(gtx layout.Context) layout.Dimensions {
		btn := w.msgMenuButton(messageRef(message))
		for btn.Clicked(gtx) {
			openMenu(w.menuAnchorForClick(btn, gtx))
		}
		return w.menuDotsButton(gtx, btn, ui.MessageStatusColor(), w.t("context.menu_button_message"))
	}
}

// bubbleBody is the message text, or the file card for a file announcement.
func (w *Window) bubbleBody(message service.DirectMessage, isMine bool) layout.Widget {
	return func(gtx layout.Context) layout.Dimensions {
		if message.Command == domain.DMCommandFileAnnounce && message.CommandData != "" {
			return w.layoutFileCard(gtx, message, isMine)
		}

		// The message is its author's text, not its reader's: direction comes
		// from the body itself, so an Arabic message reads right to left in
		// every build and an English one left to right in the Arabic build.
		gtx = directedByContent(gtx, message.Body)

		sel := w.messageSelectable(messageRef(message))
		sel.SetText(message.Body)
		textColor := color.NRGBA{R: 245, G: 247, B: 250, A: 255}
		selColor := color.NRGBA{R: 72, G: 96, B: 140, A: 180}

		textMacro := op.Record(gtx.Ops)
		paint.ColorOp{Color: textColor}.Add(gtx.Ops)
		textMaterial := textMacro.Stop()

		selMacro := op.Record(gtx.Ops)
		paint.ColorOp{Color: selColor}.Add(gtx.Ops)
		selMaterial := selMacro.Stop()

		return sel.Layout(gtx, w.theme.Shaper, font.Font{Typeface: w.theme.Face}, w.theme.TextSize, textMaterial, selMaterial)
	}
}

// bubbleReactions is the chip row under the body, and nil while the message
// carries no reactions.
//
// What it draws comes from the conversation cache rather than from the message,
// because a reaction is not a property of a message: it is a fact by an actor,
// merged from what this node decided and what peers stated, and it changes
// without the message changing. See reactions.go and docs/ui.md ("Shared UI
// components", reactions).
func (w *Window) bubbleReactions(message service.DirectMessage) layout.Widget {
	reactions := w.messageReactions(message)
	if len(reactions) == 0 {
		return nil
	}
	return func(gtx layout.Context) layout.Dimensions {
		chips := w.messageReactionChips(messageRef(message))
		// Drained on the frame they were drawn on, against the set that was
		// drawn: a chip is a button with a button's semantics, so leaving the
		// presses unread would announce an action to a screen reader and then
		// not perform it — and the press would still be queued when the row is
		// next laid out, on whatever the message is by then.
		w.handleReactionChipTap(gtx, chips, message, reactions)
		return w.kit().ReactionChips(gtx, chips, reactions)
	}
}

// A timestamp belongs to both sides. A delivery receipt belongs only to
// our own messages. The mark is derived independently from the envelope.
func (w *Window) bubbleStatus(message service.DirectMessage, isMine bool) layout.Widget {
	delivery := w.bubbleDeliveryStatus(message, isMine)
	right := delivery
	if !message.Timestamp.IsZero() {
		right = func(gtx layout.Context) layout.Dimensions {
			clock := material.Caption(w.theme, message.Timestamp.Local().Format("15:04"))
			clock.Color = ui.MessageStatusColor()
			gtx = leftToRight(gtx)
			if delivery == nil {
				return clock.Layout(gtx)
			}
			return layout.Flex{Alignment: layout.Middle, Gap: gtx.Dp(5)}.Layout(gtx, layout.Rigid(clock.Layout), layout.Rigid(delivery))
		}
	}
	return ui.MessageStatusRow(w.bubbleProtectionMark(message), right)
}

func (w *Window) bubbleDeliveryStatus(message service.DirectMessage, isMine bool) layout.Widget {
	if !isMine {
		return nil
	}
	status, ok := messageStatusText(message, w.t)
	if !ok {
		return nil
	}
	return func(gtx layout.Context) layout.Dimensions {
		label := material.Caption(w.theme, status)
		label.Color = ui.MessageStatusColor()
		if !message.DeliveredAt.Valid() {
			switch message.ReceiptStatus {
			case "queued", "retrying", string(domain.DeliveryStatusAwaitingKey):
				label.Color = color.NRGBA{R: 255, G: 219, B: 141, A: 255}
			case "failed", "expired", string(domain.DeliveryStatusUndeliverable):
				label.Color = color.NRGBA{R: 255, G: 202, B: 196, A: 255}
			}
		}
		return label.Layout(leftToRight(gtx))
	}
}

// Full timestamp for quotes, accessible labels and receipts on a different day.
const chatTimestampLayout = "02.01.2006 15:04"

// messageStatusText renders the delivery line for one outgoing message and
// reports whether there is a line at all.
//
// The receipt status and the delivery timestamp are read together rather than
// in sequence: "delivered" with a time and "delivered" without are different
// lines, and a message whose only evidence of arrival is the timestamp still
// gets the single tick. tr is the window's t method, injected so the mapping
// stays a pure function for tests.
func messageStatusText(message service.DirectMessage, tr func(string, ...any) string) (string, bool) {
	deliveredAt := func() string {
		at := message.DeliveredAt.Time().Local()
		if sameChatDay(at, message.Timestamp) {
			if at.Format("15:04") == message.Timestamp.Local().Format("15:04") {
				return ""
			}
			return " " + at.Format("15:04")
		}
		return " " + at.Format(chatTimestampLayout)
	}
	switch {
	case message.ReceiptStatus == "seen" && message.DeliveredAt.Valid():
		return "✓✓" + deliveredAt(), true
	case message.ReceiptStatus == "seen":
		return "✓✓", true
	case message.ReceiptStatus == "delivered" && message.DeliveredAt.Valid():
		return "✓" + deliveredAt(), true
	case message.ReceiptStatus == "delivered":
		return "✓", true
	case message.DeliveredAt.Valid():
		return "✓" + deliveredAt(), true
	}
	pending := map[string]string{
		"queued":   "chat.status.queued",
		"retrying": "chat.status.retrying",
		"failed":   "chat.status.failed",
		"expired":  "chat.status.expired",
		"sent":     "chat.status.sent",
		// A message held for the recipient's layer key stays in the
		// conversation under this mark instead of going back to the composer.
		string(domain.DeliveryStatusAwaitingKey): "chat.status.awaiting_key",
	}
	if message.ReceiptStatus == string(domain.DeliveryStatusUndeliverable) {
		return tr(undeliverableStatusKey(message.OwnNote)), true
	}
	key, ok := pending[message.ReceiptStatus]
	if !ok {
		return "", false
	}
	return tr(key), true
}

// undeliverableStatusKey is the terminal status line of one message, in
// two groups: "not sent" for a message that never left this node, "not
// delivered" for one that reached the recipient's side. A message whose
// reason is not known reads as not delivered: the claim that it never left
// this node needs the reason that says so. The reason itself is in the
// message menu.
func undeliverableStatusKey(note domain.OwnMessageNote) string {
	if reason, stored := note.Undeliverable.Get(); stored && !reason.ReachedNetwork() {
		return "chat.status.not_sent"
	}
	return "chat.status.not_delivered"
}

// messageSelectable returns a reusable Selectable widget for the given
// message ID, creating one on first access. This allows users to select
// and copy message text in the chat view. All per-message caches
// (including this one) are reset on conversation change in
// resetConversationStateOnPeerChange — early in layout, before any bubble
// registers event tags — to prevent unbounded growth across chat peers.
func (w *Window) messageSelectable(id domain.MessageRef) *widget.Selectable {
	sel := w.messageSelectables[id]
	if sel == nil {
		sel = &widget.Selectable{}
		w.messageSelectables[id] = sel
	}
	return sel
}

// searchKnownIdentities matches the query against the UNION of the observed
// identities and the routed ones (ReachableIDs). The two sets answer
// different questions — "whose keys have I seen" and "whom can I reach" —
// and a freshly announced node lives in the second long before it reaches
// the first, which is exactly the row the search used to lose
// (docs/protocol/identity-lookup.md).
//
// `matched` is the node's answer for this query, not the whole observed
// set: the set itself used to travel in every status snapshot and be
// filtered here, which made the UI hold a copy of everything the node had
// ever met — including identities the node's own LRU had since dropped —
// and cost a full copy per discovery. The node is asked per query now
// (Window.identitySearchMatches), so what arrives here is already the
// matching side of that question, already capped. Everything else is
// unchanged, and deliberately: the routed set, the self and already-listed
// exclusions and the pasted-address candidate are UI-side facts the node
// has no opinion about.
//
// A full, valid 40-hex query absent from BOTH sets still yields a candidate
// row: absence from ReachableIDs does not prove absence of a route — a nil
// map means "state unknown", the snapshot has lawful staleness, and in the
// DHT era no full reachable set will exist at all. "No route" is only ever
// stated by the resolver's outcome, never by this filter.
func searchKnownIdentities(matched []domain.PeerIdentity, reachable map[domain.PeerIdentity]bool, recipients []domain.PeerIdentity, self domain.PeerIdentity, query string) []domain.PeerIdentity {
	query = strings.TrimSpace(strings.ToLower(query))
	if query == "" {
		return nil
	}

	alreadyListed := make(map[domain.PeerIdentity]struct{}, len(recipients))
	for _, recipient := range recipients {
		alreadyListed[recipient] = struct{}{}
	}

	results := make([]domain.PeerIdentity, 0, len(matched))
	seen := make(map[domain.PeerIdentity]struct{}, len(matched)+len(reachable))
	admit := func(raw string, id domain.PeerIdentity) {
		if raw == "" || id == self || id.IsZero() {
			return
		}
		if _, ok := seen[id]; ok {
			return
		}
		seen[id] = struct{}{}
		if _, ok := alreadyListed[id]; ok {
			return
		}
		if !strings.Contains(strings.ToLower(raw), query) {
			return
		}
		results = append(results, id)
	}
	for _, identity := range matched {
		admit(identity.String(), identity)
	}
	for id, hasRoute := range reachable {
		if hasRoute {
			admit(id.String(), id)
		}
	}

	// The candidate row: the user pasted a complete address nobody here has
	// heard of yet. It must be selectable — opening the chat is what starts
	// the key discovery.
	if candidate, err := domain.ParsePeerIdentity(query); err == nil && !candidate.IsZero() {
		admit(candidate.String(), candidate)
	}

	sort.Slice(results, func(i, j int) bool { return results[i].Compare(results[j]) < 0 })
	return results
}

func recipientsToChildren(values []domain.PeerIdentity, render func(layout.Context, domain.PeerIdentity) layout.Dimensions) []layout.FlexChild {
	children := make([]layout.FlexChild, 0, len(values))
	for _, value := range values {
		value := value
		children = append(children, layout.Rigid(func(gtx layout.Context) layout.Dimensions {
			return render(gtx, value)
		}))
	}
	return children
}

func shortFingerprint(value string) string {
	if len(value) <= 14 {
		return value
	}
	return value[:8] + "..." + value[len(value)-6:]
}

func joinOrNone(values []string) string {
	if len(values) == 0 {
		return ""
	}
	return strings.Join(values, ", ")
}

func fallback(value, alt string) string {
	if strings.TrimSpace(value) == "" {
		return alt
	}
	return value
}

// peerDisplayName returns the user-assigned alias for the identity,
// falling back to shortFingerprint when no alias is set.
func (w *Window) peerDisplayName(identity domain.PeerIdentity) string {
	if w.prefs != nil {
		if alias := w.prefs.Alias(identity); alias != "" {
			return alias
		}
	}
	return shortFingerprint(identity.String())
}

func (w *Window) t(key string, args ...any) string {
	return translate(w.language, key, args...)
}

// tCount renders a phrase whose wording depends on the number in it —
// "1 сообщение" but "2 сообщения" — by picking the catalogue entry for
// the count's plural form. See i18n_plural.go.
func (w *Window) tCount(key string, count int, args ...any) string {
	return translateCount(w.language, key, count, args...)
}

// peerOnline reports whether the peer with the given identity has at
// least one usable next-hop right now (direct session OR live route).
// Used to gate destructive UI actions (Delete, Download, Restart)
// that require the peer to be reachable on the wire — issuing them
// when the peer is offline would either fail immediately (RPC) or
// queue indefinitely (DM router retry budget).
//
// Source of truth is NodeStatus.ReachableIDs, which is rebuilt every
// status poll from the routing table. A nil ReachableIDs map means
// "unknown" (status not yet polled); we treat unknown as offline so
// the UI errs on the safe side.
func (w *Window) peerOnline(identity domain.PeerIdentity) bool {
	if w == nil || w.router == nil {
		return false
	}
	snap := w.router.Snapshot()
	if snap.NodeStatus.ReachableIDs == nil {
		return false
	}
	return snap.NodeStatus.ReachableIDs[identity]
}

// contextMenuDeleteEnabled reports whether the Delete item in the open
// message context menu is actionable. It is, whenever a menu is open:
// deleting always removes the local copy at once, and the peer-side half
// is scheduled rather than refused — an unreachable peer delays the
// request, it never blocks the user from destroying their own copy (see
// docs/dm-commands.md §"Scheduled deletion").
//
// False when no menu is open (msgContextMsg is nil), which is what keeps
// the row out of the focus ring in msgMenuItems, and false with no
// router: the click handler dereferences it, and a menu that offers an
// action nothing can carry out is worse than one that omits it.
func (w *Window) contextMenuDeleteEnabled() bool {
	return w != nil && w.msgContextMsg != nil && w.router != nil
}

// consoleToolbarButton describes the header's Console button. Active while the
// modal it opens is on screen, the same way a selected console tab is — that is
// what says which button the surface belongs to.
//
// Split out of the layout so the state can be asserted without a frame: it is
// the one remaining toolbar button in the application, and what makes it read
// as "open" is a property, not a pixel.
func (w *Window) consoleToolbarButton() ui.ToolbarButtonOpts {
	return ui.ToolbarButtonOpts{
		Label:    w.t("header.console"),
		Icon:     w.consoleIcon,
		IconSide: ui.IconLeading,
		Active:   w.consoleModalVisible(),
	}
}

func (w *Window) layoutConsoleButton(gtx layout.Context) layout.Dimensions {
	return w.kit().ToolbarButton(gtx, &w.consoleButton, w.consoleToolbarButton())
}

func (w *Window) layoutUpdateBadge(gtx layout.Context) layout.Dimensions {
	if !w.updateAvailable() {
		return layout.Dimensions{}
	}
	btn := w.kit().TextButton(&w.updateButton, w.t("header.update"), ui.ButtonNotice)
	return layout.Inset{Bottom: unit.Dp(6)}.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
		gtx.Constraints.Min.X = gtx.Constraints.Max.X
		return layout.E.Layout(gtx, btn.Layout)
	})
}

// Play uses only the peer signal. Other builds with an update destination
// can also learn about a new version from the optional GitHub check.
func (w *Window) updateAvailable() bool {
	return updatePageURL() != "" && (w.nodeUpdateAvailable() || w.releaseUpdateAvailable())
}

// nodeUpdateAvailable returns the node-computed update_available signal.
// The policy decision (which peers reported, how many, threshold) lives
// in the node layer — Desktop only renders the pre-computed result.
func (w *Window) nodeUpdateAvailable() bool {
	if w.snap.NodeStatus.AggregateStatus == nil {
		return false
	}
	return w.snap.NodeStatus.AggregateStatus.UpdateAvailable
}

// releaseUpdateAvailable returns the GitHub release check's signal: false
// unless the user consented AND a completed check found a newer release.
func (w *Window) releaseUpdateAvailable() bool {
	return githubReleaseChecks && w.releaseChecker != nil && w.releaseChecker.UpdateAvailable()
}

// openBrowser, openFile and revealFileInDir are platform-selected:
// exec-based implementations for desktop OSes live in open_default.go,
// the Android intent/stub implementations in open_android.go.

func (w *Window) languageButton(code string) *widget.Clickable {
	if w.languageOptions == nil {
		w.languageOptions = make(map[string]*widget.Clickable, len(supportedLanguages))
	}
	if btn, ok := w.languageOptions[code]; ok {
		return btn
	}

	btn := new(widget.Clickable)
	w.languageOptions[code] = btn
	return btn
}

func (w *Window) layoutIdentityPanelOverlay(gtx layout.Context) layout.Dimensions {
	if isMobile && w.waitingForKeyboardHide(gtx) {
		if w.identityPanelFocus.drive(gtx, nil, menuNavKeys{Tab: true}) {
			w.closeIdentityPanel()
		}
		return layout.Dimensions{}
	}
	if w.identityPanelFocus.drive(gtx, w.identityPanelItems(), menuNavKeys{Tab: true}) {
		w.closeIdentityPanel()
		return layout.Dimensions{}
	}
	title := "clients.my_identity"
	if !w.identityPanelPeer.IsZero() {
		title = "chat.contact"
	}
	// In landscape, stacking the ID below the QR can leave only one
	// physical pixel per module. Put it beside the code instead.
	sideBySide := gtx.Constraints.Max.Y < gtx.Dp(440) && gtx.Constraints.Max.X >= gtx.Dp(364)
	return w.kit().Modal(gtx, ui.Modal{
		Title:         w.t(title),
		CloseHint:     w.t("clients.close_identity"),
		Close:         &w.identityPanelClose,
		DismissTag:    &w.identityPanelDismissTag,
		Dismiss:       w.closeIdentityPanel,
		CornerRadius:  unit.Dp(ui.ModalIdentityRadiusDp),
		Sizing:        ui.ModalSizingContent,
		BackdropAlpha: 217, // 85% of 255.
		Content: func(gtx layout.Context) layout.Dimensions {
			return w.layoutIdentityPanelList(gtx, sideBySide)
		},
		Footer: func(gtx layout.Context) layout.Dimensions {
			return w.layoutIdentityPanelFooter(gtx, sideBySide)
		},
	})
}

func (w *Window) identityPanelItems() []event.Tag {
	if w.identityPanelContactLink == "" {
		return []event.Tag{&w.identityPanelClose, &w.copyIdentityButton}
	}
	return []event.Tag{&w.identityPanelClose, &w.copyIdentityButton, &w.shareContactButton}
}

func (w *Window) layoutIdentityPanelList(gtx layout.Context, sideBySide bool) layout.Dimensions {
	qrLimit := gtx.Constraints.Max.Y
	if sideBySide {
		qrLimit = min(qrLimit, gtx.Constraints.Max.X/2)
	}
	qr := func(gtx layout.Context) layout.Dimensions {
		gtx.Constraints.Max.Y = min(gtx.Constraints.Max.Y, qrLimit)
		gtx.Constraints.Min.Y = min(gtx.Constraints.Min.Y, gtx.Constraints.Max.Y)
		return w.layoutIdentityQR(gtx, unit.Dp(292))
	}
	return w.identityPanelList.Layout(gtx, 1, func(gtx layout.Context, _ int) layout.Dimensions {
		if sideBySide {
			return layout.Flex{Alignment: layout.Middle, Gap: gtx.Dp(12)}.Layout(gtx,
				layout.Flexed(1, func(gtx layout.Context) layout.Dimensions {
					if w.identityPanelPeer.IsZero() {
						return w.layoutIdentityPanelAddress(gtx)
					}
					return layout.Flex{Axis: layout.Vertical, Gap: gtx.Dp(6)}.Layout(gtx,
						layout.Rigid(w.layoutPeerIdentityPanelSummary),
						layout.Rigid(w.layoutIdentityPanelAddress),
					)
				}),
				layout.Rigid(qr),
			)
		}
		if w.identityPanelPeer.IsZero() {
			return layout.Center.Layout(gtx, qr)
		}
		gap := gtx.Dp(12)
		return layout.Flex{Axis: layout.Vertical, Gap: gap}.Layout(gtx,
			layout.Rigid(func(gtx layout.Context) layout.Dimensions {
				dims := w.layoutPeerIdentityPanelSummary(gtx)
				// Keep the full code visible. Very long aliases can scroll.
				minSide := 2 * w.identityPanelQRImage.Src.Size().X
				qrLimit = min(qrLimit, max(minSide, qrLimit-dims.Size.Y-gap))
				return dims
			}),
			layout.Rigid(func(gtx layout.Context) layout.Dimensions {
				return layout.Center.Layout(gtx, qr)
			}),
		)
	})
}

func (w *Window) layoutIdentityPanelAddress(gtx layout.Context) layout.Dimensions {
	hasLink := w.identityPanelContactLink != ""
	address := w.chatAddressLabel(w.t("chat.identity_label") + " " + w.identityPanelAddress().String())
	address.WrapPolicy = text.WrapGraphemes
	address.Alignment = text.Middle
	addressLabel := func(gtx layout.Context) layout.Dimensions {
		return address.Layout(leftToRight(gtx))
	}
	if !hasLink {
		return layout.Center.Layout(gtx, addressLabel)
	}
	return layout.Flex{Alignment: layout.Middle, Gap: gtx.Dp(unit.Dp(6))}.Layout(gtx,
		layout.Flexed(1, addressLabel),
		layout.Rigid(func(gtx layout.Context) layout.Dimensions {
			return w.kit().SquareIconButton(gtx, &w.copyIdentityButton, w.copyIcon, w.t("chat.copy_id"))
		}),
	)
}

func (w *Window) layoutIdentityPanelFooter(gtx layout.Context, sideBySide bool) layout.Dimensions {
	hasLink := w.identityPanelContactLink != ""
	return layout.Flex{Axis: layout.Vertical}.Layout(gtx,
		layout.Rigid(func(gtx layout.Context) layout.Dimensions {
			if sideBySide {
				return layout.Dimensions{}
			}
			return layout.Inset{Left: 16, Right: 16, Bottom: 14}.Layout(gtx, w.layoutIdentityPanelAddress)
		}),
		layout.Rigid(func(gtx layout.Context) layout.Dimensions {
			return w.kit().ModalActionFooter(gtx, func(gtx layout.Context) layout.Dimensions {
				return layout.Flex{Axis: layout.Vertical}.Layout(gtx,
					layout.Rigid(func(gtx layout.Context) layout.Dimensions {
						if hasLink {
							label := "chat.copy_contact_link"
							if w.identityPanelPeer.IsZero() {
								label = "clients.share_contact"
							}
							return w.kit().ModalActionButton(gtx, &w.shareContactButton, w.shareIcon, w.t(label), true)
						}
						return w.kit().ModalActionButton(gtx, &w.copyIdentityButton, w.copyIcon, w.t("chat.copy_id"), true)
					}),
					layout.Rigid(func(gtx layout.Context) layout.Dimensions {
						if w.identityPanelFeedback == "" {
							return layout.Dimensions{}
						}
						return layout.Inset{Top: 6}.Layout(gtx, material.Caption(w.theme, w.identityPanelFeedback).Layout)
					}),
				)
			})
		}),
	)
}

func (w *Window) layoutPeerIdentityPanelSummary(gtx layout.Context) layout.Dimensions {
	return layout.Flex{Axis: layout.Vertical, Gap: gtx.Dp(unit.Dp(6))}.Layout(gtx,
		layout.Rigid(func(gtx layout.Context) layout.Dimensions {
			name := w.prefs.Alias(w.identityPanelPeer)
			if name == "" {
				return layout.Dimensions{}
			}
			label := material.Body1(w.theme, name)
			return label.Layout(directedByContent(gtx, name))
		}),
		layout.Rigid(func(gtx layout.Context) layout.Dimensions {
			key := "chat.contact_id_only"
			fg := color.NRGBA{R: 183, G: 197, B: 213, A: 255}
			if w.identityPanelContactLink != "" {
				key = "chat.contact_key_verified"
				fg = color.NRGBA{R: 152, G: 220, B: 186, A: 255}
			}
			label := material.Caption(w.theme, w.t(key))
			label.Color = fg
			return label.Layout(gtx)
		}),
	)
}

// menuMinUsableDp is the smallest height in which drawing a context menu is
// worth anything: 8+8dp of inset around a Body2 line (~17dp) is 33dp, and the
// card adds a 1dp border plus a 6dp inset on each side, so 47dp shows exactly
// one actionable row and the card's List scrolls to the rest.
//
// Below it the menu is not drawn SMALLER — it is not drawn at all. Shrinking
// is what a menu measured against a floored inset does, and it does not help:
// the floor buys its room by claiming space the keyboard is standing on, so
// the one row it produces is mostly under the keyboard, which takes the touch.
//
// It is also what makes "measured against availH" a real bound rather than a
// hope. The card's chrome — 1dp border + 6dp inset on each side, 14dp — is
// FIXED: layout.Inset subtracts it from the constraint, floors that at 0 and
// then adds it back, so on a constraint below 14dp the card comes out TALLER
// than it was allowed and placeMenu's final y clamp goes negative and gives
// up. Refusing under 48dp keeps the scrolling List with 34dp to absorb, which
// is why menuAvailableHeight may return a degenerate number safely.
const menuMinUsableDp = 48

// menuAvailableHeight is the window height genuinely above the touch keyboard,
// used both to MEASURE a context menu (it becomes Constraints.Max.Y) and to
// place it. Context menus are separate Stacked layers that do NOT receive the
// main content's bottom keyboard inset, so the number has to describe the
// physically clear strip — exactly, including 0.
//
// keyboardInsetDp is the whole occlusion and reserves nothing for anyone, which
// is what makes it usable here: a number that had set some strip aside for the
// composer would be describing content the menu does not have, and a menu
// measured against it is drawn partly beneath the keyboard. Nothing here rounds
// the answer UP to keep the layout non-degenerate either — a degenerate answer
// is the truthful one, and menuOverlayRoom is the single place that decides
// what to do about it.
func (w *Window) menuAvailableHeight(gtx layout.Context) int {
	h := gtx.Constraints.Max.Y
	occ := gtx.Dp(keyboardInsetDp(gtx, &w.touchKbd))
	if occ <= 0 {
		return h
	}
	if occ > h {
		// The inset is already bounded by the window; this only absorbs the
		// dp→px rounding, and keeps the result from going negative.
		occ = h
	}
	return h - occ
}

// menuOverlayRoom reports the height a context-menu overlay may occupy and
// whether that is enough to draw one at all. When it is not, it asks for the
// keyboard to be taken away, so the room appears within a frame or two and the
// still-open menu draws itself then — see requestTouchKeyboardRoom for how
// that ask is throttled and what it cannot do. The caller must skip its card —
// but NOT its dismiss area — on a false, and must not close the menu: the menu
// is deferred, not cancelled.
func (w *Window) menuOverlayRoom(gtx layout.Context) (int, bool) {
	availH := w.menuAvailableHeight(gtx)
	if availH >= gtx.Dp(unit.Dp(menuMinUsableDp)) {
		w.menuKbdHideAskedGen = 0
		return availH, true
	}
	requestTouchKeyboardRoom(&w.touchKbd, &w.menuKbdHideAskedGen)
	return availH, false
}

// layoutContextMenuOverlay renders the right-click context menu for a recipient identity.
// It shows "Copy identity" and "Delete identity" options. Delete requires a confirmation step.
func (w *Window) layoutContextMenuOverlay(gtx layout.Context) layout.Dimensions {
	if w.reportConfirm != nil {
		// Keep the menu visible, but route all input to the confirmation.
		available := w.menuAvailableHeight(gtx)
		if available >= gtx.Dp(menuMinUsableDp) {
			w.drawPeerMenu(gtx.Disabled(), available, isMobile && w.peerMenuFocus.trigger == &w.chatProtectionButton)
		}
		return w.layoutReportConfirmation(gtx)
	}
	// Dismiss context menu on click outside.
	// We draw a full-screen transparent clickable area behind the menu.
	dismissArea := clip.Rect(image.Rectangle{Max: gtx.Constraints.Max}).Push(gtx.Ops)
	event.Op(gtx.Ops, &w.contextMenuPeer)
	dismissed := false
	for {
		ev, ok := gtx.Event(pointer.Filter{Target: &w.contextMenuPeer, Kinds: pointer.Press})
		if !ok {
			break
		}
		if _, ok := ev.(pointer.Event); ok {
			w.contextMenuPeer = domain.PeerIdentity{}
			w.showDeleteConfirm = false
			w.showClearChatConfirm = false
			w.showAliasEditor = false
			if w.window != nil {
				w.window.Invalidate()
			}
			dismissed = true
			break
		}
	}
	dismissArea.Pop()
	// Nothing below this line speaks for a menu that has just been dismissed:
	// menuOverlayRoom would ask the keyboard to get out of the way of an
	// overlay that no longer needs the room, drive would run the focus
	// contract of a closed menu, and the header would draw the zero peer this
	// handler has just stored. Returning is also what makes the restore
	// prompt: skipping the card leaves the items out of the frame, so Gio
	// drops their focus at Frame time and the invalidate above brings a frame
	// where restoreOnClose sees focus free — rather than one where it spends
	// its frame of grace and then waits for a frame nothing asked for.
	if dismissed {
		return layout.Dimensions{}
	}

	// Reset scroll to the top when this OPEN menu switches to/from a confirm or
	// alias sub-view (fresh opens are handled by the closed-reset in layout()).
	var mode uint8
	switch {
	case w.showDeleteConfirm:
		mode = 1
	case w.showClearChatConfirm:
		mode = 2
	case w.showAliasEditor:
		mode = 3
	}
	if mode != w.lastCtxMenuMode {
		w.ctxMenuList.Position = layout.Position{}
		w.lastCtxMenuMode = mode
	}

	availH, room := w.menuOverlayRoom(gtx)
	headerMenu := isMobile && w.peerMenuFocus.trigger == &w.chatProtectionButton
	if isMobile && w.waitForPeerMenu(gtx) {
		room = false
	}
	if !room {
		// Keep the dismiss area active while waiting for the initial PQ
		// view or for enough room above the keyboard.
		//
		// Escape must keep working here, or a keyboard user is stuck with a menu
		// they cannot see and cannot dismiss. Drive with no items: the keys are
		// still read, and first-item focus stays armed for the frame the room
		// comes back.
		if w.peerMenuFocus.drive(gtx, nil, menuNavKeys{Arrows: !w.showAliasEditor, Tab: true}) {
			w.escapePeerMenu()
		}
		return layout.Dimensions{}
	}

	// Keyboard/Narrator: claim focus for the menu, keep Tab inside it, and give
	// Escape a meaning. Deliberately here — after the room check, since a
	// deferred draw lays out no item to focus, and before the measure below,
	// whose disabled source would drop the FocusCmd. Arrow keys are left to the
	// alias editor's caret while it is on screen.
	if w.peerMenuFocus.drive(gtx, w.peerMenuItems(), menuNavKeys{Arrows: !w.showAliasEditor, Tab: true}) {
		w.escapePeerMenu()
		if w.contextMenuPeer.IsZero() {
			// Escape closed the menu outright; drawing a card for a peer that
			// is no longer selected would show one frame of an empty header.
			return layout.Dimensions{}
		}
		// Escape only stepped back out of a sub-view — draw the item list it
		// returned to, this frame, so the menu does not blink.
	}

	return w.drawPeerMenu(gtx, availH, headerMenu)
}

func (w *Window) drawPeerMenu(gtx layout.Context, availH int, headerMenu bool) layout.Dimensions {
	windowW := gtx.Constraints.Max.X
	menuWidth := min(windowW, gtx.Dp(220))
	if isMobile {
		menuWidth = msgOverlayWidth(gtx, gtx.Dp(316), windowW)
	}
	// Measure the menu, bounded to the usable height above the keyboard. The
	// card wraps its rows in a scrolling List, so when the content is taller
	// than availH it clamps to availH and scrolls (Delete / Clear chat, or an
	// alias editor's Save / Cancel, stay reachable) instead of squeezing the
	// bottom rows to nothing; when it fits, the List sizes to the content.
	measureGTX := gtx
	measureGTX.Constraints.Min.X = menuWidth
	measureGTX.Constraints.Max.X = menuWidth
	measureGTX.Constraints.Min.Y = 0
	top := 0
	if headerMenu {
		top = mobileHeaderMenuTop(gtx, availH)
	}
	measureGTX.Constraints.Max.Y = availH - top
	macro := op.Record(measureGTX.Ops)
	dims := w.contextMenuCard(measureGTX)
	menuCall := macro.Stop()

	// Now that the rows have been measured, scroll the one keyboard focus was
	// just placed on into view. Deliberately NOT by measuring a second time:
	// contextMenuCard drains the alias editor's events and every Clickable's,
	// and running it twice in one frame would consume them twice. The corrected
	// offset lands on the next frame instead, which has to be asked for — a
	// keyboard user waiting on it produces no input that would draw one. Same
	// reasoning, and the same call, as restoreOnClose.
	if w.ctxMenuScroll.into(&w.ctxMenuList, w.peerMenuFocus.want) {
		gtx.Execute(op.InvalidateCmd{})
	}

	x, y := placeMenu(w.contextMenuPos.X, w.contextMenuPos.Y, menuWidth, dims.Size.Y, windowW, availH)
	if isMobile {
		x, y = placeMsgOverlay(gtx, w.contextMenuPos, dims.Size, windowW, availH)
		if headerMenu {
			x, y = max(0, windowW-menuWidth-gtx.Dp(msgOverlayEdgeDp)), top
		}
	}

	stack := op.Offset(image.Pt(x, y)).Push(gtx.Ops)
	menuCall.Add(gtx.Ops)
	stack.Pop()

	return layout.Dimensions{}
}

func (w *Window) contextMenuCard(gtx layout.Context) layout.Dimensions {
	borderColor := color.NRGBA{R: 72, G: 85, B: 106, A: 255}
	bgColor := color.NRGBA{R: 28, G: 34, B: 44, A: 255}
	rr := gtx.Dp(unit.Dp(8))
	if isMobile {
		rr = gtx.Dp(21)
	}
	borderWidth := gtx.Dp(unit.Dp(1))

	// Measure content to know the total size. The rows go through a vertical
	// List as a single item so an overflowing menu scrolls within availH rather
	// than dropping its bottom rows (see ctxMenuList).
	macro := op.Record(gtx.Ops)
	dims := layout.UniformInset(unit.Dp(1)).Layout(gtx, func(gtx layout.Context) layout.Dimensions {
		return layout.UniformInset(unit.Dp(6)).Layout(gtx, func(gtx layout.Context) layout.Dimensions {
			// List.Layout hands its element an unbounded main axis so the
			// element can report its natural size, so the viewport height is
			// only knowable out here — see menuScroll.
			// Reset here rather than inside the element: a List whose
			// viewport has collapsed to nothing lays its element out zero
			// times, and last frame's spans must not outlive the frame that
			// took them.
			w.ctxMenuScroll.begin(gtx.Constraints.Max.Y)
			return w.ctxMenuList.Layout(gtx, 1, func(gtx layout.Context, _ int) layout.Dimensions {
				if w.showDeleteConfirm {
					return w.layoutDeleteConfirmMenu(gtx)
				}
				if w.showClearChatConfirm {
					return w.layoutClearChatConfirmMenu(gtx)
				}
				if w.showAliasEditor {
					return w.layoutAliasEditorMenu(gtx)
				}
				return w.layoutContextMenuItems(gtx)
			})
		})
	})
	contentCall := macro.Stop()

	bounds := image.Rectangle{Max: dims.Size}

	// Clip everything to the rounded rectangle so corners are clean.
	defer clip.UniformRRect(bounds, rr).Push(gtx.Ops).Pop()

	// 1. Border fill (covers the full rounded rect).
	paint.ColorOp{Color: borderColor}.Add(gtx.Ops)
	paint.PaintOp{}.Add(gtx.Ops)

	// 2. Background fill inset by border width.
	innerBounds := image.Rectangle{
		Min: image.Pt(borderWidth, borderWidth),
		Max: image.Pt(dims.Size.X-borderWidth, dims.Size.Y-borderWidth),
	}
	innerRR := rr - borderWidth
	if innerRR < 0 {
		innerRR = 0
	}
	defer clip.UniformRRect(innerBounds, innerRR).Push(gtx.Ops).Pop()
	paint.ColorOp{Color: bgColor}.Add(gtx.Ops)
	paint.PaintOp{}.Add(gtx.Ops)

	// 3. Replay content on top.
	contentCall.Add(gtx.Ops)

	return dims
}

func (w *Window) layoutContextMenuItems(gtx layout.Context) layout.Dimensions {
	aliasLabel := w.t("context.set_alias")
	if w.prefs != nil && w.prefs.Alias(w.contextMenuPeer) != "" {
		aliasLabel = w.t("context.edit_alias")
	}

	block := w.peerMenuBlockTag()
	beforeBlock := func(gtx layout.Context) layout.Dimensions {
		if !isMobile || block == nil {
			return layout.Dimensions{}
		}
		return w.contextMenuSeparator(gtx)
	}
	beforeDelete := layout.Spacer{Height: 2}.Layout
	deleteTint := color.NRGBA{R: 230, G: 90, B: 90, A: 255}
	if isMobile {
		beforeDelete = w.contextMenuSeparator
		deleteTint = color.NRGBA{R: 255, G: 112, B: 110, A: 255}
	}

	sc := &w.ctxMenuScroll
	return sc.flex(gtx,
		sc.row(w.peerMenuReportTag(), w.peerMenuHeader),
		sc.row(nil, w.contextMenuSeparator),
		sc.row(&w.ctxMenuAlias, func(gtx layout.Context) layout.Dimensions {
			return w.peerAction(gtx, &w.ctxMenuAlias, aliasLabel, contextMenuItemColor(), menuPencil)
		}),
		sc.row(nil, layout.Spacer{Height: unit.Dp(2)}.Layout),
		sc.row(&w.ctxMenuCopy, func(gtx layout.Context) layout.Dimensions {
			return w.peerAction(gtx, &w.ctxMenuCopy, w.t("context.copy_identity"), contextMenuItemColor(), menuCopy)
		}),
		// The protection items, each drawn and listed for focus under one
		// rule (peerMenuMarkTag, peerMenuReleaseTag).
		sc.row(w.peerMenuMarkTag(), w.peerMenuMarkItem),
		sc.row(w.peerMenuReleaseTag(), w.peerMenuReleaseItem),
		sc.row(nil, beforeBlock),
		sc.row(block, w.peerMenuBlockItem),
		sc.row(nil, beforeDelete),
		sc.row(&w.ctxMenuDelete, func(gtx layout.Context) layout.Dimensions {
			return w.peerAction(gtx, &w.ctxMenuDelete, w.t("context.delete_identity"), deleteTint, menuRemovePerson)
		}),
		sc.row(nil, layout.Spacer{Height: unit.Dp(2)}.Layout),
		sc.row(&w.ctxMenuClearChat, func(gtx layout.Context) layout.Dimensions {
			// "Delete chat for both sides" (bulk wipe both sides), never
			// dimmed: the local thread goes at once and the peer's
			// half is scheduled until they acknowledge it, so an
			// offline peer delays the request rather than blocking
			// the user from erasing their own history.
			return w.peerAction(gtx, &w.ctxMenuClearChat, w.t("context.clear_chat_both"), deleteTint, menuTrash)
		}),
	)
}

func (w *Window) contextMenuHeader(gtx layout.Context) layout.Dimensions {
	return w.contextMenuHeaderFrame(gtx, func(gtx layout.Context) layout.Dimensions {
		label := material.Caption(w.theme, w.peerDisplayName(w.contextMenuPeer))
		label.Color = contextMenuHeaderColor()
		if isMobile {
			label.TextSize = 17
			label.Font.Weight = font.SemiBold
			label.Color = contextMenuItemColor()
			label.MaxLines = 2
		}
		return label.Layout(gtx)
	})
}

// contextMenuHeaderColor is the text of a menu's header line: dimmer than
// the items, because it is read and never pressed.
func contextMenuHeaderColor() color.NRGBA {
	return color.NRGBA{R: 140, G: 155, B: 178, A: 255}
}

// contextMenuItemColor is the text of a menu's ordinary item, and of any
// line in a menu that is read as content rather than as an annotation.
func contextMenuItemColor() color.NRGBA {
	return color.NRGBA{R: 245, G: 247, B: 250, A: 255}
}

// contextMenuHeaderFrame is the inset every menu header line sits in, so the
// identity menu's name and the message menu's protection line align with
// each other and with the items below them.
// contextMenuHeaderSideDp is the header's inset from the card on either side.
// Named because the message menu's width is worked out from it too.
const contextMenuHeaderSideDp = 12

func (w *Window) contextMenuHeaderFrame(gtx layout.Context, content layout.Widget) layout.Dimensions {
	return layout.Inset{
		Left: unit.Dp(contextMenuHeaderSideDp), Right: unit.Dp(contextMenuHeaderSideDp),
		Top: unit.Dp(8), Bottom: unit.Dp(4),
	}.Layout(gtx, content)
}

func (w *Window) contextMenuSeparator(gtx layout.Context) layout.Dimensions {
	return layout.Inset{
		Left: unit.Dp(8), Right: unit.Dp(8),
		Top: unit.Dp(2), Bottom: unit.Dp(4),
	}.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
		height := gtx.Dp(unit.Dp(1))
		sz := image.Pt(gtx.Constraints.Max.X, height)
		defer clip.Rect(image.Rectangle{Max: sz}).Push(gtx.Ops).Pop()
		paint.ColorOp{Color: color.NRGBA{R: 55, G: 65, B: 82, A: 255}}.Add(gtx.Ops)
		paint.PaintOp{}.Add(gtx.Ops)
		return layout.Dimensions{Size: sz}
	})
}

func (w *Window) layoutDeleteConfirmMenu(gtx layout.Context) layout.Dimensions {
	sc := &w.ctxMenuScroll
	return sc.flex(gtx,
		sc.row(nil, func(gtx layout.Context) layout.Dimensions {
			return w.contextMenuHeader(gtx)
		}),
		sc.row(nil, func(gtx layout.Context) layout.Dimensions {
			return w.contextMenuSeparator(gtx)
		}),
		sc.row(nil, func(gtx layout.Context) layout.Dimensions {
			label := material.Caption(w.theme, w.t("context.delete_confirm"))
			label.Color = color.NRGBA{R: 230, G: 200, B: 140, A: 255}
			return layout.Inset{Left: unit.Dp(12), Right: unit.Dp(12), Top: unit.Dp(2), Bottom: unit.Dp(6)}.Layout(gtx, label.Layout)
		}),
		sc.row(&w.ctxMenuDeleteConfirm, func(gtx layout.Context) layout.Dimensions {
			return w.contextMenuItem(gtx, &w.ctxMenuDeleteConfirm, w.t("context.delete_yes"),
				color.NRGBA{R: 230, G: 90, B: 90, A: 255})
		}),
		sc.row(nil, layout.Spacer{Height: unit.Dp(2)}.Layout),
		sc.row(&w.ctxMenuDeleteCancel, func(gtx layout.Context) layout.Dimensions {
			return w.contextMenuItem(gtx, &w.ctxMenuDeleteCancel, w.t("context.delete_no"),
				contextMenuItemColor())
		}),
	)
}

// layoutClearChatConfirmMenu renders the confirmation step for the
// "Delete chat for both sides" sidebar action. Visual structure mirrors
// layoutDeleteConfirmMenu so the user reads the same shape for both
// destructive sidebar actions; the body text and button widgets are
// the only differences. Kept as a separate menu (rather than reusing
// layoutDeleteConfirmMenu with a parameterised label) so the
// confirm/cancel widget targets stay distinct — sharing widgets
// would let a stale click event from the per-identity delete path
// fire the wipe path on the next frame.
func (w *Window) layoutClearChatConfirmMenu(gtx layout.Context) layout.Dimensions {
	sc := &w.ctxMenuScroll
	return sc.flex(gtx,
		sc.row(nil, func(gtx layout.Context) layout.Dimensions {
			return w.contextMenuHeader(gtx)
		}),
		sc.row(nil, func(gtx layout.Context) layout.Dimensions {
			return w.contextMenuSeparator(gtx)
		}),
		sc.row(nil, func(gtx layout.Context) layout.Dimensions {
			label := material.Caption(w.theme, w.t("context.clear_chat_confirm"))
			label.Color = color.NRGBA{R: 230, G: 200, B: 140, A: 255}
			return layout.Inset{Left: unit.Dp(12), Right: unit.Dp(12), Top: unit.Dp(2), Bottom: unit.Dp(6)}.Layout(gtx, label.Layout)
		}),
		sc.row(&w.ctxMenuClearChatConfirm, func(gtx layout.Context) layout.Dimensions {
			return w.contextMenuItem(gtx, &w.ctxMenuClearChatConfirm, w.t("context.delete_yes"),
				color.NRGBA{R: 230, G: 90, B: 90, A: 255})
		}),
		sc.row(nil, layout.Spacer{Height: unit.Dp(2)}.Layout),
		sc.row(&w.ctxMenuClearChatCancel, func(gtx layout.Context) layout.Dimensions {
			return w.contextMenuItem(gtx, &w.ctxMenuClearChatCancel, w.t("context.delete_no"),
				contextMenuItemColor())
		}),
	)
}

// aliasEditorContext is the context the alias field is given events with and
// drawn in. An alias is a name somebody wrote, and a name carries its own
// direction — the reader's interface language has no say in it.
//
// It is a context of its own rather than the menu's, because the menu around
// the field is translated interface: its header, its save and its cancel read
// in the interface's language whatever the name in the field happens to be.
//
// Both callers need it. widget.Editor reads the locale out of the context it
// is handed EVENTS with, so the drain that turns Enter into a save and an
// arrow key into caret movement has to see the same direction the text is
// drawn in, or the field would be styled one way and steered the other.
func (w *Window) aliasEditorContext(gtx layout.Context) layout.Context {
	return directedByContent(gtx, w.aliasEditor.Text())
}

func (w *Window) layoutAliasEditorMenu(gtx layout.Context) layout.Dimensions {
	// Handle Enter key as save shortcut.
	for {
		ev, ok := w.aliasEditor.Update(w.aliasEditorContext(gtx))
		if !ok {
			break
		}
		if submit, ok := ev.(widget.SubmitEvent); ok {
			alias := strings.TrimSpace(submit.Text)
			if w.prefs != nil {
				w.prefs.SetAlias(w.contextMenuPeer, alias)
				_ = w.prefs.Save()
			}
			w.contextMenuPeer = domain.PeerIdentity{}
			w.showAliasEditor = false
			if w.window != nil {
				w.window.Invalidate()
			}
			return layout.Dimensions{}
		}
	}

	sc := &w.ctxMenuScroll
	return sc.flex(gtx,
		sc.row(nil, func(gtx layout.Context) layout.Dimensions {
			return w.contextMenuHeader(gtx)
		}),
		sc.row(nil, func(gtx layout.Context) layout.Dimensions {
			return w.contextMenuSeparator(gtx)
		}),
		sc.row(&w.aliasEditor, func(gtx layout.Context) layout.Dimensions {
			return layout.Inset{
				Left: unit.Dp(12), Right: unit.Dp(12),
				Top: unit.Dp(4), Bottom: unit.Dp(6),
			}.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
				ed := material.Editor(w.theme, &w.aliasEditor, w.t("context.alias_placeholder"))
				ed.Color = color.NRGBA{R: 245, G: 247, B: 250, A: 255}
				ed.HintColor = color.NRGBA{R: 120, G: 135, B: 158, A: 255}
				// The field, and only the field, reads in the alias's own
				// direction — see aliasEditorContext.
				gtx = w.aliasEditorContext(gtx)
				gtx.Constraints.Min.X = gtx.Dp(unit.Dp(160))
				return editorTouchKeyboardArea(gtx, &w.touchKbdTags[2], &w.touchKbd, ed.Layout)
			})
		}),
		sc.row(&w.ctxMenuAliasSave, func(gtx layout.Context) layout.Dimensions {
			return w.contextMenuItem(gtx, &w.ctxMenuAliasSave, w.t("context.alias_save"),
				color.NRGBA{R: 130, G: 200, B: 130, A: 255})
		}),
		sc.row(nil, layout.Spacer{Height: unit.Dp(2)}.Layout),
		sc.row(&w.ctxMenuAliasCancel, func(gtx layout.Context) layout.Dimensions {
			return w.contextMenuItem(gtx, &w.ctxMenuAliasCancel, w.t("context.alias_cancel"),
				contextMenuItemColor())
		}),
	)
}

func (w *Window) contextMenuItem(gtx layout.Context, btn *widget.Clickable, label string, fg color.NRGBA) layout.Dimensions {
	return w.contextMenuItemWithIcon(gtx, btn, label, fg, nil)
}

func (w *Window) contextMenuItemWithIcon(gtx layout.Context, btn *widget.Clickable, label string, fg color.NRGBA, icon layout.Widget) layout.Dimensions {
	hoverBg := color.NRGBA{R: 42, G: 52, B: 68, A: 255}

	return material.Clickable(gtx, btn, func(gtx layout.Context) layout.Dimensions {
		if btn.Hovered() {
			ui.Fill(gtx, hoverBg)
		}
		return w.menuRowContent(gtx, label, fg, icon)
	})
}

// contextMenuItemDisabled renders a context-menu entry as a
// neutral-gray label with no Clickable wrapping — no hover ripple,
// no item-selected highlight, no event consumption.
//
// Earlier iterations passed the active-item colour through and dimmed
// it (the idea being that a faint-red Delete entry would read as
// "this is the Delete row, just disabled"). User feedback was that
// faint red still looks active, especially against the menu's dark
// background — gray reads more decisively as "this option is not
// available right now".
//
// Why this and not contextMenuItem with a dimmed colour: the
// material.Clickable wrapping in contextMenuItem still draws a
// hover background and consumes pointer events even with reduced
// label alpha — so the user sees a hover ripple on what should be
// an unactionable item. The static path here drops the wrapping
// entirely, leaving just an inset Body2 label with no event
// handling. The dims, padding, and shape match contextMenuItem's
// so the menu doesn't reflow when an item flips between enabled
// and disabled.
func (w *Window) contextMenuItemDisabled(gtx layout.Context, label string) layout.Dimensions {
	fg := color.NRGBA{R: 130, G: 130, B: 130, A: 255}
	return w.menuRowContent(gtx, label, fg, nil)
}

// languageOptionRows builds the language choices. The em dash between code and
// name is the design's (screen 7e), not a hyphen.
//
// They are rows of the shared popup component rather than a shape of their own.
// The lookup they fill moved from the window header to the console's Settings
// tab, and what a chosen row LOOKS like should not depend on where the lookup
// that holds it happens to hang.
func (w *Window) languageOptionRows() []ui.MenuPopupItem {
	current := normalizeLanguage(w.language)
	items := make([]ui.MenuPopupItem, 0, len(supportedLanguages))
	for _, option := range supportedLanguages {
		items = append(items, ui.MenuPopupItem{
			Label:    option.Label + " — " + localizedLanguageName(option.Code),
			Button:   w.languageButton(option.Code),
			Selected: option.Code == current,
		})
	}
	return items
}

// currentLanguageRowLabel names the language in use, in the same "EN — English"
// form the rows use, so the closed lookup and the row it stands for read alike.
func (w *Window) currentLanguageRowLabel() string {
	current := normalizeLanguage(w.language)
	for _, option := range supportedLanguages {
		if option.Code == current {
			return option.Label + " — " + localizedLanguageName(option.Code)
		}
	}
	return supportedLanguages[0].Label + " — " + localizedLanguageName(supportedLanguages[0].Code)
}

// handleLanguageSelection drains the language rows' clicks and reports whether
// one was picked. It runs from the console's own handler rather than from
// inside the row builder, so that choosing a language is not a side effect of
// drawing one — the component lays rows out and nothing else.
//
// The bool is what closes the lookup: picking from a menu is the menu's job
// done, and only the caller knows which menu these rows were in.
func (w *Window) handleLanguageSelection(gtx layout.Context) bool {
	picked := false
	for _, option := range supportedLanguages {
		for w.languageButton(option.Code).Clicked(gtx) {
			w.selectLanguage(option.Code)
			picked = true
		}
	}
	return picked
}

func (w *Window) selectLanguage(code string) {
	w.language = normalizeLanguage(code)
	if w.prefs != nil {
		w.prefs.Language = w.language
		_ = w.prefs.Save()
	}
	w.applyBackgroundNetwork()
	w.invalidate()
}

func layoutPanel(gtx layout.Context, inset layout.Inset, cornerRadius unit.Dp, body layout.Widget) layout.Dimensions {
	// Paint the measured height instead of the maximum offered height.
	macro := op.Record(gtx.Ops)
	dims := inset.Layout(gtx, body)
	contentOps := macro.Stop()

	// Draw the background sized to the actual content (or Max.Y for
	// Flexed cards like the chat area that should fill available space).
	bgHeight := dims.Size.Y
	if gtx.Constraints.Min.Y > bgHeight {
		bgHeight = gtx.Constraints.Min.Y
	}
	width := gtx.Constraints.Max.X
	radius := min(gtx.Dp(cornerRadius), width/2, bgHeight/2)
	outline := clip.UniformRRect(image.Rect(0, 0, width, bgHeight), radius)
	bgStack := outline.Push(gtx.Ops)
	paint.ColorOp{Color: ui.PanelFill()}.Add(gtx.Ops)
	paint.PaintOp{}.Add(gtx.Ops)

	if radius > 0 {
		defer bgStack.Pop()
	} else {
		bgStack.Pop()
	}
	contentOps.Add(gtx.Ops)
	return dims
}

// handleMsgContextMenuActions processes clicks on the message context menu items.
func (w *Window) handleMsgContextMenuActions(gtx layout.Context) {
	if w.msgContextMsg == nil {
		return
	}

	// Note: the reply click is handled earlier in the frame by
	// handleReplyContextClicks (before handlePendingActions) so replyRev is
	// bumped before any same-frame send completion checks it.

	if w.msgCtxCopy.Clicked(gtx) {
		gtx.Execute(clipboard.WriteCmd{
			Type: "text/plain",
			Data: io.NopCloser(strings.NewReader(w.msgContextMsg.Body)),
		})
		w.router.SetSendStatus(w.t("status.message_copied"))
		w.msgContextMsg = nil
		if w.window != nil {
			w.window.Invalidate()
		}
		return
	}

	if w.msgCtxDelete.Clicked(gtx) {
		// Determine the conversation peer relative to this user. For an
		// outgoing message Sender == self, so peer = Recipient. For an
		// incoming message Sender != self, so peer = Sender. Either way
		// the peer is the "other party" we will tell to mirror the
		// deletion (the recipient may reject if the message Flag does
		// not authorize them — that's the wire-side concern, not ours).
		msg := *w.msgContextMsg
		peer := conversationPeer(msg, w.router.MyAddress())

		targetID := messageRef(msg)

		w.msgContextMsg = nil

		w.dispatchMessageDeleteAsync(peer, targetID)

		if w.window != nil {
			w.window.Invalidate()
		}
		return
	}
}

// handleMessageDeleteOutcome is the ebus subscriber invoked when an
// in-flight message_delete reaches a terminal state. The synchronous
// SendMessageDelete return cannot tell us whether the peer accepted,
// rejected, or never replied — this callback is the only place where
// the UI learns the wire-side outcome.
//
// Status messages are intentionally short and non-modal: they go
// through the same status bar the chat send path uses, so they get
// replaced naturally when the next user action takes place.
// handleIdentityResolutionState surfaces the actionable identity-lookup
// states in the status line (§4.9): the interactive timeout with its
// corsa:-link hint, success, exhaustion without keys, the no-route flag and
// an authoritative DM opt-out. Runs on the subscriber goroutine — it only
// touches the thread-safe router surface.
func (w *Window) handleIdentityResolutionState(state ebus.IdentityResolutionState) {
	if w.router == nil {
		return
	}
	var outcome string
	switch {
	case state.DMAvailable == domain.DMAvailabilityNo:
		outcome = "dm_disabled"
	case state.Lifecycle == domain.IdentityResolutionSucceeded:
		outcome = "succeeded"
	case state.Lifecycle == domain.IdentityResolutionExhausted && !state.Usable:
		outcome = "exhausted"
	case state.InteractiveTimeout && !state.Usable && !state.Lifecycle.Terminal():
		outcome = "timeout"
	case state.NoRoute && !state.Usable && !state.Lifecycle.Terminal():
		outcome = "no_route"
	default:
		return
	}
	w.router.SetPeerSendStatus(state.Target, w.t("status.lookup_active_"+outcome), w.t("status.identity_lookup_"+outcome, shortFingerprint(state.Target.String())))
	if w.window != nil {
		w.window.Invalidate()
	}
}

func (w *Window) handleMessageDeleteOutcome(outcome ebus.MessageDeleteOutcome) {
	if w.router == nil {
		return
	}
	w.router.SetSendStatus(w.messageDeleteOutcomeCaption(outcome))
	if w.window != nil {
		w.window.Invalidate()
	}
}

// messageDeleteOutcomeCaption is the wording for a finished deletion.
//
// The route is consulted before the status because "deleted" alone does
// not tell the two immediate outcomes apart: a recalled message never
// left this node and the peer never saw it, while a local one was ours
// to remove all along. Outcomes that arrive later (a peer ack, an
// expired intent) carry no route and read by status.
func (w *Window) messageDeleteOutcomeCaption(outcome ebus.MessageDeleteOutcome) string {
	switch {
	case outcome.Abandoned:
		return w.t("status.message_delete_abandoned")
	case outcome.Route == domain.MessageDeleteRouteRecalled:
		return w.t("status.message_delete_recalled")
	case outcome.Status == domain.MessageDeleteStatusDeleted:
		return w.t("status.message_deleted")
	case outcome.Status == domain.MessageDeleteStatusNotFound:
		// Idempotent success: the peer never had the message or had
		// already deleted it on a previous attempt.
		return w.t("status.message_deleted")
	case outcome.Status == domain.MessageDeleteStatusDenied:
		return w.t("status.message_delete_denied")
	case outcome.Status == domain.MessageDeleteStatusImmutable:
		return w.t("status.message_delete_immutable")
	default:
		// Unknown wire-level status — fall back to a neutral abandoned
		// message rather than silently lying that delivery succeeded.
		return w.t("status.message_delete_abandoned")
	}
}

// dispatchConversationDeleteAsync reserves the wipe slot
// synchronously (raising the outgoing barrier before this function
// returns) and runs the chatlog snapshot + initial wire dispatch on
// a background goroutine. Mirrors dispatchMessageDeleteAsync above.
//
// Why two phases: dispatching the whole flow on the goroutine
// leaves a scheduling gap between confirm-click and reservation. A
// fast Enter / click during that gap can pass through SendMessageAsync's
// barrier check and land in chatlog just after the wipe read it,
// surviving a wipe the user believes erased the thread. Calling
// BeginConversationDelete on the UI thread closes that window: by
// the time we return to the event loop, IsConversationDeletePending
// = true and SendMessageAsync / SendFileAnnounce return
// ErrConversationDeleteInflight for this peer.
// CompleteConversationDelete then runs the wipe and the dispatch on
// the goroutine without re-opening the gap.
//
// Ordering: the local thread is erased by Complete itself, before it
// returns. The caption this goroutine writes therefore describes only
// what the PEER still owes — being asked now, or scheduled until they
// are reachable — and the terminal outcome (applied / abandoned /
// local cleanup failed) arrives asynchronously through
// TopicConversationDeleteCompleted.
func (w *Window) dispatchConversationDeleteAsync(peer domain.PeerIdentity) {
	if w.router == nil {
		return
	}
	requestID, err := w.router.BeginConversationDelete(peer)
	if err != nil {
		w.router.SetSendStatus(w.t("status.clear_chat_failed", err.Error()))
		return
	}
	if requestID == "" {
		// Duplicate click — a wipe is already in flight for this
		// peer. The existing request continues; nothing to do.
		return
	}
	w.router.SetSendStatus(w.t("status.clear_chat_dispatching"))
	if !w.beginUIOp() {
		return
	}
	go func(peer domain.PeerIdentity, requestID domain.ConversationDeleteRequestID) {
		defer w.endUIOp()
		// No timeout of our own: the wipe bounds each of its three steps
		// separately (drain, transaction, compensation) and a deadline
		// here would only be the smaller of two clocks, hiding which one
		// actually applies. What this context DOES carry is shutdown —
		// the wipe is one of the cancellable UI operations uiStop exists
		// for, and without it the app would stop waiting after
		// drainUIOps' timeout while the wipe kept running.
		ctx, cancel := w.uiOpContext()
		defer cancel()
		err := w.router.CompleteConversationDelete(ctx, peer, requestID)
		if err == nil {
			// The outcome subscriber writes the real status the
			// moment the wipe commits, and it knows the count this
			// goroutine does not. Nothing to say here — clearing
			// the "dispatching…" line is the subscriber's job, and
			// overwriting it would only race it.
			return
		}
		// Reservation lost between Begin and Complete — typically
		// because the goroutine startup gap exceeded the TTL and
		// the reaper already dropped the entry (and published the
		// Abandoned outcome that handleConversationDeleteOutcome
		// has already turned into a "abandoned" status string).
		// No wire command went out under this requestID, so we
		// must NOT advertise "dispatched"; we also avoid a
		// generic "wipe failed" overlay, since the Abandoned
		// status is already the correct user-facing message.
		if errors.Is(err, service.ErrConversationDeleteReservationLost) {
			return
		}
		w.router.SetSendStatus(w.t("status.clear_chat_failed", err.Error()))
	}(peer, requestID)
}

// handleMessageSendFailed localises the one send refusal whose meaning
// the user can act on: a DEFERRED store, where the node declined to
// decide whether it may keep the message — the refusals of deleted ids
// are unreadable, so nothing goes into this conversation, sends included.
// The composer already has the text back; the only thing left to say is
// that trying again shortly is worth it.
//
// Every other failure keeps the service's line: it names the underlying
// error, which is what a diagnosis needs, and translating an arbitrary
// error string would say no more than the English one does.
// sendFailureCaptions are the asynchronous send failures that are a
// waiting state rather than a failure, each with the sentence that says
// what the message waits for. Anything else keeps the router's line.
var sendFailureCaptions = []struct {
	err error
	key string
}{
	{err: protocol.ErrStoreDeferred, key: "status.send_deferred"},
}

func (w *Window) handleMessageSendFailed(result ebus.MessageSendFailedResult) {
	if w.router == nil {
		return
	}
	for _, caption := range sendFailureCaptions {
		if !errors.Is(result.Err, caption.err) {
			continue
		}
		w.router.SetSendStatus(w.t(caption.key))
		if w.window != nil {
			w.window.Invalidate()
		}
		return
	}
}

// handleConversationDeleteOutcome is the ebus subscriber invoked when
// a wipe finishes locally. Counterpart
// of handleMessageDeleteOutcome for the bulk wipe-the-thread variant.
//
// Every outcome here describes the PEER's side: the local thread went
// at click time. "Abandoned" therefore means their copy may remain,
// and LocalCleanupFailed is the one outcome about THIS disk — it is
// published at click time when the wipe transaction rolled back and
// nothing changed on either side, so it is checked first and
// independently of any status.
func (w *Window) handleConversationDeleteOutcome(outcome ebus.ConversationDeleteOutcome) {
	if w.router == nil {
		return
	}
	w.router.SetSendStatus(w.conversationDeleteOutcomeCaption(outcome))
	if w.window != nil {
		w.window.Invalidate()
	}
}

// conversationDeleteOutcomeCaption is the wording for a wipe, at each of the
// two moments it has: the click, when this side is finished, and the peer's
// answer, when the other side is.
//
// The click-time wording says the deletion at the peer is scheduled rather
// than counting messages: there is nothing to count, and nothing to decide —
// the peer carries the request out, it is not asked to consent. The lasting
// feedback is the conversation header's pending line, which stands until the
// peer confirms, because the request is never given up on.
func (w *Window) conversationDeleteOutcomeCaption(outcome ebus.ConversationDeleteOutcome) string {
	switch {
	case outcome.LocalCleanupFailed:
		// No request either: the transaction rolled back, so nothing was
		// removed here and no peer was ever asked.
		return w.t("status.clear_chat_local_cleanup_failed")
	case outcome.Settled:
		return w.t("status.clear_chat_confirmed")
	case outcome.Requested:
		return w.t("status.clear_chat_scheduled")
	default:
		return w.t("status.clear_chat_empty")
	}
}

// handleReplyContextClicks processes the user's reply set (from the message
// context menu) and reply cancel clicks. It is invoked early in layout(),
// before handlePendingActions, so a reply change bumps replyRev before a
// same-frame send completion reads it — otherwise the completion could clear
// text the user is re-targeting to a different reply.
func (w *Window) handleReplyContextClicks(gtx layout.Context) {
	if w.msgContextMsg != nil && w.msgCtxReply.Clicked(gtx) && w.replyTag() != nil {
		msgCopy := *w.msgContextMsg
		w.setReplyContext(&msgCopy)
		w.msgContextMsg = nil
		w.touchKbd.noteExplicitEditorFocus()
		gtx.Execute(key.FocusCmd{Tag: &w.messageEditor})
		if pointerClickedThisFrame(&w.msgCtxReply, gtx) && w.touchDrivenInput(gtx) {
			// Reply item TAPPED (not Return/Space): raise the keyboard for the
			// composer.
			showTouchKeyboard(&w.touchKbd)
		}
		if w.window != nil {
			w.window.Invalidate()
		}
	}
	if w.replyToMsg != nil {
		for w.replyCancelButton.Clicked(gtx) {
			w.setReplyContext(nil)
			if w.window != nil {
				w.window.Invalidate()
			}
		}
	}
}

// msgOverlayEdgeDp is how far the message overlay's surfaces stay from the
// window edges. It is the design's phone inset, and it is used TWICE — to work
// out how many quick reactions fit across the window, and to place what that
// produced. Reserving it in one place and ignoring it in the other made the
// reservation a fiction: placeMenu clamps into [0, windowW-blockW], so a menu
// opened near an edge put the pill flush against it.
const msgOverlayEdgeDp = 8

// msgMenuWidthDp is the least the message menu card asks for; its protection
// block may ask for more (msgMenuWantWidthPx). It is a want, not a promise:
// msgOverlayWidth cuts it down on a window that cannot hold it.
const msgMenuWidthDp = 180

// The menu card's own chrome. These are the figures menuMinUsableDp reasons
// about on the other axis, named here so the card and the widths derived from
// it cannot drift apart.
const (
	msgMenuCardBorderDp = 1
	msgMenuCardPadDp    = 6
)

// msgMenuCardChromePx is what the card puts either side of its rows, summed in
// PIXELS from the terms the card itself draws — not by converting their total.
//
// The two differ, and the difference is the whole bug this replaced: at 1.5
// px/dp the card's own 2×Dp(1) + 2×Dp(6) is 22px while Dp(14) is 21, so a gate
// asking for "more than 14dp" admitted a window that left the card's content
// exactly nothing. emojiPickerChromeHeight names the same rule on the other
// axis; this is that rule applied here.
func msgMenuCardChromePx(gtx layout.Context) int {
	return 2*gtx.Dp(unit.Dp(msgMenuCardBorderDp)) + 2*gtx.Dp(unit.Dp(msgMenuCardPadDp))
}

// msgOverlayFitsWidth reports whether the window is wide enough to draw
// anything in this overlay at all.
//
// The floor is the menu card's own chrome, and it is not a taste judgement:
// layout.Inset subtracts its inset, floors the result at zero and adds it back,
// so a card given less than its chrome comes out WIDER than it was allowed —
// the same trap menuMinUsableDp names for the height. Below that the surfaces
// were still "open" at a size of zero: nothing was drawn, yet the chat stayed
// dimmed behind a menu that was not there and the focus ring went on listing
// widgets no frame mentioned.
func msgOverlayFitsWidth(gtx layout.Context, windowW int) bool {
	return msgOverlayRoom(gtx, windowW) > msgMenuCardChromePx(gtx)
}

// msgOverlayScrim is how the backdrop looks while the overlay is in a given
// state. It tints only when there is a surface to tint BEHIND: the backdrop's
// other job — swallowing the press that dismisses — is wanted either way, but a
// deferred draw put a 40% wash over the whole chat with no menu on it, which
// reads as an application that has hung rather than one waiting for room.
func msgOverlayScrim(drawn bool) ui.MenuPopupScrim {
	if drawn {
		return ui.MenuPopupScrimDim
	}
	return ui.MenuPopupScrimNone
}

// msgOverlayRoom is how wide a surface in this overlay may be: the window less
// both edges, never negative.
func msgOverlayRoom(gtx layout.Context, windowW int) int {
	return max(0, windowW-2*gtx.Dp(unit.Dp(msgOverlayEdgeDp)))
}

// msgOverlayWidth is that room, or the width the surface wanted if it is
// smaller.
//
// Every surface in this overlay goes through it, and the menu card was the one
// that did not: the pill and the panel were made to fit the window while the
// card kept a flat 180dp, so on a narrow window the two surfaces it is placed
// with stayed inside and the card ran off the edge under them.
func msgOverlayWidth(gtx layout.Context, want, windowW int) int {
	return min(want, msgOverlayRoom(gtx, windowW))
}

// placeMsgOverlay is placeMenu plus that edge. The horizontal clamp is the only
// part that changes: the vertical one is already governed by availH, which is
// the room above the on-screen keyboard rather than the window.
//
// A surface too wide for the window less both edges gets the left edge and
// overhangs the right, which is the same answer placeMenu gives and is only
// reachable when the caller has ignored the width budget.
func placeMsgOverlay(gtx layout.Context, anchor image.Point, size image.Point, windowW, availH int) (int, int) {
	x, y := placeMenu(anchor.X, anchor.Y, size.X, size.Y, windowW, availH)
	edge := gtx.Dp(unit.Dp(msgOverlayEdgeDp))
	return min(max(x, edge), max(edge, windowW-size.X-edge)), y
}

// msgReactionRowGapDp is the air between the reaction pill and the menu card
// under it. Small enough that the two read as one surface opened by one
// gesture, wide enough that a 40dp slot is not mistaken for a menu row.
const msgReactionRowGapDp = 6

// layoutMsgContextMenuOverlay renders what a right-click on a chat message
// opens: the reaction pill (screens 3e/3f) with the menu card under it, or —
// once "more" has been pressed — the full emoji panel in its place (screen 3h).
//
// The two surfaces are ONE overlay because they are one open state. A pill with
// its own dismissal, its own focus ring and its own backdrop would be a second
// thing to close, and the first stray press that closed one but not the other
// would leave a menu floating over a chat with nothing under it.
func (w *Window) layoutMsgContextMenuOverlay(gtx layout.Context) layout.Dimensions {
	// Decided before the backdrop is drawn, because it decides how the backdrop
	// LOOKS: a wash over a chat with no menu on it is worse than no wash.
	windowW := gtx.Constraints.Max.X
	availH, room := w.menuOverlayRoom(gtx)
	drawn := room && msgOverlayFitsWidth(gtx, windowW)

	// The backdrop swallows every press, whether or not that press dismisses
	// anything — a click aimed at empty space must not also select the contact
	// underneath — and it does so even while nothing is drawn, so a press is
	// still the way out of a deferred overlay.
	dismissed := false
	w.kit().MenuPopupBackdrop(gtx, w.msgContextMsg, msgOverlayScrim(drawn), func() {
		if dismissed {
			return
		}
		dismissed = true
		w.msgContextMsg = nil
		if w.window != nil {
			w.window.Invalidate()
		}
	})
	if dismissed {
		return layout.Dimensions{}
	}

	if !drawn {
		// See the recipient menu: deferred until the keyboard frees the room,
		// with Escape kept alive throughout. A window too NARROW takes the same
		// path — nothing is drawn either way, and a resize can free the room the
		// way the keyboard coming down does.
		//
		// The presses of the LAST frame are still read here. The overlay can be
		// on screen when a slot is pressed and gone by the frame that reads the
		// release — the keyboard comes up, the window shrinks — and a press
		// nobody asks about is discarded at Frame time rather than postponed,
		// which loses the tap the user actually made.
		w.handleReactionRowActions(gtx)
		// The empty item list is what keeps the ring honest: it lists nothing
		// while nothing is drawn, so no focus is claimed for a widget that is
		// not in the frame.
		if w.msgMenuFocus.drive(gtx, nil, w.msgMenuNavKeys()) {
			w.escapeMsgMenu()
			w.dropReactionClicks(gtx)
		}
		return layout.Dimensions{}
	}

	// Whether the pill is drawn at all is decided BEFORE the focus ring is
	// built, because the ring lists it. A ring holding an item the frame never
	// draws is worse than a shorter ring: Gio drops the focus of any tag the
	// frame did not mention, so the next frame would pull it back to the same
	// invisible slot, every frame, for as long as the menu is open.
	if w.reactionPickerOpen() && w.reactionPickerSize(gtx, availH) == (image.Point{}) {
		// No room for the panel. It steps back to the pill rather than staying
		// open and invisible: an open surface that is never drawn owns the
		// focus ring and swallows Escape while showing the user nothing.
		w.closeReactionPicker()
	}
	w.reactionRow.quick = w.quickReactionsFor(gtx, windowW)
	w.reactionRow.shown = !w.client.UserBlocks().Contains(w.snap.ActivePeer) && w.reactionRowFits(gtx, availH)

	// Focus contract, as for the identity menu above. Escape always closes the
	// whole overlay except while the emoji panel is up, where it steps back to
	// the pill — the same "one step out of a sub-view" rule the identity menu
	// applies to its confirmations.
	if w.msgMenuFocus.drive(gtx, w.msgMenuItems(), w.msgMenuNavKeys()) {
		w.escapeMsgMenu()
		w.dropReactionClicks(gtx)
		return layout.Dimensions{}
	}

	// Whatever the ring just focused has to be brought on screen by the layout
	// below; see ui.EmojiPickerState.RevealTag.
	w.reactionRow.panel.RevealTag(w.msgMenuFocus.want)
	w.handleReactionRowActions(gtx)
	if w.msgContextMsg == nil {
		// A reaction was chosen and closed the overlay mid-frame.
		return layout.Dimensions{}
	}

	if w.reactionPickerOpen() {
		w.placeReactionPicker(gtx, windowW, availH)
		return layout.Dimensions{}
	}
	w.placeReactionRowAndMenu(gtx, windowW, availH)
	return layout.Dimensions{}
}

// reactionRowFits reports whether the pill is worth drawing at all this frame:
// whether the window is wide enough to hold even one quick choice beside the
// "more" button, and whether the pill and the menu can BOTH have room in the
// height available.
//
// The menu comes first when they cannot fit vertically. Reply, Copy and Delete
// are the only way to act on a message; the pill is a shortcut to a reaction
// that the menu can reach anyway. Splitting the little room there is would leave
// the menu at one clipped row AND the pill at nothing — worse than either alone.
//
// The width is checked for a different reason: nothing clips the pill to the
// window. It is drawn at its own size and placed by an anchor, so a pill wider
// than the screen simply hangs off the right edge — which is what a fixed
// seven-slot row did on a 320dp phone, taking the "more" button with it while
// the focus ring went on offering it. quickReactionsFor drops slots until the
// row fits; this is the floor below which there is nothing left to drop.
func (w *Window) reactionRowFits(gtx layout.Context, availH int) bool {
	if len(w.reactionRow.quick) == 0 {
		return false
	}
	block := w.reactionRowSize(gtx).Y + gtx.Dp(unit.Dp(msgReactionRowGapDp))
	return availH-block >= gtx.Dp(unit.Dp(menuMinUsableDp))
}

// msgMenuNavKeys is which navigation keys the message overlay's focus ring may
// take. The arrows go back to the caret whenever the emoji panel is up: its
// first item is a text field, and a ring that stole Up and Down from it would
// make the search box unusable. The identity menu does the same for its alias
// editor.
func (w *Window) msgMenuNavKeys() menuNavKeys {
	return menuNavKeys{Arrows: !w.reactionPickerOpen(), Tab: true}
}

// placeReactionRowAndMenu draws the pill and the menu card as one block: the
// block is anchored where the gesture happened, and the two parts keep their
// order inside it.
//
// They are placed together rather than separately because placeMenu flips a
// surface above its anchor when it does not fit below. Anchoring each on its
// own let the flip apply to one and not the other, which put the pill under the
// menu near the bottom of the window — the one place the order matters most,
// since that is where a thumb reaches first.
func (w *Window) placeReactionRowAndMenu(gtx layout.Context, windowW, availH int) {
	menuWidth := msgOverlayWidth(gtx, w.msgMenuWantWidthPx(gtx), windowW)
	rowSize := w.reactionRowSize(gtx)
	gap := gtx.Dp(unit.Dp(msgReactionRowGapDp))

	if !w.reactionRow.shown {
		rowSize, gap = image.Point{}, 0
	}

	// Measure the menu, bounded to the usable height above the keyboard less
	// what the pill takes; the card's scrolling List clamps-with-scroll on
	// overflow instead of squeezing the bottom rows (see the recipient menu).
	measureGTX := gtx
	measureGTX.Constraints.Min.X = menuWidth
	measureGTX.Constraints.Max.X = menuWidth
	measureGTX.Constraints.Min.Y = 0
	measureGTX.Constraints.Max.Y = max(0, availH-rowSize.Y-gap)
	macro := op.Record(measureGTX.Ops)
	menuDims := w.msgContextMenuCard(measureGTX)
	menuCall := macro.Stop()

	// Scroll the freshly focused row into view; see the recipient menu above.
	if w.msgCtxMenuScroll.into(&w.msgCtxMenuList, w.msgMenuFocus.want) {
		gtx.Execute(op.InvalidateCmd{})
	}

	blockW := max(rowSize.X, menuWidth)
	blockH := rowSize.Y + gap + menuDims.Size.Y
	x, y := placeMsgOverlay(gtx, w.msgContextPos, image.Pt(blockW, blockH), windowW, availH)

	if rowSize.Y > 0 {
		drawAt(gtx, image.Pt(x, y), rowSize, w.layoutReactionRow)
	}

	menuStack := op.Offset(image.Pt(x, y+rowSize.Y+gap)).Push(gtx.Ops)
	menuCall.Add(gtx.Ops)
	menuStack.Pop()
}

// placeReactionPicker draws the full emoji panel where the pill was. It stands
// in place of the pill and the menu rather than over them: the panel is the
// same choice the pill offers, made from a longer list, and leaving a menu
// half-visible behind a 250dp surface only invites a press that lands on
// neither.
func (w *Window) placeReactionPicker(gtx layout.Context, windowW, availH int) {
	size := w.reactionPickerSize(gtx, availH)
	if size.X == 0 || size.Y == 0 {
		return
	}
	x, y := placeMsgOverlay(gtx, w.msgContextPos, size, windowW, availH)
	drawAt(gtx, image.Pt(x, y), size, w.layoutReactionPicker)
}

func (w *Window) msgContextMenuCard(gtx layout.Context) layout.Dimensions {
	borderColor := color.NRGBA{R: 72, G: 85, B: 106, A: 255}
	bgColor := color.NRGBA{R: 28, G: 34, B: 44, A: 255}
	rr := gtx.Dp(unit.Dp(8))
	borderWidth := gtx.Dp(unit.Dp(msgMenuCardBorderDp))

	macro := op.Record(gtx.Ops)
	dims := layout.UniformInset(unit.Dp(msgMenuCardBorderDp)).Layout(gtx, func(gtx layout.Context) layout.Dimensions {
		return layout.UniformInset(unit.Dp(msgMenuCardPadDp)).Layout(gtx, func(gtx layout.Context) layout.Dimensions {
			// One list item so an overflowing menu scrolls within availH.
			// Measured out here for the reason given in contextMenuCard.
			w.msgCtxMenuScroll.begin(gtx.Constraints.Max.Y)
			return w.msgCtxMenuList.Layout(gtx, 1, func(gtx layout.Context, _ int) layout.Dimensions {
				return w.layoutMsgContextMenuItems(gtx)
			})
		})
	})
	contentCall := macro.Stop()
	bounds := image.Rectangle{Max: dims.Size}

	defer clip.UniformRRect(bounds, rr).Push(gtx.Ops).Pop()
	paint.ColorOp{Color: borderColor}.Add(gtx.Ops)
	paint.PaintOp{}.Add(gtx.Ops)

	innerBounds := image.Rectangle{
		Min: image.Pt(borderWidth, borderWidth),
		Max: image.Pt(dims.Size.X-borderWidth, dims.Size.Y-borderWidth),
	}
	innerRR := rr - borderWidth
	if innerRR < 0 {
		innerRR = 0
	}
	defer clip.UniformRRect(innerBounds, innerRR).Push(gtx.Ops).Pop()
	paint.ColorOp{Color: bgColor}.Add(gtx.Ops)
	paint.PaintOp{}.Add(gtx.Ops)

	contentCall.Add(gtx.Ops)
	return dims
}

func (w *Window) layoutMsgContextMenuItems(gtx layout.Context) layout.Dimensions {
	// As in layoutContextMenuItems: the delete row's tag follows the same
	// enablement rule the row and msgMenuItems both apply.
	var deleteTag event.Tag
	if w.contextMenuDeleteEnabled() {
		deleteTag = &w.msgCtxDelete
	}

	sc := &w.msgCtxMenuScroll
	return sc.flex(gtx,
		// The protection line comes first and is a header: it is the only
		// place a classic message and one whose protection could not be
		// determined are told apart, and it takes no press and no focus.
		sc.row(nil, func(gtx layout.Context) layout.Dimensions {
			if w.msgContextMsg == nil {
				return layout.Dimensions{}
			}
			return w.msgMenuProtectionLine(gtx, *w.msgContextMsg)
		}),
		sc.row(nil, func(gtx layout.Context) layout.Dimensions {
			if w.msgContextMsg == nil {
				return layout.Dimensions{}
			}
			return w.msgMenuProtectionNotes(gtx, *w.msgContextMsg)
		}),
		sc.row(nil, func(gtx layout.Context) layout.Dimensions {
			return w.contextMenuSeparator(gtx)
		}),
		sc.row(w.replyTag(), func(gtx layout.Context) layout.Dimensions {
			if w.replyTag() == nil {
				return layout.Dimensions{}
			}
			return w.contextMenuItem(gtx, &w.msgCtxReply, w.t("context.reply"),
				contextMenuItemColor())
		}),
		sc.row(nil, layout.Spacer{Height: unit.Dp(2)}.Layout),
		sc.row(&w.msgCtxCopy, func(gtx layout.Context) layout.Dimensions {
			return w.contextMenuItem(gtx, &w.msgCtxCopy, w.t("context.copy_message"),
				contextMenuItemColor())
		}),
		// The protection item: send without the layer, or resend without
		// it. Drawn and listed for focus under one rule (msgMenuPQTag).
		sc.row(w.msgMenuPQTag(), w.msgMenuPQItem),
		sc.row(nil, layout.Spacer{Height: unit.Dp(2)}.Layout),
		sc.row(deleteTag, func(gtx layout.Context) layout.Dimensions {
			// Delete uses a warning-tinted label so the destructive
			// nature is visible. The handler in
			// handleMsgContextMenuActions invokes
			// router.SendMessageDelete asynchronously; it always
			// removes the local copy, and what else happens
			// depends on the route (domain.MessageDeleteRoute):
			//
			//   - Incoming DM: nothing is asked of the author.
			//     The terminal outcome is published at once.
			//
			//   - Outgoing DM the peer never confirmed: the
			//     delivery this node still owns is cancelled
			//     first, so a deleted message cannot be handed
			//     to the peer afterwards.
			//
			//   - Outgoing DM either way: the peer-side deletion
			//     is scheduled — dispatched now if they are
			//     reachable, otherwise the moment they are, and
			//     it survives a restart. The terminal status
			//     (deleted / not_found / denied / immutable /
			//     abandoned) arrives later via
			//     TopicMessageDeleteCompleted.
			//
			// The item is dimmed for one reason only, and it is
			// not about the peer: a window with no router has
			// nothing to carry the action out with
			// (contextMenuDeleteEnabled). An unreachable peer
			// delays the request, it never blocks the user from
			// destroying their own copy.
			if !w.contextMenuDeleteEnabled() {
				return w.contextMenuItemDisabled(gtx, w.t("context.delete_message"))
			}
			fg := color.NRGBA{R: 240, G: 158, B: 158, A: 255}
			return w.contextMenuItem(gtx, &w.msgCtxDelete, w.t("context.delete_message"), fg)
		}),
	)
}

// layoutReplyQuote renders a compact quote block for the referenced message.
// Shows sender name and date above the quoted text. Clicking scrolls to the
// original message in the conversation.
func (w *Window) layoutReplyQuote(gtx layout.Context, replyTo domain.MessageID, isMine bool) layout.Dimensions {
	replyToStr := string(replyTo)
	cm, cmFound := w.findCachedMsg(replyToStr)

	quotedBody := replyBodyForDisplay(cm.Body, cmFound && cm.IsImageFile, w.t)
	if quotedBody == "" {
		quotedBody = w.t("chat.reply_unknown")
	}
	quotedBody = ellipsize(quotedBody, 80)

	// Resolve sender display name and timestamp from cache.
	var quotedAuthor string
	var quotedTime string
	if cmFound {
		if cm.Sender == w.snap.MyAddress {
			quotedAuthor = w.t("chat.you_label")
		} else {
			quotedAuthor = w.peerDisplayName(cm.Sender)
		}
		quotedTime = cm.Timestamp.Local().Format(chatTimestampLayout)
	}

	// Mini image preview for quoted image files. Nil while the file is
	// not on disk yet or the decode has not finished — the quote then
	// renders text-only.
	var quotedThumb *thumbnailEntry
	if cmFound && cm.IsImageFile {
		var arriving bool
		quotedThumb, arriving = w.replyThumb(cm.Ref, cm.Sender, cm.FileHash)
		if arriving {
			w.chatImagesArriving = true
		}
	}

	barColor := color.NRGBA{R: 100, G: 140, B: 200, A: 255}
	if !isMine {
		barColor = color.NRGBA{R: 120, G: 150, B: 180, A: 255}
	}
	bgColor := color.NRGBA{R: 30, G: 38, B: 50, A: 180}

	// Use raw pointer events for click-to-scroll. widget.Clickable inside
	// op.Record is unreliable — its pointer filters may not replay correctly
	// through the macro. We use the same op.Record/clip.Rect/event.Op pattern
	// as the right-click handler on the bubble.
	tag := w.replyQuoteTag(cm.Ref) // reuse as stable tag identity
	for {
		ev, ok := gtx.Event(pointer.Filter{
			Target: tag,
			Kinds:  pointer.Press,
		})
		if !ok {
			break
		}
		pe, ok := ev.(pointer.Event)
		if !ok {
			continue
		}
		if pe.Kind != pointer.Press || !pe.Buttons.Contain(pointer.ButtonPrimary) {
			continue
		}
		// Only when there is something to go to. A quote whose target is gone
		// already says so in its text, and accepting the click anyway armed a
		// jump that the next frame silently threw away — the user pressed a
		// thing that looked like a control and nothing happened, twice, before
		// concluding it was broken rather than empty.
		if !cmFound {
			continue
		}
		w.beginChatJump(gtx, cm.Ref)
	}

	// Record content to measure, then create a clip area for pointer events.
	quoteMacro := op.Record(gtx.Ops)
	dims := layout.Stack{}.Layout(gtx,
		layout.Expanded(func(gtx layout.Context) layout.Dimensions {
			defer clip.UniformRRect(image.Rectangle{Max: gtx.Constraints.Min}, gtx.Dp(unit.Dp(4))).Push(gtx.Ops).Pop()
			paint.ColorOp{Color: bgColor}.Add(gtx.Ops)
			paint.PaintOp{}.Add(gtx.Ops)
			return layout.Dimensions{Size: gtx.Constraints.Min}
		}),
		layout.Stacked(func(gtx layout.Context) layout.Dimensions {
			return layout.Flex{Axis: layout.Horizontal}.Layout(gtx,
				layout.Rigid(func(gtx layout.Context) layout.Dimensions {
					barW := gtx.Dp(unit.Dp(3))
					barH := gtx.Dp(unit.Dp(40))
					sz := image.Pt(barW, barH)
					defer clip.UniformRRect(image.Rectangle{Max: sz}, gtx.Dp(unit.Dp(1))).Push(gtx.Ops).Pop()
					paint.ColorOp{Color: barColor}.Add(gtx.Ops)
					paint.PaintOp{}.Add(gtx.Ops)
					return layout.Dimensions{Size: sz}
				}),
				layout.Rigid(func(gtx layout.Context) layout.Dimensions {
					if quotedThumb == nil {
						return layout.Dimensions{}
					}
					return layout.Inset{Left: unit.Dp(6), Top: unit.Dp(2), Bottom: unit.Dp(2)}.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
						return layoutReplyThumb(gtx, quotedThumb, replyQuoteThumbDp)
					})
				}),
				layout.Rigid(func(gtx layout.Context) layout.Dimensions {
					return layout.Inset{Left: unit.Dp(6), Top: unit.Dp(2), Bottom: unit.Dp(2), Right: unit.Dp(6)}.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
						return layout.Flex{Axis: layout.Vertical}.Layout(gtx,
							layout.Rigid(func(gtx layout.Context) layout.Dimensions {
								if quotedAuthor == "" && quotedTime == "" {
									return layout.Dimensions{}
								}
								header := quotedAuthor
								if quotedTime != "" {
									if header != "" {
										header += " · "
									}
									header += quotedTime
								}
								lbl := material.Caption(w.theme, header)
								lbl.Color = barColor
								lbl.Font.Weight = font.Bold
								// Author then timestamp: the author decides, as
								// it does in the bubble header above.
								return lbl.Layout(directedByContent(gtx, quotedAuthor))
							}),
							layout.Rigid(func(gtx layout.Context) layout.Dimensions {
								label := material.Caption(w.theme, quotedBody)
								label.Color = color.NRGBA{R: 170, G: 185, B: 210, A: 255}
								label.MaxLines = 2
								return label.Layout(directedByContent(gtx, quotedBody))
							}),
						)
					})
				}),
			)
		}),
	)
	quoteCall := quoteMacro.Stop()

	// Create a dedicated clip area for the quote so pointer events are scoped
	// to this element, not the parent bubble.
	defer clip.Rect(image.Rectangle{Max: dims.Size}).Push(gtx.Ops).Pop()
	event.Op(gtx.Ops, tag)
	quoteCall.Add(gtx.Ops)
	return dims
}

// replyBodyForDisplay maps a quoted message body to what the reply UI
// should show. A quoted image without a user caption carries the
// FileDMBodySentinel body — the raw sentinel is a wire detail, so it is
// replaced with the localized "Photo" label next to the mini preview.
// Every other body (captions, plain text, non-image files) is returned
// verbatim. tr is the Window's t method, injected so the mapping stays
// a pure function for tests (and to avoid shadowing the package-level
// translate).
func replyBodyForDisplay(body string, isImageFile bool, tr func(string, ...any) string) string {
	if isImageFile && body == domain.FileDMBodySentinel {
		return tr("chat.photo_label")
	}
	return body
}

// replyThumb resolves the decoded thumbnail for a quoted image message.
// Returns nil while the file is absent from disk (e.g. not downloaded
// yet on the receiver side), the decode is still in flight, or decoding
// failed permanently — callers render a text-only quote then. When an
// in-flight decode completes, the decode goroutine invalidates the
// window, so the preview appears on the next frame without polling.
// contentID is the quoted announce's file hash, carried in the message
// cache beside the "this is an image" verdict it was parsed with: the
// preview of a quote must be the picture that message brought, not
// whatever now answers to the same file name.
// The second return says the decode is still in flight, which is a different
// question from "there is nothing to draw" and belongs to a different caller:
// the quote inside a bubble reports it, because a bubble waiting for a picture
// has a height that is not final yet and a jump in flight has to know that
// (see chat_jump.go). The composer's banner does not — it is not in the list,
// and its growth moves nothing the jump is aiming at.
func (w *Window) replyThumb(msgID domain.MessageRef, sender domain.PeerIdentity, contentID string) (*thumbnailEntry, bool) {
	isSender := sender == w.snap.MyAddress
	path := w.router.FileBridge().FilePathRef(msgID, isSender)
	w.rememberImagePath(msgID, path)
	if path == "" {
		return nil, false
	}
	found := w.thumbCache.lookup(imageSource{Path: path, ContentID: contentID}, w.window)
	return found.Entry, found.Pending
}

// rememberImagePath records where a message's picture was read from, so the
// bitmap can still be given back after the message — and with it the file
// transfer's mapping, the only thing that knows this path — is gone. See
// msgImagePaths and dropStateOfRemovedMessages.
//
// An empty path is the file not being on disk (yet, or any more) rather
// than a message with no picture, so it retracts nothing: what was
// remembered while the file WAS there is what the eventual deletion has to
// forget.
func (w *Window) rememberImagePath(msgID domain.MessageRef, path string) {
	if path == "" {
		return
	}
	if w.msgImagePaths == nil {
		w.msgImagePaths = make(map[domain.MessageRef]string)
	}
	w.msgImagePaths[msgID] = path
}

// layoutReplyThumb renders a small square, center-cropped image preview
// inside a reply quote. Cover fit crops the source to fill the square —
// the messenger convention for quote previews — so the block height
// stays fixed regardless of the source aspect ratio.
func layoutReplyThumb(gtx layout.Context, entry *thumbnailEntry, edge unit.Dp) layout.Dimensions {
	sz := image.Pt(gtx.Dp(edge), gtx.Dp(edge))
	defer clip.UniformRRect(image.Rectangle{Max: sz}, gtx.Dp(unit.Dp(4))).Push(gtx.Ops).Pop()
	imgWidget := widget.Image{
		Src:      entry.op,
		Fit:      widget.Cover,
		Position: layout.Center,
	}
	gtx.Constraints = layout.Exact(sz)
	return imgWidget.Layout(gtx)
}

// rebuildMsgCache populates msgCacheByID from the current snapshot.
// Called once per frame from layout(), before any rendering that needs
// reply quote lookups. Stores body, sender, timestamp and index for
// scroll-to-original support.
//
// The rebuild is skipped when the snapshot's DMGeneration has not changed.
// That counter — NOT Generation — is the gate. Generation is bumped on every
// DMRouter state mutation including the ones that touch no DM data at all: the
// 1s resource sample and the 500ms peer-health deltas advance it 2-3 times a
// second while ActiveMessages is reused byte-for-byte, so gating on it rebuilt
// the whole map and re-hashed every ID on the UI goroutine several times a
// second over a conversation that had not changed, unbounded in the length of
// the conversation. DMGeneration moves only when the router rebuilds the DM
// half, which is the exact granularity of this cache; every mutation the old
// comment claimed is still detected, because a change to a body, a ReplyTo, a
// receipt status or the selected conversation reaches activeMessages through a
// DM-typed notify (see applyReceiptRepair for the receipt case, which
// deliberately notifies UIEventMessagesUpdated). O(1) per no-change frame.
//
// It also carries chatOrder, the menu-rect signature's fingerprint of the
// conversation's row order (see menuRectSig). That belongs here and nowhere
// else: a conversation has no cap — ConversationCache.Messages() returns all of
// it — so hashing the IDs on every frame is unbounded work, while this loop
// already visits each message exactly once per DM generation, which is exactly
// the granularity at which the order can change. The skip path leaves chatOrder
// alone on purpose: an unchanged DM generation means unchanged messages.
func (w *Window) rebuildMsgCache() {
	gen := w.snap.DMGeneration
	msgs := w.snap.ActiveMessages

	if len(msgs) == 0 {
		// Unconditionally, not inside the nil check: an empty conversation has
		// an empty order, and leaving a previous conversation's digest behind
		// here would make the signature claim rows that are not on screen.
		w.chatOrder = 0
		if w.msgCacheByID != nil {
			w.msgCacheByID = nil
			w.msgUniqueRefsByID = nil
			w.msgCacheGen = 0
		}
		return
	}

	if w.msgCacheByID != nil && w.msgCacheGen == gen {
		return
	}

	m := make(map[domain.MessageRef]cachedMsg, len(msgs))
	unique := make(map[string]domain.MessageRef, len(msgs))
	ambiguous := make(map[string]bool)
	order := menuDigestOffset
	for i := range msgs {
		fileHash, isImage := imageAnnounce(msgs[i].Command, msgs[i].CommandData)
		ref := messageRef(msgs[i])
		if prior, exists := unique[ref.ID]; exists && prior != ref {
			delete(unique, ref.ID)
			ambiguous[ref.ID] = true
		} else if !ambiguous[ref.ID] {
			unique[ref.ID] = ref
		}
		m[ref] = cachedMsg{
			Ref:         ref,
			Body:        msgs[i].Body,
			Sender:      msgs[i].Sender,
			Timestamp:   msgs[i].Timestamp,
			Index:       i,
			IsImageFile: isImage,
			FileHash:    fileHash,
		}
		// Message IDs are variable length, unlike PeerIdentity, so the
		// concatenation is ambiguous on its own: "ab","c" and "a","bc" would
		// hash alike. Terminated with the LENGTH rather than a separator byte,
		// because an incoming message carries the sender's ID verbatim off the
		// wire and nothing on this path promises which bytes it excludes — a
		// separator would only be unambiguous for IDs that avoid it, whereas a
		// length is unambiguous for any bytes at all.
		for _, b := range []byte(ref.Key()) {
			order ^= uint64(b)
			order *= menuDigestPrime
		}
		order ^= uint64(len(ref.Key()))
		order *= menuDigestPrime
	}
	w.msgCacheByID = m
	w.msgUniqueRefsByID = unique
	w.msgCacheGen = gen
	w.chatOrder = order
}

// findMessageBody looks up a message body by ID using the per-frame cache.
func (w *Window) findMessageBody(id string) string {
	if w.msgCacheByID == nil {
		return ""
	}
	if cm, ok := w.msgCacheByID[w.msgUniqueRefsByID[id]]; ok {
		return cm.Body
	}
	return ""
}

// findCachedMsg returns full cached metadata for a message ID.
func (w *Window) findCachedMsg(id string) (cachedMsg, bool) {
	if w.msgCacheByID == nil {
		return cachedMsg{}, false
	}
	cm, ok := w.msgCacheByID[w.msgUniqueRefsByID[id]]
	return cm, ok
}

// replyQuoteTag returns a stable pointer event tag for a reply quote,
// keyed by the referenced message ID. Uses *widget.Clickable as a
// convenient heap-allocated identity — only its address matters.
func (w *Window) replyQuoteTag(replyToID domain.MessageRef) *widget.Clickable {
	if w.replyQuoteTags == nil {
		w.replyQuoteTags = make(map[domain.MessageRef]*widget.Clickable)
	}
	if c, ok := w.replyQuoteTags[replyToID]; ok {
		return c
	}
	c := &widget.Clickable{}
	w.replyQuoteTags[replyToID] = c
	return c
}

// layoutReplyPreview renders the reply quote banner above the composer input.
// layoutFailedSends renders the "not sent" banner above the composer for the
// open conversation: how many messages failed, plus retry and dismiss buttons.
// The composer itself is never touched by a failed send.
func (w *Window) layoutFailedSends(gtx layout.Context) layout.Dimensions {
	n := len(w.failedSends[w.draftPeer])
	// Record the rendered prefix length so Retry/Dismiss (processed on a later
	// frame) act only on what the user actually saw, never on failures that
	// arrived after this frame was drawn.
	if w.failedShown == nil {
		w.failedShown = make(map[domain.PeerIdentity]int)
	}
	w.failedShown[w.draftPeer] = n
	if n == 0 {
		return layout.Dimensions{}
	}
	preview := ""
	if last := w.failedSends[w.draftPeer][n-1]; last.body != "" {
		preview = ellipsize(last.body, 60)
	} else if n > 0 {
		preview = "📎"
	}
	bgColor := color.NRGBA{R: 60, G: 34, B: 34, A: 255}
	barColor := color.NRGBA{R: 210, G: 90, B: 90, A: 255}

	return layout.Inset{Bottom: unit.Dp(4)}.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
		return layout.Stack{}.Layout(gtx,
			layout.Expanded(func(gtx layout.Context) layout.Dimensions {
				defer clip.UniformRRect(image.Rectangle{Max: gtx.Constraints.Min}, gtx.Dp(unit.Dp(6))).Push(gtx.Ops).Pop()
				paint.ColorOp{Color: bgColor}.Add(gtx.Ops)
				paint.PaintOp{}.Add(gtx.Ops)
				return layout.Dimensions{Size: gtx.Constraints.Min}
			}),
			layout.Stacked(func(gtx layout.Context) layout.Dimensions {
				return layout.Inset{Top: unit.Dp(4), Bottom: unit.Dp(4), Left: unit.Dp(4), Right: unit.Dp(4)}.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
					return layout.Flex{Axis: layout.Horizontal, Alignment: layout.Middle}.Layout(gtx,
						layout.Rigid(func(gtx layout.Context) layout.Dimensions {
							barW := gtx.Dp(unit.Dp(3))
							barH := gtx.Dp(unit.Dp(24))
							sz := image.Pt(barW, barH)
							defer clip.UniformRRect(image.Rectangle{Max: sz}, gtx.Dp(unit.Dp(1))).Push(gtx.Ops).Pop()
							paint.ColorOp{Color: barColor}.Add(gtx.Ops)
							paint.PaintOp{}.Add(gtx.Ops)
							return layout.Dimensions{Size: sz}
						}),
						layout.Flexed(1, func(gtx layout.Context) layout.Dimensions {
							return layout.Inset{Left: unit.Dp(6)}.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
								return layout.Flex{Axis: layout.Vertical}.Layout(gtx,
									layout.Rigid(func(gtx layout.Context) layout.Dimensions {
										label := material.Caption(w.theme, w.t("compose.not_sent", n))
										label.Color = color.NRGBA{R: 225, G: 150, B: 150, A: 255}
										return label.Layout(gtx)
									}),
									layout.Rigid(func(gtx layout.Context) layout.Dimensions {
										label := material.Caption(w.theme, preview)
										label.Color = color.NRGBA{R: 210, G: 185, B: 185, A: 255}
										label.MaxLines = 1
										return label.Layout(directedByContent(gtx, preview))
									}),
								)
							})
						}),
						layout.Rigid(func(gtx layout.Context) layout.Dimensions {
							return layout.Inset{Left: unit.Dp(4)}.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
								btn := w.kit().TextButton(&w.failedRetryButton, w.t("compose.retry"), ui.ButtonPrimary)
								btn.Inset = layout.Inset{Top: unit.Dp(2), Bottom: unit.Dp(2), Left: unit.Dp(6), Right: unit.Dp(6)}
								return btn.Layout(gtx)
							})
						}),
						layout.Rigid(func(gtx layout.Context) layout.Dimensions {
							return layout.Inset{Left: unit.Dp(4)}.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
								btn := w.kit().TextButton(&w.failedDismissButton, "✕", ui.ButtonDanger)
								btn.Inset = layout.Inset{Top: unit.Dp(2), Bottom: unit.Dp(2), Left: unit.Dp(6), Right: unit.Dp(6)}
								return btn.Layout(gtx)
							})
						}),
					)
				})
			}),
		)
	})
}

func (w *Window) layoutReplyPreview(gtx layout.Context) layout.Dimensions {
	if w.replyToMsg == nil {
		return layout.Dimensions{}
	}

	// IsImageFile comes from the message cache rather than re-parsing
	// the announce payload every frame. dropStaleReply guarantees the
	// quoted ID is present in the cache whenever CacheReady holds; on
	// the transient not-found frames the banner degrades to text-only.
	cm, cmFound := w.findCachedMsgRef(messageRef(*w.replyToMsg))
	replyIsImage := cmFound && cm.IsImageFile

	var replyThumbEntry *thumbnailEntry
	if replyIsImage {
		// The banner is not in the list, so its growth moves nothing a jump
		// is aiming at — the pending half is deliberately dropped here.
		replyThumbEntry, _ = w.replyThumb(messageRef(*w.replyToMsg), w.replyToMsg.Sender, cm.FileHash)
	}

	quotedBody := ellipsize(replyBodyForDisplay(w.replyToMsg.Body, replyIsImage, w.t), 80)
	bgColor := color.NRGBA{R: 30, G: 40, B: 55, A: 255}
	barColor := color.NRGBA{R: 100, G: 140, B: 200, A: 255}

	return layout.Inset{Bottom: unit.Dp(4)}.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
		return layout.Stack{}.Layout(gtx,
			layout.Expanded(func(gtx layout.Context) layout.Dimensions {
				defer clip.UniformRRect(image.Rectangle{Max: gtx.Constraints.Min}, gtx.Dp(unit.Dp(6))).Push(gtx.Ops).Pop()
				paint.ColorOp{Color: bgColor}.Add(gtx.Ops)
				paint.PaintOp{}.Add(gtx.Ops)
				return layout.Dimensions{Size: gtx.Constraints.Min}
			}),
			layout.Stacked(func(gtx layout.Context) layout.Dimensions {
				return layout.Inset{Top: unit.Dp(4), Bottom: unit.Dp(4), Left: unit.Dp(4), Right: unit.Dp(4)}.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
					return layout.Flex{Axis: layout.Horizontal, Alignment: layout.Middle}.Layout(gtx,
						layout.Rigid(func(gtx layout.Context) layout.Dimensions {
							barW := gtx.Dp(unit.Dp(3))
							barH := gtx.Dp(unit.Dp(24))
							sz := image.Pt(barW, barH)
							defer clip.UniformRRect(image.Rectangle{Max: sz}, gtx.Dp(unit.Dp(1))).Push(gtx.Ops).Pop()
							paint.ColorOp{Color: barColor}.Add(gtx.Ops)
							paint.PaintOp{}.Add(gtx.Ops)
							return layout.Dimensions{Size: sz}
						}),
						layout.Rigid(func(gtx layout.Context) layout.Dimensions {
							if replyThumbEntry == nil {
								return layout.Dimensions{}
							}
							return layout.Inset{Left: unit.Dp(6)}.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
								return layoutReplyThumb(gtx, replyThumbEntry, composerReplyThumbDp)
							})
						}),
						layout.Flexed(1, func(gtx layout.Context) layout.Dimensions {
							return layout.Inset{Left: unit.Dp(6)}.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
								return layout.Flex{Axis: layout.Vertical}.Layout(gtx,
									layout.Rigid(func(gtx layout.Context) layout.Dimensions {
										label := material.Caption(w.theme, w.t("compose.replying_to"))
										label.Color = color.NRGBA{R: 130, G: 155, B: 195, A: 255}
										return label.Layout(gtx)
									}),
									layout.Rigid(func(gtx layout.Context) layout.Dimensions {
										label := material.Caption(w.theme, quotedBody)
										label.Color = color.NRGBA{R: 180, G: 195, B: 218, A: 255}
										label.MaxLines = 1
										return label.Layout(directedByContent(gtx, quotedBody))
									}),
								)
							})
						}),
						layout.Rigid(func(gtx layout.Context) layout.Dimensions {
							return layout.Inset{Left: unit.Dp(4)}.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
								btn := w.kit().TextButton(&w.replyCancelButton, "✕", ui.ButtonSecondary)
								btn.Inset = layout.Inset{Top: unit.Dp(2), Bottom: unit.Dp(2), Left: unit.Dp(6), Right: unit.Dp(6)}
								return btn.Layout(gtx)
							})
						}),
					)
				})
			}),
		)
	})
}
