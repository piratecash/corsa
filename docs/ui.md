# CORSA Desktop UI

## English

### Overview

The desktop UI is built with [Gio](https://gioui.org) — a portable immediate-mode GUI library for Go. The UI layer is thin: it reads state from the `DMRouter` via atomic snapshots and delegates all business logic to the service layer.

### Shared action components

Android and desktop use the same Gio components in `internal/app/desktop/ui`.

| Component | Where it belongs |
|---|---|
| `TextButton` and `ButtonFrame` | Regular actions use primary, secondary, selected, danger or notice colours. Existing buttons retain their dimensions and corner radius. Run is primary. Update available retains its shape and uses the orange notice palette. |
| `SquareIconButton` | A 44 dp square icon button with an accessible label. Use the copy icon beside console output, donation addresses and an identity ID. The compact chat header uses a back icon at the same height as the ID button. |
| `ModalCloseButton` | A round 44 dp icon control shared by the modal shell and related overlays. |
| `ModalActionButton` | A labelled full-width action, including the primary copy action at the bottom of an identity card. |
| Console tabs | Navigation with a selected state and its own tab presentation. |
| Send, emoji and My identity entry point | Individually styled controls in the composer and contact list. |

My identity and a contact’s identity use the same fitted modal, QR layout,
85% backdrop and action footer. The title identifies the owner of the card.
A shareable link puts a square copy button beside the ID and a labelled link
action in the footer. An ID-only contact puts Copy ID in the footer.

When the footer has less than 360 dp available, the secondary Console
button sits above the network status and both fill the available width.

### Local message identity

Message metadata, row widgets, reaction chips, remembered image paths,
viewer selection and jump/highlight state use the full local
`MessageRef{Topic, ID, Sender, Recipient}`. Direct messages use topic `dm`.
An incoming and an outgoing message may share an ID in the same chat; one
row's text selection, menu, image or deletion must not stand in for the
other. Stale reply/menu checks and deletion pruning compare the exact
reference. The Files tab carries the transfer's reference across peers and
through asynchronous download, cancel, restart and local-copy controls.

The wire `reply_to`, delete/reaction selectors and file-command `file_id`
remain unchanged. An ID-only reply quote resolves only when the active
conversation contains one distinct reference for that ID; an ambiguous
quote has no guessed target or jump. The composer retains the selected
row's exact reference, while send/delete/reaction validation refuses a wire
selector that cannot unambiguously identify its target. This does not add
a distinction between conflicting same-reference payloads or a new wire
protocol. Attachment
storage/import limits are described in
[local transfer identity](protocol/file_transfer.md#local-transfer-identity).

### Component hierarchy

```
Window (Gio event loop)
  ├── Header (update badge)
  ├── Sidebar (contacts card)
  │   ├── My identity card (fingerprint, fully wrapped address, known count)
  │   │   └── Identity details overlay
  │   │       ├── QR contact link + full address
  │   │       ├── Copy icon beside the ID and one primary footer action
  │   │       └── Fitted centered modal shared with chat contact details
  │   ├── Identity search (short visual hint, descriptive accessibility label)
  │   ├── Known identity list (from router peers)
  │   │   └── Presence avatar (green/gray/outline) + last-online timestamp
  │   └── Context menu (right-click, 500 ms long-press, or the card's ⋯ button: copy, alias, delete)
  ├── Chat area
  │   ├── Message list (scrollable)
  │   └── Message bubbles (with delivery status)
  │       ├── Author + timestamp (DD.MM.YYYY HH:MM)
  │       ├── Reply quote (if reply): sender · date + quoted text
  │       │   └── Click scrolls to original message
  │       ├── Message body (selectable text)
  │       ├── File card, with an image preview for image attachments
  │       │   └── Click opens the image viewer over the whole window
  │       ├── Reaction chips (real state: what this node holds for the message)
  │       ├── Delivery status (sent/delivered/seen)
  │       └── Context menu (right-click, 500 ms long-press, or the bubble's ⋯ button)
  │           ├── Quick reaction pill above the card (7 emoji + more)
  │           │   └── Emoji panel in reaction mode (Escape steps back to the pill)
  │           └── Reply, Copy, Delete
  └── Composer card
      ├── Recipient display
      ├── Reply preview banner (when replying)
      ├── Message input (vertically centered single-line text, upright attachment icon, emoji picker, inline send action)
      │   └── Emoji picker (categories, keyword search aligned with its icon, recently used)
      ├── Status line (send/delete/sync feedback)
      └── Footer (flexible shielded network status, chart-icon console toolbar button on the same desktop row down to 360dp, on every platform)
```

**Editing a draft.** In the message field, use `Ctrl+A` to select all,
`Ctrl+C` to copy, `Ctrl+X` to cut and `Ctrl+V` to paste. These shortcuts also
work with Cmd on macOS and with the Russian keyboard layout (`Ф`, `С`, `Ч`, `М`).
`Shift+Enter` inserts a line break. Switching chats or sending a message
resets undo history. Each chat keeps its own unsent draft.

**Pasting a file on desktop.** Copy one nonempty local file in your file manager,
click the message field and press `Cmd+V` on macOS or `Ctrl+V` on Windows and Linux.
The file replaces any existing attachment in that draft. Your text stays
as the caption. Review the file name and press Send or Enter to send it.
A path copied as plain text stays text. On Linux, file paste requires
`wl-paste` (Wayland) or `xclip` (X11). You can always use the paperclip.

The emoji picker is non-modal. Opening it and selecting an emoji keep keyboard
focus in the message editor; `Escape` and system `Back` close the picker before
chat or Activity navigation. On touch input, opening the picker hides the soft
keyboard without blurring the editor. Only the opening layout suppresses the
focus-triggered show command: tapping the message editor while the picker is
open can raise the keyboard normally. Closing restores the keyboard state that
was active before opening, independently of whether the picker button was
pressed by touch or mouse, and clears the search query and the grid's scroll
offset: a query that outlived its picker would reopen it on a single cell with
no category highlighted, explained only by small text in a field nobody is
looking at. Opening the picker scrolls the chip row to the selected category,
which is what keeps a scrolling row from highlighting none of the chips it has
room for.
Search is global across categories and matches prefixes at keyword boundaries;
every catalog entry has individual English and Russian names, so incremental
queries such as `piz` work without arbitrary infix matches. Category selection
is not highlighted while a global query is active. Up to 12 recently used emoji
are stored in desktop preferences, with rapid selections coalesced into one
write and the pending snapshot flushed on shutdown, then restored on the next
start.

**The composer card is drawn at the size of its content.** It used to be
painted at a height computed in advance — chrome + editor + picker — while
the content inside was free to need more, and when it did the content drew
past the bottom edge, over the border: attaching a file left the outline
broken, because the chip is 44dp and the chrome had reserved 40 for it. The
same arithmetic is what a wrapped header runs into on a narrow phone. A
height written beside the thing it is a height OF cannot be kept in step
with it, so there is no longer one — each layer is painted behind the size
its content took (`ui.Filled`).

The rows above the editor are **measured** for the same reason. Their height
is what the editor and the emoji picker are budgeted against, so an estimate
that runs short of them does not stop being wrong once the card is painted
honestly — it moves, from the border to the footer's reserve, and the
composer takes room the status row was going to use. `layoutComposerChrome`
is therefore laid out once, at the width it will have inside the card, and
the recording is replayed into the flex: one layout, one set of handlers,
and a height the budgets already know. It is the same record-and-replay the
composer already uses for its footer.

The composer measures the rendered footer once and uses that exact height when
sizing the emoji picker. Below the picker's own chrome plus one row of emoji
the surface is not drawn at all: it stays open, asks for the touch keyboard to
be taken away, and appears once that room does — a clipped strip with no
reachable cell would be worse than the wait. `Escape`, system `Back` and the
picker button keep closing it while it waits, since they are handled outside
the layout. A dismissal key wins over a toggle tap delivered in the same
frame — one gesture, one outcome.

The row of category chips spreads across the picker when all nine fit at full
size and scrolls them at full size when they do not, the way the grid below it
already works. Shrinking them to fit was the alternative and it is worse: at
140dp of row the icon would be 15dp, at 40dp it would be 4dp — overlapping
nothing and hittable by nobody — and unlike vertical room, horizontal room
cannot be asked for by dismissing the keyboard. Each emoji in the grid is centred on its INK
rather than on its line box, because an emoji's ink ends on the baseline and
the font descent below it is empty — centring the box lifts every glyph off the
middle of the hover highlight drawn around it. A blocked send action shows its localized reason next
to the arrow instead of exposing it only to accessibility. Editor height and
scrollbar visibility use the same 21sp line-height metric as text rendering,
and the height cap is floored to a whole number of those lines, so a capped
editor never shows the top slice of a line that cannot be read;
the Gio line-height scale is explicitly `1` instead of its 1.2 default.

The identity details overlay owns keyboard focus while it is open. Focus starts
on Close, Tab and Shift+Tab cycle through Close, Copy identity, and Share
contact, and Escape closes the overlay. This prevents the search editor or
composer underneath from receiving text and shortcuts. Closing from the
keyboard returns focus to the My identity card.

### Fonts

Four families ship inside the binary: the Go faces for Latin, Cyrillic and
Greek, Noto Color Emoji for emoji, Noto Sans Arabic for Arabic, and the SC cut
of Noto Sans CJK for Chinese, Japanese and Korean. The three bundled files are
registered under names of this project's own — `Corsa Emoji`, `Corsa Arabic`,
`Corsa CJK` — and the theme asks for `Go, Corsa Emoji, Corsa Arabic, Corsa
CJK`. An exact family match beats anything on the host, so the glyphs a user
sees are the ones this build carries.

Nothing is left to the host's font set, and each half of that rule was learnt
from a bug. The first was emoji, described below. The second was Arabic, and
there nothing was wrong with the renderer — the font simply was not there.
go-text scans `/system/fonts`, `/system/font` and `/data/fonts` on Android and
no other directory, so on a device that keeps its Arabic face anywhere else
(`/product/fonts`, a vendor overlay, a mounted font module) the shaper found no
glyph for a single Arabic letter and drew `.notdef`: one hollow box per code
point, for the whole interface. Chinese survived on the same device only
because its CJK font happened to sit in a directory that is scanned, which is
why it is bundled too rather than left to that coincidence.

The family name matters as much as the file. `emoji` is a GENERIC family in the
font matcher, alongside `serif` and `monospace`, and the fontconfig
substitution table indexes the host's own emoji font under it — registering the
bundled font as `emoji` therefore queued it behind Segoe UI Emoji on Windows,
and the bundled bytes were never reached. A name nothing else can claim ends
that competition, at the price of no longer falling back to the platform font
for an emoji this build does not carry.

The emoji font is bundled for a second reason on top of that: the platform
fonts are not interchangeable for this renderer. Gio draws outlines, SVG and BITMAP glyphs and skips anything
else without a word, while Windows keeps the colour glyphs of Segoe UI Emoji in
a COLR table: on Windows every emoji rendered as blank space, and the regional
indicator pairs behind flags fell back to their plain letter outlines and
showed as `UA`, `DE` and so on. Windows ships no flag glyphs at all, so nothing
done on the host side could have produced them.

The file must therefore stay a BITMAP build (CBDT/sbix). The Noto Color Emoji
served by Google Fonts is COLRv1 and would restore the blank-emoji bug; the
bitmap build lives in the `googlefonts/noto-emoji` repository as
`fonts/NotoColorEmoji.ttf`. Two tests hold that contract: one reads the table
directory of the embedded bytes and refuses a font without a bitmap table, the
other shapes every emoji the picker offers and fails on any that comes back as
`.notdef` — shaping rather than a `cmap` lookup, because flags are ligatures of
two regional indicators and the rainbow flag is a ZWJ sequence.

`TestBundledFontsDrawEveryTranslatedRune` asks of the script fonts the question
the Arabic build failed: for every string in the `ar` and `zh` translations,
every rune belonging to that script has to shape to something other than
`.notdef`. It is asked of the strings that actually reach the screen rather
than of a sample alphabet, so a translator reaching for a letter outside the
bundled coverage fails here instead of in front of the user. Only runes of the
script a font is bundled for are its business — the Latin and the format verbs
mixed into those strings are the Go faces' job.

The CJK file is a single face on purpose. The `.ttc` that ships the ten
language cuts together would have every one of them parsed at startup to use
one, and the cuts differ in which variant they select by default rather than in
what they cover, so the SC cut answers for Japanese and Korean text as well.
The two script files come from `notofonts/arabic` as
`NotoSansArabic-Regular.ttf` and from `notofonts/noto-cjk` as
`NotoSansCJKsc-Regular.otf`.

Building the collection costs about 30 ms and about 34 MiB of heap, once per
process, almost all of it the CJK face. That is paid at startup on every
platform, phones included, because Gio's shaper takes its collection whole and
has no way to parse a face the first time a rune needs it.

The cost is about twenty-seven megabytes in every binary, the Android package
included, where the platform fonts would often have done. That is the price of
the same glyphs everywhere and of not depending on what the host happens to
have installed — a Linux desktop without an emoji font had the identical
blank-glyph problem, and the Arabic interface had it on Android. Each font is
parsed once per process and its face shared between windows, which the Gio API
explicitly allows; the licence travels with them as
`internal/app/desktop/assets/fonts/OFL.txt` — all three are SIL Open Font
License 1.1.

### Text direction

`layout.Context.Locale` is documented by Gio as never being populated
automatically, and a zero `Locale` reads as left-to-right. The frame loop fills
it from the application's own language (`textLocale`, `i18n.go`) before laying
anything out: the interface is drawn in the language the user picked here
rather than in the host's, so that is the language the shaper has to be told
about.

`textDirections` carries only the exceptions — today `ar` alone. The zero value
of `system.TextDirection` is already left-to-right, so a language absent from
the map cannot drift out of step with the default, and a language added to the
selector without a direction is caught by `TestTextLocaleDirection`.

What the locale decides is text: where a line begins, which side neutral
characters and punctuation settle on, and which way the caret and the selection
travel in an editor. It does NOT mirror the layout — the sidebar stays on the
left, icons keep their side of a row, and message bubbles keep their
author-based alignment. Mirroring the containers is a separate change.

The frame's locale is a default, not a verdict, because three kinds of text
share the window and the interface language answers for only one of them
(`text_direction.go`).

**Translated interface text** takes the frame's locale and needs nothing.

**Technical text** is not language at all: identities, `corsa:` addresses, file
names, byte counts, timestamps, commands and everything the node says about
itself. `leftToRight` pins it, and it is not cosmetic — inside an editor the
locale decides which way the caret and the arrow keys travel, so correcting a
fingerprint in the Arabic interface would otherwise walk the caret backwards
through a string with no right-to-left character in it. The overrides sit on
the identity search editor, the console input, the console command line and its
timestamp, the command suggestions, the donate URL, the traffic graph's axis
labels, the file card's name and byte counts, the attached-file chip, the
network status breakdown, the `corsa:` address in the sidebar and in the
identity panel, the fingerprint above the composer, the bubble timestamp and
delivery line, and the image viewer's caption and delete confirmation.

They are leaves, not subtrees, on purpose. An override placed on a card or a
panel reaches the translated labels, buttons and error text sitting next to the
data — which is how the console, the file card and the network status line each
lost their Arabic once already.

**Free user text** belongs to whoever wrote it rather than to whoever is
reading it, so `directedByContent` takes its direction from the text: the
message body, the composer draft, the contact alias, the emoji and reaction
search, the sidebar preview, the contact name, the reply quote and the
failed-send preview. An Arabic message reads right to left inside the English
build and an English one left to right inside the Arabic build.

`directedByContent` also answers wherever the two categories arrive through the
same code path, which is more places than it first looks. The console's
`layoutSelectableText` carries peer addresses AND the translated peer-health
meta line; `layoutSelectableOutput` carries the node's raw output AND the
translated greeting the console opens with. The info rows, the peer and file
summaries, the traffic badges and the network status line are each a translated
phrase wrapped around a number. In all of them the string's own first strong
character is the right decider: it puts the Arabic first and leaves the address
or the count as a left-to-right run inside it, which is what forcing the whole
path either way would break.

Those paths compose the two helpers — `directedByContent(leftToRight(gtx), s)`
— so that a string which decides NOTHING falls back to data rather than to the
interface. `1.2.3.4:9000` and `4/500 | 996` have no strong character at all,
and inheriting the Arabic frame would have right-aligned them.
`TestDataFallbackComposition` pins that.

An editor reads the locale out of the context it is handed EVENTS with, not the
one it is drawn with, so the override has to come before the event drain — and
still reach no further than the field. `aliasEditorContext` is that seam: the
drain and the editor row both take it, while the menu's header, save and cancel
stay in the interface's language. The emoji and reaction search is set in
`SearchWrap` for the same reason, before the picker lays its editor out.

`contentDirection` is the first-strong-character rule of UAX#9 (P2/P3). Strong
means bidi class L, R or AL, read from the Unicode tables in
`golang.org/x/text/unicode/bidi` rather than from a list of scripts kept by
hand — such a list is wrong the moment a right-to-left script is encoded, and
has nowhere to put the invisible marks that exist purely to answer this
question (U+200E is L, U+200F is R, U+061C is AL). Text with no strong
character — an empty draft, a byte counter, a row of Arabic-Indic digits, which
are class AN — keeps the interface language's direction rather than inventing
one.

The answer is ONE direction per widget, which is coarser than UAX#9: the
algorithm resolves a base direction per PARAGRAPH, so in `hello\nمرحبا` the
second line should stand on its own. It does not, because a Gio text widget
carries a single Locale — `widget.Label` and `widget.Editor` build one
`text.Parameters` for everything they hold. The Arabic line still READS
correctly, since go-text resolves bidi runs inside that base; what it loses is
its alignment and the side its trailing punctuation settles on. Buying the
paragraph would mean one widget per paragraph, which for the message body and
the composer is worse than the defect: a `Selectable` per paragraph cannot be
selected or copied across a line break, and an `Editor` per paragraph is not an
editor. `TestContentDirection` pins both halves of this so the limit cannot
change unnoticed.

`layout.Context` is a value, so both helpers return a context instead of
changing one, and an override reaches its own subtree and nothing else.

`inReadingOrder` is the third helper and it arranges rather than shapes.
`layout.Flex` places children in the order it is handed them and knows nothing
about direction, so a row written as "label, name, ID, fingerprint" keeps that
arrangement in Arabic: the label stranded on the left, the name it introduces
stranded on the right, and the flexed child's text pushed to the far side of
its box because right-to-left text starts there. The row overflows nothing — it
measures the same 68px at every width in every language — it simply reads
backwards, which looks like the field has collided with the card around it.
The composer's "Message body for: NAME  ID: fingerprint" header takes it.

Reversal is only valid for a row whose children are symmetric: labels, values
and spacers, none of which has a side of its own. A row with an icon that must
stay on the leading edge, or a one-sided inset, needs its own decision and must
not be handed to it. That is why the helper exists per row rather than being
applied to every `Flex` in the package, and why the containers listed above as
NOT mirrored are still not mirrored.

### Shared UI components

Seven pieces of the interface are single components rather than per-call-site
assemblies, and they live in their own package, `internal/app/desktop/ui`. They
came out of `docs/design/CHANGES.md` and `CHANGES1.md`, which are the
designer's task files and are re-exported wholesale — this section is where the
implementation is described, so a new export cannot erase it.

The package boundary is the point. Every one of these started as a method on
`*Window`, which meant a component could reach any state the window had. A
component now takes a `ui.Kit` — a theme and an icon — plus its own arguments,
and the compiler refuses anything else; a "component" that needs the peer list
is a screen, and this is what says so.

`ui.Chip` is the rounded clickable fill under the tab pill, the toolbar button
and the popup row, and `ui.Filled` the rounded fill under all of those plus the
popup card. Both exist because a fill painted from `Constraints.Max` covers the
room a widget was OFFERED rather than the room it took: that put an opaque
column down the console window under the open tab menu, and squared off every
pill's corners, since the rounded corners landed outside the enclosing clip.
Chips also go through `widget.Clickable` rather than `material.Clickable`,
which drops Gio's ink: its hover wash is clipped square and showed as four pale
dots at a rounded pill's corners, and its ripple flashed a white ring on every
click. Neither is in the design.

**Modal shell** (`modal_shell.go`) is every modal window: backdrop, card,
header with title and close button, and the sizing rules. Identity details and
the console use it. The backdrop covers the whole window and consumes EVERY
press on it, which is two separate guarantees: a press beside the card closes
the modal, and a press on a blank patch of card — its padding, the gap under
short content, the whole screen in the compact layout — reaches neither the
modal nor the application underneath. Desktop sizing is either a centred
384×520dp card (identity) or the window less a 6dp margin (console); the
compact layout gives every modal the full screen, without border or radius.

**Round icon button** is one component (`RoundIconButton`) behind every
circular control the design draws as the same thing: a modal's close button
and all seven of the image viewer's. A 44dp circle with a 1dp ring, in two
states — resting and hovered — plus a disabled look at 40% that keeps its
place in the row and wraps no `Clickable` at all, so it neither highlights nor
takes a press. The ring is an outer disc with the fill laid over it inset by
its width, not a stroked outline: a stroke is centred ON the path, so half of
it falls outside the button's bounds, and `widget.Clickable` clips to exactly
those bounds. Keyboard focus deliberately does NOT highlight it: the identity
panel focuses its close button on open, so a focus-driven highlight left that
one button permanently in the hovered look while every other modal's reacted
to the pointer.

The viewer drew its own circles first, and that is precisely how its buttons
ended up with no hover at all — a component copied by eye is a component whose
states are copied by eye. Only the palette varies now: the destructive delete
button carries its own pair, everything else takes the shared one.

**Toolbar button** (`toolbar_button.go`) is the Console button in the footer.
Content-sized, icon on either side, active while the surface it owns is open.
It had a second user — the header's language selector — until that moved onto
the console's Settings tab.

**Menu popup** (`menu_popup.go`) is the dropdown — the console tabs that do not
fit a narrow strip — and the rows it is built from. The component is the card
and its backdrop; where the card goes is the caller's business.

The backdrop is what makes a press aimed at empty space dismiss the menu
instead of selecting whatever sits underneath it. Catching that press and
tinting the background are separate jobs, described separately by the design.

The card hugs its rows in both directions. Its height is capped by the room
under the anchor and scrolls past that, never stretched to it; its width is
either taken from the constraints or measured from the widest row, and every
row is then laid out at that width so two rows in one card cannot come out
different sizes. The scrollbar overlays the rows rather than reserving a
gutter, which is Gio's default and made the card visibly lopsided.

There are two of these in the application and they share everything but their
anchor: the console's tab menu, hanging from the right end of a strip, and the
language lookup on the Settings tab, hanging from the left edge of a button
inside a scrolling section. Which edge to anchor to is the caller's; the clamp
(`MenuPopupAnchorX`) keeps either from hanging off the area it is drawn in.

**Checkbox** (`checkbox.go`) is the on/off control. Not `material.CheckBox`,
for the reason the chip is not `material.Clickable`: the Material ink is drawn
against a square clip and shows as pale corner dots and a flashing ring that
appear nowhere in this design. It shares the chip palette instead, so a ticked
box reads as the same "chosen" state as a selected tab or menu row. The whole
row is the target, label included — an 18dp box is hard to hit with a finger,
and the label beside it is the part the user is looking at. A second, dimmer
line under the label (`Note`) carries the consequence of ticking the box.

The fill of a small selectable control — console tab pill, toolbar button,
popup row — is one shared pair (`chipFill`), because the design describes each
of them by pointing at the others. The idle label colour is not shared: the tab
strip is deliberately dimmer than the other two.

Neither the modal card's shadow nor the popup's is implemented. Gio has no
box-shadow primitive, and faking one with stacked translucent rectangles draws
over the backdrop and reads worse than its absence.

**Chat layout.** Below 600 dp, Back switches between the chat and the contact
list. In the two-pane layout My identity stays above the list. The network
status and console stay under the editor, leaving the full left column for
contacts. The console button sits beside the network badge whenever the
translated label and counters fit, even in a single pane. One wallpaper spans
the header, history, composer and footer. Status and PQ notices have separate fills.
Both headers show the contact title and presence.
PQ and ID share one rounded outline with separate targets. The full ID stays
on one line when it fits. On narrower screens the middle is replaced with
an ellipsis. Tap the address to open the full contact card. The PQ button opens the contact menu and reflects the stored
key state, including conflicts, downgrade and waiting. Check the individual
message's protection mark and menu for the encryption actually used.

**Message bubble** (`message_bubble.go`). Incoming bubbles sit on the left,
outgoing on the right. Their fill, border and small lower corner identify
the sender. A regular text bubble uses up to 80% of the row and 520 dp.
Quotes and file cards can take more of a narrow row. File actions wrap to
keep the buttons accessible. The quote, optional header, selectable body
or attachment and reaction chips stay in order. The status and menu fit
beside short text or move below it. Reactions share the footer with the status
and menu when they fit. Crowded rows wrap within the file card width.
Each widget handles input once, even when measuring whether the content
fits. A reply jump still highlights the destination over the normal fill.

**Status line** (`ui.MessageStatusRow`). The layer count, message time and
outgoing receipt run left to right in all locales. A receipt in the same
minute shows only ticks. Later receipts show their time, plus the date on
a different local day. Day labels and unread dividers are part of the
following message row so the list indices still match the message indices.
The message menu includes the author, timestamp and full contact ID.

**Protection mark** (`protection_mark.go`; the mapping in
`desktop/message_protection.go`) says that a message was read under more than
one encryption layer: a 14dp icon and the exact number of layers in Caption
digits right after it, one colour for both. Two layers draw the Material
`layers` shape; three and more draw a three-leaf icon of the same 24-unit grid
(a rhombus over two chevron bands, gap and band 2 units along x = 12, every
edge at the `layers` slope 5.5/9). Both icons are filled from a `clip.Path`
(`layoutLayerIcon`) in the very colour the digits are drawn in. The Material
glyph is not drawn through `widget.Icon`: that rasterises through a palette
converted to linear light and shows the result as sRGB, which made the icon
visibly darker than the number beside it. The colour is the status line's,
`ui.MessageStatusColor()` (`#6e82a0` at alpha 180), for every origin
(`ui.ProtectionMarkColor`, owner decision of 13.12.2026): the mark annotates
the message the way the ticks and the time do, and a hue of its own made it
the loudest thing in the bubble. The registry profile and the user's own are
told apart by the menu's header, not by colour; no data produces the second
today — there is no profile editor yet. The mark does not depend on the
delivery status: it is drawn at every status and on incoming messages alike.

What the mark says comes from `service.DirectMessage.Protection`
(`domain.MessageProtection`): the protection the message was read under,
filled by every read path (history, live event, sidebar) and by the send echo.
`describeProtection` maps it to a view of two parts: a HEADER in the interface
language that says what kind of protection it is, and the ALGORITHM LINES it
consists of, one per layer from the innermost out.

An own message carries the mark of what its send actually sealed: both layers
for a contact whose key is known and pinned, classic for a contact without the
layer ([protocol/layered-encryption.md](protocol/layered-encryption.md) §19). A
text message the protection gate holds stays in the conversation: its bubble's
delivery line reads `chat.status.awaiting_key` (`awaiting key` / `ожидает ключ`),
nothing goes back to the input field, and the header counts it among the
messages still waiting for delivery. Once the key is known it is sent in place
and its line moves on to queued or sent like any own message (§20). A message
that ends without being delivered — its pending row did not open, the recipient
turned direct messages off, the recipient's node refused it (`layer_rejected`),
the recipient's build can no longer read the layer (`unreadable_by_recipient`),
it was never signed for (`no_signed_receipt`), or any other terminal verdict
announced as `message.undeliverable` — reads one of two statuses, by whether
the message reached the network (`domain.UndeliverableReason.ReachedNetwork`):
`chat.status.not_delivered` (`not delivered` / `не доставлено`) for
`layer_rejected`, `unreadable_by_recipient`, `no_signed_receipt` and for a
verdict whose reason is not stored, `chat.status.not_sent` (`not sent` / `не
отправлено`) for `pending_open_failed`, `recipient_refused_dm` and
`file_missing`. The reason itself is in the message menu (see "Post-quantum
protection" below). The router puts the verdict on the bubble as soon as it is
announced. A file announce is held the same way: its card stays in the
conversation with the delivery line `chat.status.awaiting_key`, and the files
tab shows its transfer as `console.file.state.awaiting_send` (`Awaiting key` /
`Ждёт ключ`) — the file is kept, but nothing is served until the announce has
left. When the key arrives it leaves in its place in the queue; if its file is
gone by then, it ends `chat.status.not_sent` (reason `file_missing`).
Nothing about a held message is a failed send, so there is no status-line
caption for it. The captions of failed sends are one table in `window.go`
(`sendFailureCaptions`): the first entry whose error the failure wraps picks
the caption.

| State | Mark | Header (en / ru) | Algorithm lines |
| --- | --- | --- | --- |
| classic layer alone (a classic dm-v1 envelope, every dm-v2 message) | none | `Encryption: P2P, no PQ` / `Шифрование: P2P, без PQ` (`chat.protection.header.classic`) | `X25519 + AES-256-GCM` |
| built-in profile (today profile 1 = classic + ML-KEM-768) | count, status colour | `Encryption: P2P, post-quantum` / `Шифрование: P2P, постквантовое` (`chat.protection.header.builtin`) | `1 · X25519 + AES-256-GCM`, `2 · ML-KEM-768` |
| custom profile (no data produces it yet) | count, status colour | `Encryption: P2P, custom profile “%s”` / `Шифрование: P2P, свой профиль «%s»` (`chat.protection.header.custom`) | one numbered line per layer |
| not determined | none | `Encryption: unknown` / `Шифрование: не определено` (`chat.protection.unknown`) | none |

Layers and their order come from the profile registry
(`LayerProfileID.Layers()`), never from the message; the profile number is not
shown. A line is numbered only when there is more than one layer: the number
is the layer's position, and the last number equals the count on the mark. The
algorithm names are not translated — `X25519 + AES-256-GCM` is the classic
dm-v1 layer (`domain.LayerKindClassic`), `ML-KEM-768` the outer one — and every
break opportunity inside a line is closed with no-break spaces and word
joiners, so the wrapping menu never splits a name at a hyphen or around its
" + ", nor leaves a position number at the end of a line. The catalogue has no
plural keys for the protection: the count is never written in words, it is
read from the numbering and the mark. A profile with a layer this build cannot
name is shown as undetermined rather than as anything it might not be.

`protectionView.text()` joins the header and the lines with newlines; that one
text is the mark's tooltip and its semantic description. It reaches the reader
three ways. On a desktop build the mark wears a `component.TipArea` with
`component.PlatformTooltip`, like the console's `dht` badge; the tooltip's
label breaks at a newline, so it shows the header over one line per algorithm.
Its state is per message, in `msgProtectionTips`, emptied with
`messageSelectables` on a conversation switch and pruned with the other
per-message maps when a message goes. On a phone there is no TipArea: a long
press on the bubble opens the message menu, and a TipArea passes the press
through and fires on the same 500 ms threshold, so one press would open both.
On every build the message menu opens with a header block and a separator
under it: the mark's icon when there is one — WITHOUT the count, which the
numbered algorithm lines right below already give (`ui.Kit.ProtectionMarkIcon`,
same phrase for a screen reader as the full mark; owner decision of
13.12.2026) — 6dp, and the header in the header colour (Caption `#8c9bb2`);
below it each algorithm line, 2dp apart, in Caption at
the size of the header but in the fixed-width face the chat header's address
uses (`monoTypeface`, Go Mono) and in the colour of the menu's items
(`contextMenuItemColor`, `#f5f7fa`) — the algorithm is the content the header
announces, and is read character by character. The lines are laid out left to
right in every locale, like the status row, so a number never reads at the far
end of its line. The block takes no press and is not a stop of the menu's focus
ring. It is the only place a classic message and an undetermined one are told
apart, since neither has a mark.

Every row of the block and every item under it starts its INK on one column,
the content edge 12dp in (`ink_alignment.go`). Boxes on one edge are not
enough: the icon is drawn 3 units into its 24-unit grid
(`ui.ProtectionMarkLeadingInkPx`) and every glyph carries its own side
bearing, read from the shaper (`leadingInkPx`), so the header row, each
algorithm line and each item (`contextMenuItem`) is moved back by its own
amount and given that much more room. Left to right only; a right-to-left row
starts its ink at the other end. The card's width want counts each row less
its move. A render test checks the first ink column of every row at densities
1, 1.5, 2 and 3.

The card asks for 180dp, or for as much as the block needs to set its header
and every algorithm line on one line each (`msgMenuWantWidthPx`), whichever is
wider. An algorithm line has no break inside its names, so a narrower card
would not wrap it at a space but cut a name in two ("AES-256-GC" over "M").
The want is still cut down to the window by `msgOverlayWidth`.

**Post-quantum protection** (`pq_message.go`, `pq_contact.go`, `pq_state.go`,
`pq_dialog.go`, `pq_layout.go`) is what the window shows and offers about the
contact's post-quantum layer beyond the mark; the protocol side is
[protocol/layered-encryption.md](protocol/layered-encryption.md), "What the
interface shows". Everything here reads the contact's protection as
`service.ContactProtectionView` (`DesktopClient.ContactProtection`): the
policy, whether the layer is required and since which record, a verified key,
a downgrade, key conflicts, the mark "no PQ until keys", and for each message
waiting for the key why it waits (`domain.LayerWaitReason`) and whether the
author may send it without the layer. The read is off the UI goroutine
(`readContactProtection`) and is started by the frame when the open
conversation's waiting or settled messages change, when a menu opens, and for
every cached contact after a choice or after the mark ended by itself
(`TopicContactClassicMarkEnded`). Until it arrives nothing is offered. Each own
message carries `OwnNote` (`domain.OwnMessageNote`): why it went without the
layer (`domain.ClassicSendReason`, stored at send), whether it was sealed
under a disputed key, and the stored reason it was settled undeliverable.

| | Where | When |
| --- | --- | --- |
| A. status | bubble status line | `awaiting key` while waiting; `not delivered` / `not sent` when settled (above) |
| B. explanation | message menu, Caption lines under the protection block, header colour, wrapping | the wait reason of a waiting own message (`chat.protection.why.<reason>`, `behind_earlier_message` when it is not the head, nothing for a head about to go, `awaiting_key` until the read); the settled reason; under a "no PQ" header the classic reason (`chat.protection.classic.<reason>`); a key conflict; `File: P2P, no PQ` on any file message |
| C. items | message menu, after Copy | prefer only: `Send without PQ` on the queue head, `Without PQ: this and all earlier` deeper in the queue (only when every message up to it may go), `Resend without PQ` on a text message settled `no_signed_receipt` or `unreadable_by_recipient` |
| D. confirmation | modal | before every C item and the plaque's button: title (single, or the counted batch title), body, the downgrade paragraph when the contact downgraded; `Send without PQ` / `Cancel` |
| E. waiting queue | header caption `· queue waiting for PQ key` after the waiting count; plaque over the composer | while an own message of the open conversation waits for the key; the plaque offers `Send without PQ` (the head, through D) when the head may go and `Details` (opens the head's menu); under require_layered it says `Sending without PQ is turned off in settings.` and offers nothing |
| F. contact state | contact menu, under its header | `PQ: required`, `PQ: contact downgraded`, `No PQ until keys`, `Key conflict: N` with its hint, each only when true |
| G. mark | contact menu item | while the layer is not required: `No PQ until keys` (asks first, modal) / `Turn off “no PQ”` (at once); when the contact publishes its key the mark ends by itself and the status line says so |
| H. release | contact menu item `Remove PQ requirement…`, modal | while the layer is required: preview (`PQ required since record #N · Key verified · Key conflicts: N`), body, the checkbox `I understand new messages may go without PQ.`, then `Remove requirement`; a stale preview is refused and asked again |
| I. notice | one-time modal | after the run that migrated an existing database through the layered-delivery format (`migrations.CrossedLayeredDelivery`), recorded in the preferences (`layered_delivery_notice`: `due` → `shown`); never on a fresh install; closing it any way counts as shown |
| J. status line | the contact's status line | `Sent without PQ.` after D; the mark ending by itself; `PQ requirement removed.` after H |

Every choice is the author's explicit action and acts only on what it names:
sending without the layer marks the chosen messages, head through the chosen
one, in the store (`chatlog.MarkSendWithoutLayer`), and the queue's own drain
sends them in order — no second sending path; a resend is a NEW message with
a new id and `retry_of` the original, sent without the layer, the original
staying as it is. Under require_layered none of it is offered and the
service refuses it with `domain.ErrSendWithoutLayerRefused`. The release goes
through the window's in-process commands `previewContactLayerReleaseUI` /
`confirmContactLayerReleaseUI` (`TransportInProcessOnly`, checked before the
call), the same handlers as the operator's loopback-only pair
([rpc/message.md](rpc/message.md)). While a protection dialog is open the
window under it takes no input. A status fits a phone's status line (20
characters in Russian) and every new menu item wraps at most once in its card
in every language; both are tests (`pq_mobile_width_test.go`).

**Jumping to a quoted message** (`chat_jump.go`) is what a click on a reply
quote does: the conversation moves so the quoted message is centred, and that
message lights up for about a second and a half so the eye can find it among
its neighbours.

The position is computed in PIXELS, and the reason is worth stating because the
version it replaces got this wrong. `layout.List` offers two ways to say where
a list sits: `Position.First` is an index, `Position.Offset` is pixels. The old
code mixed them — it took the click's height within the viewport as a fraction
of pixels, multiplied by `Position.Count`, a count of children, and used the
product as "how many messages to show above the target". That is only a
position if every message is the same height. One long message in the way and
the jump missed by as much as that message was tall, over or under depending on
which side of the target it sat; `Position.Count` made it worse by coming from
the previous frame, describing the neighbourhood being left rather than the one
being entered. A negative `Offset` needs none of that: it says "leave this many
pixels above the target", and the list fills them by walking backwards through
the preceding messages itself, measuring each as it goes. Whether that takes
one message or nine is the list's business, and it is the only party that can
answer it.

A jump is exactly two frames long. Centring needs the target's own height, and
nothing knows a message's height until it has been laid out, so the first frame
puts the target's top edge at the middle of the viewport — already within half
a bubble for a short message — and records what the list measured for it; the
second moves it up by half that height. The second frame ends the jump whether
or not a height arrived, because a jump that waits for a measurement reads as
harmless until the list does not lay out at all, and then the window redraws at
full rate for as long as that lasts. The list's own clamps finish the job at
the two ends: a message among the first or the last cannot be centred, and
"centre it" degrades to "as close as the conversation allows" without the
application testing for it. A message taller than the viewport is shown from
its beginning instead.

Two things hold that together and both were needed twice before they were
right. A jump owns the list position for one frame LONGER than it takes to
place it, because a jump that cleared itself the moment it wrote its final
position left the frame that draws it unowned. That ownership used to hold off
scroll-to-end requests as well — at the time every arriving message made one,
and one landing mid-jump took the reader somewhere and then dumped them at the
bottom. Arrivals ask for nothing now (see the reader rule below). What shows
the end is the user's own acts, and each happens when the user acts, so each
ends a jump that is still settling (`showConversationEnd`): it is newer than
the click on the quote. The router's request (`PendingActions.ScrollToEnd`,
`applyScrollToEnd`) is the reader taken to the end — opening a conversation,
clicking the open one with unread waiting — and a jump left holding the list
at the quote would be a reader the router thinks is at the end, with no change
of position for the UI to report. Pressing send shows the end right there on
the UI goroutine, for text and for a file — in the composer (`triggerSend`)
and on the not-sent banner's Retry (`retryFailedSends`), which is pressing
send again — not when the send RPC answers, which used to be the request: by
then the user may have jumped to a quote or scrolled up, and being dragged
back down from that newer act was the bug. It happens at the press even when
the send is then rejected at once (a wipe in progress, unknown recipient
keys): pressing send is the act, whatever the RPC says. The list, at its end,
shows the message as it lands; a user who has moved since keeps where they
went.
And arming a jump asks for a frame (`op.InvalidateCmd`), because everything it
does happens at the top of a later one and nothing schedules that by itself — a
press is normally followed by a release and a release draws a frame, which is
why the omission was invisible until the two arrived together.

The third thing the jump has to survive is the pictures. A thumbnail decodes on
a background goroutine and appears in a LATER frame, and the bubble it lands in
grows by up to 200dp when it does; one that grows ABOVE the target pushes the
target down by its whole height, because by then the list is anchored on a
message above the target rather than on the target itself — measured at 582px
in a 400px viewport, which is to say off the screen the jump had just put it
on. So the jump keeps re-anchoring on the target until a whole frame goes by
with nothing waiting for a picture, which is what `chatImagesArriving` reports
from the two places that draw one (the file card and the quote, both through
`thumbnailCache.lookup` rather than `get`, because `get` collapses "still
decoding" into the same nil as "no picture"). Writing `Position.First` back to
the target every frame makes everything above it irrelevant by construction
rather than by correction.

Reserving the space instead would be better and cannot be done today: a
picture's proportions are known only once it is decoded, and `file_announce`
does not carry them (`domain.FileAnnouncePayload`), so a placeholder would be a
guess — trading a large displacement for a smaller one under every undecoded
picture in the app, for ever. The hold has a cap (`jumpHoldCap`, 600ms) because
a decode that never finishes must not own the list.

Writing the position at the top of every frame is also what makes the hold
something the reader has to be able to take away, and the first version did not:
a wheel scroll was applied and then undone on the next frame, over and over, for
as long as a picture kept decoding. So every held frame is closed by working out where
the target HAD to land if nobody but the jump moved the list, and a difference
from that ends the hold (`noteChatJumpDrawn`).

Predicting rather than remembering is the part that took three attempts.
Comparing the position with the offset asked for is wrong at either end of a
conversation, where the list clamps and the target legitimately lands somewhere
else. Comparing this frame's answer with the previous frame's answer to the SAME
request is wrong for exactly the case the hold exists for: near the start of a
conversation the target cannot be centred while there is too little above it,
and a picture landing above MAKES room — the same request then correctly
produces a different answer, and reading that as a scroll ended the hold on the
one frame it was needed. So the clamps are predicted instead: which of them
binds is read off the list (`Position.First` back at zero means the start held
it back, `!BeforeEnd` means the end did), and the heights each case needs are
exactly the ones the list measured — when the start binds, every child from the
first to the target was laid out; when the end binds, every child from the
target to the last was.

A position that cannot be worked out at all is the reader too, and that is not
a fallback but the case the scrollbar makes. `material.List` moves the list for
the scrollbar AFTER measuring the messages and by a number of ITEMS
(`widget/material/list.go`, `ScrollBy`), so a long drag lands where no child of
that frame was measured — the report that found it had `Position.First` go
47 → 83 and then be dragged back to 47. Reading that as "cannot tell" left the
drag unnoticed; it is the one thing the jump provably did not do, because it
writes `First` back to the target on every frame and the target is therefore
always among the children laid out. What the reader keeps when the hold lets go
is the highlight: the message stays marked, it just stops being chased.

**Unread messages in the open conversation** (`chat_reader.go`,
`ui.UnreadDivider`). A message is read when the reader has seen it on screen,
not when its conversation is selected — see "Reading the open conversation" in
`docs/dm_router.md`. The window's half of that:

- **No automatic scroll for arrivals.** A message arriving into the open
  conversation asks for no scroll. A reader at the end stays there because
  `layout.List{ScrollToEnd: true}` keeps a list that is not `BeforeEnd`
  pinned to its last child; a reader scrolled further up is left exactly
  where they are, and the arrival shows up in the sidebar as a badge and a
  preview, like a message in any other conversation. The end of the
  conversation is still shown on open, on a click on the open conversation
  with unread waiting, and when the user presses send (composer or Retry). Each ends a jump to a
  quote that is still settling (see the reply jump above).
- **The reader's position.** Right after the conversation list is laid out,
  `reportReaderPosition` works out the newest message on screen and whether
  the end is (`!Position.BeforeEnd`) and hands that to
  `DMRouter.ReportReaderPosition` — only when the conversation or the
  position changed, because the call takes the router's lock and the window
  draws at frame rate; the last report is forgotten on a conversation switch
  (`resetConversationStateOnPeerChange`), and so is the list position: its
  indices are the left conversation's messages, and carried over it would lay
  the new conversation out wherever the old one was scrolled — the first
  report from there telling the router of a reader who has gone up when they
  never moved. The zero position is the end, where an open shows the
  conversation; the router asks for the end at the selection as well. The newest message on screen is the
  last visible child (`First + Count − 1`), counted only if at least
  `min(half its height, 48dp)` of it shows — the one before it otherwise. The
  heights are the ones the list measured for this frame's children, taken in
  the element callback like the reply jump's. A frame on which the scrollbar
  moved the list (`ScrollDistance() != 0` — `material.List` applies it after
  the children were measured, so `Count` and `OffsetLast` still describe where
  the list was) reports nothing, and neither does one whose last child was not
  measured; the next frame lays those children out and reports. One case is
  answered before that check: a conversation that fits on screen whole
  (`Count` equal to its length, `OffsetLast >= 0`) reports its last message at
  the end. Its scrollbar cannot scroll, so `ScrollbarStyle.Layout` returns
  before `Scrollbar.Update` and the drag delta it last held stays non-zero
  frame after frame — asked the other way round, a short conversation would
  never report. A list that does not fit is one whose scrollbar is updated,
  delta zeroed first, on every frame. Whether the divider is drawn above a
  message is `unreadDividerAbove`.
- **The divider.** A full-width band captioned "Unread messages"
  (`chat.unread_messages`, all six languages) sits above the message named by
  `RouterSnapshot.UnreadMarker` — the first unread message at open, or the
  first of a new unread run that arrived while the reader was further up. It
  is drawn INSIDE that message's list element, above the bubble, and not as an
  element of its own, so list indices stay message indices: the reply jump and
  the reader position are both built on that. Colours come from the existing
  palette (`ChipFill(false)` band, received-author grey caption), one line,
  centred. It stays put while the reader scrolls through the run it marks and
  moves only when a new run starts.

**Emoji panel** (`emoji_picker.go`) is one component drawn in two places: under
the composer, where a choice is inserted into the draft, and over a message,
where it becomes a reaction. The mode changes exactly two things — a header
with a title and a close button appears, and the caller closes the panel after
a choice instead of leaving it open. The CATALOGUE is not in the package: what
emoji exist, what they are called in six languages, which of them match a query
and which twelve were used most recently are application data, so the screen
filters and hands the result over. `EmojiPickerChromeHeight` counts the mode's
header, so the reaction panel reserves room the composer's does not need.

The composer's panel is as wide as the composer; the reaction one is placed by
hand and so has to be told how wide to be. It takes the width that holds the
design's seven columns (`EmojiPickerWidthForColumns`), not the width of the
reaction pill it replaces — matching the pill looked tidy and cost a column, 365
minus 18dp of frame and padding being six cells of 52dp rather than seven. That
width includes the 8dp the scrollbar occupies, and the column COUNT is taken
against the same post-gutter width: `material.List` reserves its gutter out of
the row it lays out, so counting first and reserving second draws every cell a
pixel narrow with the count one rounding step from dropping a column.

The category chip is a rounded SQUARE, drawn by hand rather than through
`material.IconButton`: that style paints its background as an ellipse, so the
selected category read as a blue dot where the design asks for a 7dp slot, the
same shape as every other small selectable control here.

One emoji is drawn by `Kit.EmojiGlyph`, which reports its whole LINE box.
Reporting the ascent alone is the right thing for text and the wrong thing for
an emoji, which does not sit on the baseline but straddles it: measured from the
bundled font at 22sp, the line box is 27px with the baseline 6px off the bottom
and the ink running from 20.4px above that baseline to 5.4px below it. Centring
the 21px ascent therefore centred a box the ink overflows downwards and pushed
every glyph ~2.5px low in its cell, measurably off the hover highlight drawn
around it.

The two panels are one component but two STATES. Both can be on screen at once
— a message menu opens over a composer whose picker is already up — and sharing
a state aliased their search fields and their grid buttons; worse, the
composer's click handler runs before the overlay is laid out, so a tap meant as
a reaction was inserted into the draft. Only the recents are shared: which emoji
a person reaches for does not depend on whether they are writing or reacting.

The pill takes as many quick choices as the window holds, longest first: the
design's seven need 365dp, and nothing clips a surface that is drawn at its own
size and placed by an anchor, so a fixed seven-slot row on a 320dp phone put its
"more" button entirely past the right edge. Below one quick choice the pill is
not drawn at all. Which slots were drawn is recorded before the focus ring is
built, for the same reason the "did the pill fit vertically" answer is.

Both floating surfaces — the pill and the panel — swallow every press that
lands on them (`SwallowPresses`). Without it only their interactive widgets
register for input, so a press on padding, on the panel's header or in the gap
between two blocks fell through to the backdrop, whose job is to dismiss: the
user pressed the middle of an open panel and it vanished. The modal shell
answers the same question by testing the press against the card's bounds, which
a surface placed by an offset cannot do.

Swallowing PRESSES is all any of them filter for, and it is enough for the
wheel too: a Gio area that registers an `event.Op` is opaque to pointer routing,
so nothing below it is considered for any pointer event whatever filters that
area declared. The chat cannot be scrolled through an open overlay, and adding
`pointer.Scroll` to these filters would only deliver events they have nothing to
do with.

A window with no usable width takes the same path as one with no usable height:
nothing drawn, an empty focus ring, and both Escape and a press still working.
The backdrop stays — it is what a press dismisses against — but it stops
TINTING, because a 40% wash over a chat with no menu on it reads as an
application that has hung rather than one waiting for room.

The floor is the menu card's own chrome, because `layout.Inset` floors its
subtraction at zero and hands back a card WIDER than it was allowed — the trap
`menuMinUsableDp` names on the other axis. It is summed in PIXELS from the terms
the card draws rather than converted from their total in dp: at 1.5 px/dp the
card's own 2×`Dp(1)` + 2×`Dp(6)` is 22px while `Dp(14)` is 21, so a gate written
the short way admitted a window that left the card's content exactly nothing.
`emojiPickerChromeHeight` states the same rule for the other axis.

All three surfaces the message overlay places — the pill, the panel and the menu
card — are sized by `msgOverlayWidth` and placed by `placeMsgOverlay`, which is
`placeMenu` plus the same 8dp edge. One rule for each, because the two halves
have to agree: reserving the edge when counting quick reactions and ignoring it
when placing them made the reservation a fiction, and sizing the pill and the
panel to the window while the card kept a flat 180dp ran the card off the edge
under the two surfaces it is placed with.

The pill drains the presses of the slots it drew LAST frame as well as the ones
it is about to draw, and it drains them whether or not it has room this frame — including on the frame
where the whole overlay is deferred for want of height: the quick list is recomputed for the new width before the
previous frame's events are read, so a window narrowed in between drops the slot
the user pressed — and a press nobody asks about is discarded at Frame time
rather than merely postponed.

**Reaction surfaces** (`reactions.go`) are the pill of quick choices that opens
with a message's context menu, and the chip row under a message that already has
some. The list is longest first and trimmed to what the window holds: seven slots
and the "more" button come to 365dp, which is what fits a 412dp phone with 8dp of
inset either side, so a phone shows the head of the list and the rest stays one
tap away behind "more". Neither surface knows
what a reaction IS: they are handed emoji and counts and report what was
pressed. The pill's shadow is not drawn, for the same reason the modal card's
and the popup's are not.

The pill and the menu card are placed as ONE block by the message overlay, and
the pill is dropped entirely when the two cannot both have room — the menu
comes first, since Reply, Copy and Delete are the only way to act on a message
while the pill is a shortcut to something the menu reaches anyway. Whether the
pill was given room is decided BEFORE the focus ring is built, because the ring
lists its slots: a ring holding an item the frame never draws loses its focus
at Frame time and pulls it back every frame after. With the emoji panel open
the ring is the panel's own controls: the search field, the close button, the
nine category chips, and ONE stop for the whole grid — the cell a keyboard
cursor sits on, moved by the arrows and activated by Enter, since a focused
`widget.Clickable` activates itself. The grid is one stop because listing every
cell would take a minute to Tab past; the categories are all nine because nine
is walkable, and leaving them out stranded a keyboard user in whichever category
the panel opened on. The search field is hoisted ahead of the close button drawn
above it, the same exception `peerMenuItems` makes for the alias editor.

Left and Right stay on their row: stepping the index by one lands on the first
cell of the next row, which is nowhere near where the user was pointing.
Stepping off the top of the grid returns to the search field; the other three
edges do nothing. Whatever the keyboard walks to — a grid cell or a category
chip on a row too narrow to spread — is scrolled into view, because Gio drops
the focus of any tag the frame does not draw and the ring would then pull focus
back to its first item every frame. The ring SAYS where it sent focus
(`menuFocusState.want` → `RevealTag`), the same contract `menuScroll` works
under, rather than the panel asking `gtx.Focused`: Gio applies a `FocusCmd`
immediately only while its event queue is not deferring, so reading the answer
back works on a quiet frame and stops working on a busy one. Escape steps back to the pill rather than
closing
the menu. The panel is keyed by the open MENU — by the pointer `openMsgMenu`
stores, not by the message's ID — so none of the nine paths that close that menu
has to remember to close the panel too. Keying it by ID looked equivalent and
was not: pressing the backdrop clears the menu and would leave the ID behind, so
reopening the menu on that same message came straight back up as a 250dp panel,
on the query the user had walked away from.

The chips draw real state. A tap means "the opposite of what I have now", and
which of the two that is gets decided by the service against what is stored,
not here against the chips on screen: the chips are a frame old, and two quick
taps read from them would both decide "set".

The decision is stored first and only then handed to the peer, over the
`dm_control` datagram type. The send is deliberately asynchronous — the node
batches a burst of taps into one frame about a second and a half later — so the
UI never blocks a tap on the network and never reports the send's outcome. The
one thing it does report is a peer CONFIRMED unable to receive reactions
(`ReactionsSupportOf` → `absent`): the peer's own signed answer, or every live
connection a send would use declared no `dm_control` — that reaction is never
going to be seen by anyone else, and saying nothing would make it look exactly
like one that has been. "No current information" (`unknown`: no live connection
whose declaration can be read, and no signed answer) is a different answer and
is NOT shown as a refusal — nor as "offline", which it does not mean: the contact
may be reachable through routes. Availability and the outbox are separate
questions: "reaction queued" may only be said when a reaction actually is in the
queue (`QueuedReactionsFor`), never derived from availability. A connection's
missing declaration is not remembered past that connection, so the notice is
taken back when it closes.

A peer's reactions arrive on the event-bus goroutine, which owns none of the
window's state. It therefore raises one atomic flag and asks for a frame; the
reload happens at the top of the next layout, on the goroutine that owns the
cache. Writing the cache from the subscriber is a concurrent map access — a hard
crash, not a stale value — and `Invalidate()` is not a barrier.

Sending a message closes every emoji surface: the composer's picker, the
reaction pill, the panel over it, and the message menu the pill belongs to.
Sending ends the composing gesture, and a surface that outlives its gesture is
one the user has to dismiss by hand before they can see what they just sent. The
press queued in the same frame is dropped with them, as on every other dismissal
path — otherwise a tap on a quick slot in the frame of a send would be answered
by the next menu to open, on whatever message that is.

A tap that does not reach storage is reported. The write can lose a race against
another decision on the same key, or cross one of the storage ceilings; both
leave the chips exactly as they were, so closing the surface silently would
leave the user believing they made a reaction that does not exist.

### Console

The console is a modal drawn over the main window, not a window of its own. It
has one instance for the life of the process, created when it is first opened,
so command history and the selected tab survive closing it; the ebus
subscriptions and the traffic ticker live only while it is open, and the temp
files holding oversized command output are removed at shutdown.

It reads the frame's router snapshot from the parent rather than taking its
own, so the console and the contact list beside it can never show two
generations of the same state.

Opening the console moves the keyboard into it. Gio leaves focus where it was,
which is the message composer the modal now covers: without the hand-over
everything typed went to a contact the user could not see, and Enter SENT it
instead of running the command. A pending "focus the composer" request is
voided while the console is up, the same rule the context menus follow.

Tab then stays inside, and it stays inside STRUCTURALLY: the window under the
modal is laid out with input disabled, so nothing there declares a
key.FocusFilter and Gio's traversal has only the modal's own widgets to walk.
Window.handleActions stops at its first line for the same reason, and it is the
less obvious half: Clickable.Clicked REGISTERS that filter, so merely reading
Send or Attach for clicks would have kept them Tab-reachable however the
widgets were later drawn — and Enter on a focused Send posts the hidden draft.
Only Back is read while a modal is up, because it is a key filter rather than a
widget and it is how Android dismisses the modal.
The first attempt did it the way the context menus do — a focus ring listing
the surface's items — and that cannot work here. A menu has four rows; the
console's tabs carry a Copy button per history entry, a
delete/download/restart set per file transfer, the donate rows and the
recording controls. Enumerating them made everything not enumerated
unreachable, and a ring that gave Tab back to the completion popup let
Shift+Tab out of the modal entirely, because the editor's own filter matches
Tab without the modifier. Removing what is outside scales; listing what is
inside does not.

The target focus lands on is the command line on the Console tab and the
header's close button everywhere else, because the command line is only laid out on that one tab —
and the selected tab survives a close, so the console can reopen on Peers or
Donate. Focusing a widget the frame does not draw is the same as focusing
nothing: Gio drops it at Frame time. The focus ring the modal still holds is used for one half of its contract, the
hand-back on close, and never driven. Switching between the Console tab and any
other re-aims focus for the same reason as above, and asks for the frame that
will apply the move — a dropped focus is a state change nobody filters for, so otherwise
it would wait on unrelated input. Closing hands the keyboard back to the
Console button through the ring's own restore, which waits one frame for the
focus to be dropped and asks for that frame — a close with no other invalidate
behind it, Escape or a press on the backdrop, would otherwise park the
hand-back until unrelated input woke the loop.

Escape and the system Back key back out one layer at a time and share the same
ladder: the More menu or the completion popup first, the modal itself once
neither is open. Whether the popup is showing is decided by what the user can
see — the suggestion list being non-empty, on the tab that actually draws it.
Its rows scroll: the panel is as tall as they are, and past that the list
scrolls rather than laying the tail out at zero height, which is what let arrow
navigation select and run a command that was not on screen. Stepping the
highlight scrolls only when the row is off screen, and to the near edge of the
visible span — scrolling to it unconditionally makes it the list's FIRST
element, and layout.List draws nothing before First, so Down to the second
suggestion used to hide the first.
Off the Console tab it reports nothing at all, so a stale popup cannot swallow
a key while nothing on screen moves. The first attempt asked instead
whether a frozen snapshot existed or the list had been hidden, which is inside
out: an ordinary filtered list has neither and answered "nothing to close", so
Escape took the whole modal; a list already dismissed by picking from it
answered "yes", swallowed the key and reset the editor, wiping the typed
command. They used to disagree — Back closed the whole console from
inside an open menu — and nothing open inside the console survives its close,
so a reopened console never restores a menu the user did not ask for.

The tab strip holds Settings, Console, Peers, Traffic, File, Info and Donate,
and shows as many of them as the width can take; the rest fold into a "More"
dropdown, whose button carries the selected tab's name when the selection is
inside it. Escape closes the dropdown first and the modal second; before the
console became a modal, an Escape with no completion popup showing fell through
and RAN the typed command.

How many fit is MEASURED, not read off a breakpoint. The fold used to happen at
`Window.isCompactLayout`, the single-pane PANE breakpoint of 600dp, which
answers a different question: the tabs need whatever their LABELS need, and the
labels are translated — the Chinese set is half the width of the French one.
That produced two failures. Between the breakpoint and the width the labels
actually want, the full strip was drawn unfolded and ran off the edge of the
card, which is the exact failure the menu exists to prevent; and below the
breakpoint it showed a fixed four tabs plus the More slot, which four Arabic
labels and that slot do not fit on a 360dp phone either. So the visible count is
whatever fits, capped on a narrow window at the four the design asks for. Only
the labels are measured, never the pills: a pill is a `widget.Clickable` and
laying one out drains its click queue, so measuring them would swallow every
second press on the strip.

#### Settings tab

The Settings tab includes the interface language and, on desktop and
ordinary Android builds, the optional GitHub release check.

It LEADS the strip, which is presentation order and deliberately not the order
the tab constants are declared in — the constants are identity, and the zero
value stays the Console tab because that is where a console opens. Settings is
first because it is the only tab a user goes looking for rather than stumbles
into: below the compact breakpoint the tail folds behind a "More" button, and a
setting nobody suspects exists is a setting behind a button nobody presses.

The language selector lives here rather than in the window header. As a
It is the same lookup it always was — a button naming the language in use, a
card of options under it — and it stayed a lookup on purpose: six options laid
out as full-width rows is a wall in a tab that has one other setting in it. What
it stopped costing is the header, which was paying a permanent slot, on a phone
the widest one, for a control a user touches about twice in the life of an
installation.

The card is drawn AFTER the tab's column rather than inside it. Later ops paint
on top and win the press, so the card covers the sections instead of pushing
them down; drawing it inside the scrolling list would have let the list clip it
at the bottom of the viewport. Its anchor is reconstructed — Gio exposes no
absolute position — but only from what this tab lays out above the button, and
only from LABELS: the title, the heading and the two gaps. Measuring a label
disturbs nothing, while measuring the button would drain its click queue. The
list's scroll offset is subtracted, or the card would stay put while the button
it belongs to scrolled away. It is on the same Back/Escape ladder as the tab
menu, and the console's close takes it down with everything else open inside.

The card never leaves the tab. Under the button is the natural side and it keeps
that side while there is room, or while there is simply more room there than
above — flipping for a few pixels would make the card jump sides as the section
scrolls. When neither side can show even one row it takes the whole tab and
scrolls. The first cut placed it below always and, when less than a usable row
was left, raised its HEIGHT to a floor without moving it: the last options then
sat past the bottom edge, where scrolling inside the card could not reach them.
A menu that does not fit has to move, not grow — the floor is a decision about
which side to use, never a size to force.

**Release check.** Google Play builds and iOS omit the GitHub checker and its
settings. They ignore any previously saved consent. The Play test APK and
release bundle show the update button when peers signal a newer version.
Tapping it opens the Google Play listing for `chat.corsa.app`. iOS hides the
button.

On desktop and ordinary Android builds, `internal/core/updatecheck` contacts
GitHub directly, which reveals the node operator's IP address. The setting
is off by default. The checkbox reflects `Preferences.CheckGitHubReleases`.

The checker reads the repository's tag list and takes the MAXIMUM release
version rather than the first entry: the endpoint documents no ordering for
tags, so "the newest is at the top" holds only until someone re-tags an old
commit. Comparison is by `domain.ReleaseVersion`, three ordered numeric
components — `ClientVersion` is a display string, and two display strings sort
"2.3.9" above "2.3.70", which is exactly the component releases differ in.

It reads the WHOLE listing, not one page. The endpoint serves 30 tags by
default, and the two assumptions compound: the only reason to expect the newest
tag on the first page is the ordering that was never promised, so a release
sitting further along is one the program answers "no update" about. The request
asks for the largest page the endpoint serves and follows `rel="next"` from the
`Link` header for the rest. The next-page URL comes out of the response, so it
is checked rather than trusted: a page cannot move the request to another host,
the same rule the redirect handler applies.

The walk is bounded at ten pages, and **reaching that bound is a failed check,
not an answer**. A self-referencing `Link` header would otherwise keep the
checker fetching for the life of the process — but stopping and reporting what
was read is the worse half of the same bug, because the maximum of a prefix is
not the maximum. Ten pages of old tags with the newest release on the eleventh
would read as "you are up to date", which is the one conclusion an incomplete
listing cannot support and the one the user acts on by doing nothing. The
truncation surfaces as `ErrTagListingTruncated`, so the badge stays dark and
the Settings tab says the check failed.

One goroutine owns the schedule, and the periodic tick and the "Check now"
button both wake THAT goroutine rather than starting a request of their own, so
two checks can never be in flight against the same endpoint. The first
automatic check waits out a start delay — not a warm-up: a request that leaves
the moment the application opens correlates the operator's IP with "this node
just came up", which is the sort of timing fact the rest of the program avoids
publishing. Consent given by ticking the box is also a request, so that one
does not wait.

On these builds, either signal can light the header badge. Neither
subsumes the other: the peer-based version policy needs several peers on a
newer build before it concludes anything and says nothing at all to a node with
no peers, while the release check answers at once but only for a user who opted
in. A FAILED check is not an update signal — a failure says nothing about
whether a release exists, and lighting the badge on one would turn every flaky
connection into an update prompt. That is what the status block under the
checkbox is for: the badge is dark both when the build is current and when the
check could not be made, and only one of those supports the conclusion a user
would otherwise draw.

Withdrawing consent does three things, and all three are needed. It stops
future checks; it discards the last result, because leaving it standing would
keep showing a conclusion drawn from a source the user just switched off; and
it CANCELS the request in flight. The third is not a refinement of the second:
dropping the answer still lets a request that has already left — or one still
inside a connect the client gives fifteen seconds — reach the endpoint after
the box was unticked, and the request itself is the thing that shows a third
party this node's address. The gate on starting a check and the withdrawal take
the same lock, so there is no window between "consent still holds" and "the
request left" either.

Only the UI has a checker. A headless node has nobody to ask for consent, so
nothing under `cmd/corsa-node` imports `internal/core/updatecheck`, and the
peer-based policy remains its only update signal.

Two surfaces of one window now carry an input row the on-screen keyboard must
not cover — the composer underneath and the console's command line on top. Only
the reachable one may decide how much room the keyboard has to leave, so the
frame's keyboard tail has an explicit owner (`keyboardTailOwner`): `layout.Stack`
lays Stacked children out BEFORE its Expanded one, so neither "first wins" nor
"last wins" falls out of the layout order by itself.

### Image viewer

Clicking an image preview opens it inside the application: one picture over
the whole window on an opaque backdrop, with every other image of the open
conversation reachable from it, save and delete under it (`image_viewer*.go`,
design screens 8a–8d). The backdrop is the one in this application that does
not let anything through: at the design's 88% a bright message bubble and its
white text stayed legible behind the picture, and a surface whose whole job is
to show one image ended up showing the chat through it.
Before it, a click handed the file to whatever the desktop opens images with,
and on Android it did nothing at all — `openFile` is a stub there, since gogio
ships no FileProvider, so the preview was not even a button. The external
application is now the fallback for a file the viewer cannot draw, and nothing
else.

Two surfaces open it: the preview inside a chat bubble, and the thumbnail in
the console's Files tab. They know different things — one has a message, the
other a transfer snapshot — so each builds the item it opens and the viewer
takes it as given.

**What it steps through.** The image attachments of the open conversation, in
message order: the ones whose file is on disk, plus the ones still arriving —
a download in flight holds its place in the strip with no path yet and is
drawn as the loading state, because the alternative is a picture that cannot
be looked at until it is finished and then appears from nowhere.

The list is rebuilt when the router's DM generation moves (a message
arriving, a deletion taking one away) and not per frame: walking a
conversation and stat-ing every attachment is per-open work. Finishing a
download moves none of that — it changes the disk, not the conversation — so
a list that holds an item with no file yet also re-resolves itself twice a
second until it has one, and asks for the frames that poll costs. A list
where everything is on disk is never rebuilt on a timer.

A rebuild keeps the picture on screen selected by its message id, and keeps
its ZOOM when the selection did not change — that generation moves for a
delivery receipt too, and resetting the zoom on each of those drops the user
out of a magnified picture. When the image is gone, the viewer lands on the
next one, on the previous one if it was the last, and closes on an empty
list. A file opened from the console can belong to a conversation that is not
the open one; the viewer then shows exactly that file, and re-resolves that
one path rather than rebuilding a list it does not own.

**How it is opened.** A chat bubble's image attachment opens it, and what
carries the click depends on what the card has: the preview when the
thumbnail is decoded, the file-name row when it is not. The console's Files
tab does the same with a tile: the picture when there is one, an
hourglass-or-broken-image placeholder when there is not. That second case is
not an edge — it is a file still downloading and a picture whose decode
failed, which are exactly the two states the viewer draws as "loading" and
"cannot display this file". Gating the click on a ready thumbnail made both
of them unreachable from either surface.

**Where it sits.** Not one more Stacked overlay beside the context menus and
the console: it covers the console too, so the whole window — the console
included — is laid out underneath it with input disabled
(`disableUnderImageViewer`), and `Window.handleActions` stops before the
window's own controls while it is up. That is the same pair of measures the
console modal takes over the window, and for the same two reasons: reading a
widget for clicks is what puts it in Gio's focus traversal, and a press beside
the picture must not reach a contact row through it. Escape and the system
Back key back out one layer at a time — the delete confirmation first, the
viewer second. Opening moves the keyboard onto the close button (the one
control every state draws); closing hands it back to the composer, and asks
the console to re-claim it when the console is what the viewer was covering,
because the composer under an open console is disabled and Gio would drop that
focus at Frame time.

**Two bitmap caches.** `thumbnailCache` holds pictures downscaled to 1024px
because its consumers draw them in a 260dp box. The viewer decodes at full
resolution into a cache of its own, and the only thing that bounds the size
is the hardware: Gio gives a painted image a texture of its own and PANICS if
the driver refuses to create it, so a bitmap wider than the device's
`GL_MAX_TEXTURE_SIZE` would not look bad, it would take the window down.
`viewerStoreMaxPx` is therefore 4096 — the floor OpenGL ES 3.0 guarantees,
which is the baseline for the Android minimum this application targets, and
below every desktop driver — and only a picture larger than that is
downscaled at all.

What it holds is the current image plus one neighbour on each side, bounded
by `viewerCacheMaxBytes`: full-resolution bitmaps are large (a 12MP photo is
48MB as NRGBA), so "three of them" is not a memory bound by itself and on
Android it is an out-of-memory kill. The picture on screen is never evicted —
the budget exists to bound the preload — and everything is released on close.
Widening the shared thumbnail cache instead would have made a scrolled
conversation decode every card at viewer size. What the two caches share is
what actually bounds the decode: `estimateDecodeBytes` reads the header and
rejects the bombs, and the byte-weighted `thumbDecodeAdmit` budget serializes
large decodes across both.

**What a cached bitmap is for.** Both caches are asked with an
`imageSource` — where to read the picture AND which content is expected
there, the announce's file hash. A path alone is not an identity: a
received file is stored under the sender's file name, and that name is
handed out again the moment nothing occupies it. Erasing a conversation
unlinks those files, so the next picture called `photo.jpg` lands on
exactly the path a decoded bitmap still claimed, and the chat bubble
repainted the ERASED picture while the viewer — which keeps nothing once it
closes — decoded the file and showed the new one. An entry is therefore
served only for the content id it was decoded under; anything else replaces
it, one entry per location, so the superseded megabytes go back at once
instead of waiting for an unrelated eviction.

Leaving a conversation gives back everything decoded for it
(`thumbnailCache.clear`, alongside the per-message widget maps in
`resetConversationStateOnPeerChange`). The LRU is what BOUNDS this cache;
this is about not holding a chat's pictures for a screen nobody is looking
at, and the chat being entered decodes its own either way. The file cards'
button maps — the preview's click target and the download / cancel /
restart / reveal / open / delete rows — are reset in the same place and
were not reset anywhere before it: keyed by message id, they kept a
`widget.Clickable` for every attachment the process had ever drawn, in
every conversation, for as long as it ran.

**A deletion is not a conversation change.** A message deleted here, one
the peer deleted, or the whole thread wiped from either side all leave
ActivePeer exactly where it was, so the reset above never sees them —
until `dropStateOfRemovedMessages`, the erased pictures' bitmaps stayed in
the cache until the user happened to switch chats. That pass runs once per
DM generation and states a fact rather than applying a delta: whatever is
keyed by a message the open conversation no longer has, goes. Being
idempotent, a generation it skips is corrected by the next one, and it
takes the same `CacheReady` gate as `dropStaleReply` — an empty
conversation that is merely still loading is not one whose messages are
gone.

The bitmaps need one thing the message ids cannot give: a deleted message
takes its file-transfer mapping with it, so by the time the window sees the
message gone, nothing knows where its picture was any more. `msgImagePaths`
is that memory — the file each message's preview was last read from,
written where a card, a reply quote or the viewer's strip resolves a path,
and pruned by the same pass.

The pass carries two obligations with different triggers. What the chat
thread alone owns is settled once per DM generation. The three buttons the
console's Files tab also draws can only be settled while it is closed —
that tab lists every peer's transfers, so the open conversation is not
authority over their keys, and taking a button away from a row being drawn
loses the press in flight. Closing the console moves no generation, so what
it still owes is REMEMBERED (`sharedFileButtonsOwed`) rather than inferred
from the counter: a single generation gate advanced past the deletion and
never came back, and those maps kept the erased message until the next
change or a chat switch.

The debt therefore has two sources, and the second is not about deletion at
all: it stands for as long as the Files tab is OPEN, because while it is up
it writes keys of its own — other chats' transfers — into those maps, and
browsing it changes nothing this window counts. Raised on a generation and
raised on every pass the console is visible; paid on the first pass after it
closes, against the live set like everything else here. With the console
closed all along, it is raised and paid inside the same call, so nothing is
deferred in the ordinary case.

While the full bitmap is being decoded the thumbnail stands in, stretched —
it is the same picture at the same aspect ratio, so nothing moves when the
full one lands; with neither, the viewer says so, and a decode that fails
gives the "cannot display" fallback with the external-application link.

**Zoom and gestures.** 100% is the picture contained in the viewport and never
upscaled past its own pixels; the stops above it are 200% and 400%. A desktop
window steps them with the header buttons and Ctrl+wheel, and both controls
dim at the end they cannot pass rather than disappearing — a control that
vanishes moves everything laid out beside it, which is the same reason the
arrows dim at the ends of the strip. Touch has no zoom controls at all: a
pinch is continuous between the same two limits and a double tap toggles
100 ↔ 200 around the point touched. Every zoom keeps the point under the
pointer where it is, and stepping to another image goes back to fitted.

The picture, and not the box around it, is what the pointer works on: the
gesture area is the rectangle the image actually covers, so the space beside
a portrait or a small picture is backdrop and a press there closes the viewer.
The exception is the phone layout with nothing drawn yet — a file still
arriving, a picture that cannot be decoded — where the swipe across that space
is the only way to step to the next image.

While the picture is magnified one finger drags it, and only asks for the
neighbouring image once its edge is against the viewport — so a pan and a
swipe are the same gesture in a fixed order, not two gestures competing. There
is no mouse swipe: the mouse pans, and the arrows and keys step. The recogniser
(`viewerGestures`) is a state machine fed one pointer event at a time and
carries no viewer state of its own; what a drag means depends on the zoom and
the pan, which are handed to it per event. It is tested directly, because
pinch and double-tap have no equivalent in `gioui.org/gesture` and neither is
ever right by accident.

**Under the picture.** The thumbnail strip appears from two images and is
drawn from the thumbnail cache the chat has already filled, so opening the
viewer decodes one picture rather than a conversation.

Save copies the file into the platform's downloads folder under its own name,
without asking. Which folder that is, the platform decides. Windows is asked
(`FOLDERID_Downloads`), because there the folder is a Known Folder the user
can move, OneDrive redirects and policy relocates — and the old
`%USERPROFILE%\Downloads` usually still exists, so guessing saves into a
folder nobody looks at. Everywhere else it is the XDG chain: an exported
`XDG_DOWNLOAD_DIR`, then `~/.config/user-dirs.dirs` — where the XDG user dirs
actually live, and the only place that knows a folder the user moved or a
desktop-created localized one ("Загрузки") — then `~/Downloads`, which is also
the whole answer on macOS. Names never
collide: the file is created with `O_EXCL` under "photo.png", "photo (2).png",
"photo (3).png" until one takes, so two saves racing for the same name end up
as two files rather than one failure. Android has no such folder reachable by
an application — its files are app-private — so there, and anywhere the
folder cannot be found, the save falls back to the system document picker.

Delete removes THIS node's copy of the file and nothing else
(`FileBridge.DeleteLocalCopy`). The message stays in the conversation and
shows its attachment without a preview; on the receiving side it offers to
download it from the peer again. Deleting the message is a different action
with a different button — the message menu's Delete, which also asks the peer
to drop their copy — and the two must not be one control.

The button is inert on an image this node SENT, and the core refuses that
call as well (`ErrOutgoingCopy`). The sender's copy is the transmit blob the
recipient is still served from, it is shared by content between messages, and
nothing can restore it — see docs/dm-commands.md.

Even for a received file the deletion is behind a confirmation on the same
card the chat's destructive actions use, and it has no keyboard shortcut. The
question takes exactly one answer: a double click delivers two clicks to one
frame, and the second — aimed at a picture the first one already deleted —
is thrown away rather than acted on or left in the queue for the next time
the question is asked. While the question is up, nothing else in the viewer
moves: the surface under it is laid out disabled, and its own backdrop
dismisses the question alone — the card itself swallows the presses that land
on it (`ui.SwallowPresses`), so pressing its padding or the gap between the
question and the answers is not pressing the backdrop. An answered delete drops the file from both
bitmap caches before the erasure even starts, because the chat bubble behind
the viewer reads the same thumbnail entry; a delete that then fails puts the
image back on the next rebuild.

### Touch keyboard (Windows tablets)

Gio's Windows backend never invokes the on-screen keyboard itself, so the
desktop app drives it explicitly: tapping any editor with a finger shows
the keyboard (`InputPane.TryShow`, with a legacy TabTip/Toggle fallback on
old Win10 builds); while a **docked** keyboard is visible the window adds
bottom padding equal to the keyboard's `OccludedRect` height so the
composer/console input stays above it. A **floating** keyboard reports no
occlusion (zero height, per the `OccludedRect` contract) and — like other
Windows apps — the layout is not reflowed around it; the user moves the
floating keyboard themselves, and the app keeps tracking the session so
that re-docking reflows correctly. When every editor of the window loses
focus — including a tap outside
the editors — a keyboard that the app itself opened is hidden again
(`TryHide`), while a keyboard the user opened manually is left alone.
Ownership of the "app-opened" session follows the active window, so a
keyboard opened from the main window can be dismissed after switching to
the console and vice versa.

### Initialization sequence

```mermaid
sequenceDiagram
    participant Main as main()
    participant App as desktop.Run()
    participant Node as node.Service
    participant Client as DesktopClient
    participant Router as DMRouter
    participant Cmd as CommandTable
    participant Win as Window

    Main->>App: desktop.Run()
    App->>App: config.Default()
    App->>App: identity.LoadOrCreate()
    App->>App: LoadPreferences()

    App->>App: eventBus = ebus.New()
    App->>Node: node.NewService(cfg, id, eventBus)
    App->>App: NodeRuntime.Start(ctx)
    Note over Node: Spawns: bootstrap loop,<br/>TCP listener, relay ticker,<br/>routing TTL loop

    App->>Client: NewDesktopClient(cfg, id, node, database)
    Note over Client: Creates chatlog.Store<br/>Registers as MessageStore<br/>Builds the DM protection gate

    App->>Router: NewDMRouter(client, DMRouterOpts{fileBridge, eventBus, statusMonitor})
    Note over Router: Empty peers, cache,<br/>32-slot event channel

    App->>Cmd: NewCommandTable()
    App->>Cmd: RegisterAllCommands(cmdTable, nodeService, client, router, metricsCollector)
    App->>Cmd: RegisterDesktopOverrides(cmdTable, client, nodeService)

    App->>App: rpc.NewServer(cfg, cmdTable, node)
    Note over App: HTTP server for<br/>external clients

    App->>Win: NewWindow(client, router, cmdTable, runtime, prefs)
    App->>Win: window.Run()
```

*Initialization sequence*

### DMRouter startup

```mermaid
sequenceDiagram
    participant Win as Window
    participant Router as DMRouter
    participant eBus as ebus.Bus
    participant Client as DesktopClient
    participant DB as chatlog.Store
    participant Node as node.Service

    Win->>Router: Start()
    Router->>eBus: subscribeEvents()
    Note over Router: Subscribes to:<br/>aggregate.status.changed,<br/>peer.connected/disconnected,<br/>peer.health.changed,<br/>contacts.changed,<br/>identity.changed
    Router->>Router: runStartup() [goroutine 1]
    Router->>Router: runEventListener() [goroutine 2]

    Note over Router: goroutine 1: initializeFromDB

    Router->>Router: resetIdentityState()
    Router->>Client: FetchConversationPreviews()
    Client->>DB: ReadLastEntryPerPeer()
    Client->>DB: ListConversations()
    DB-->>Client: []ConversationPreview
    Client-->>Router: previews

    Router->>Router: seedPreviews(previews)
    Note over Router: ensurePeerLocked() for<br/>each chatlog peer.<br/>Sort: unread first,<br/>then by timestamp.

    Router->>Router: AutoSelectPeer(firstPeer)
    Router->>Client: FetchConversation(peer)
    Client->>DB: Read("dm", peer)
    DB-->>Router: []DirectMessage

    Router->>Router: pollHealth() [deferred, one-time]
    Router->>Client: ProbeNode()
    Client->>Node: fetch_peer_health, fetch_dm_headers, ...
    Node-->>Router: NodeStatus

    Router->>Router: close(startupDone)
    Note over Router: Real-time updates<br/>arrive via ebus events
```

*DMRouter startup sequence*

### Event-driven UI updates

The node layer pushes state changes via an internal event bus (`ebus.Bus`). The DMRouter subscribes to relevant topics and updates its snapshot on each event. Messages and receipts are still delivered via the legacy `SubscribeLocalChanges` channel during migration.

```mermaid
flowchart LR
    subgraph Node["node.Service"]
        MSG[New message arrives]
        RCV[Receipt update]
        PEER[Peer state change]
        AGG[Aggregate status change]
    end

    subgraph eBus["ebus.Bus"]
        PUB[Publish topic]
    end

    subgraph Router["DMRouter"]
        EVT[handleEvent]
        EBUS_H[ebus handler]
        SIDE[updateSidebarFromEvent]
        ENSURE[ensurePeerLocked]
        NOTIFY[notify UIEvent]
    end

    subgraph Window["Window"]
        SUB[Subscribe channel]
        INV[window.Invalidate]
        SNAP[router.Snapshot]
        LAYOUT[layout / render]
    end

    MSG --> EVT
    RCV --> EVT
    PEER --> PUB
    AGG --> PUB
    PUB --> EBUS_H
    EBUS_H --> NOTIFY
    EVT --> SIDE
    SIDE --> ENSURE
    ENSURE --> NOTIFY
    NOTIFY --> SUB
    SUB --> INV
    INV --> SNAP
    SNAP --> LAYOUT
```

*Event-driven UI update flow*

### Identity lifecycle

```mermaid
stateDiagram-v2
    [*] --> InMemory: App startup
    InMemory --> InMemory: New message (ensurePeerLocked)

    state InMemory {
        [*] --> Loaded: seedPreviews (from chatlog)
        Loaded --> Updated: updateSidebarFromEvent
        Updated --> Updated: repairUnreadFromHeaders
    }

    InMemory --> Deleted: RemovePeer()

    state Deleted {
        [*] --> TrustStoreCleared: DeleteContact
        TrustStoreCleared --> ChatlogCleared: DeletePeerHistory
        ChatlogCleared --> MemoryCleared: delete(peers), removePeerLocked, cache.Evict
        MemoryCleared --> UINotified: notify(UIEventSidebarUpdated)
    }

    Deleted --> [*]
```

*Identity lifecycle*

Identity enters the system through two paths:

1. **Startup** — `seedPreviews` reads conversation previews from the chatlog database and calls `ensurePeerLocked` for each peer address.
2. **Runtime** — when a new message arrives from an unknown identity, `updateSidebarFromEvent` and `repairUnreadFromHeaders` call `ensurePeerLocked` to add the peer.

Identity exits through `RemovePeer`:

1. `DeleteContact` — removes from the node trust store (persisted JSON file)
2. `DeletePeerHistory` — removes all chat messages from SQLite
3. In-memory cleanup — `peers`, `peerOrder`, `cache` cleared
4. UI notification — sidebar rebuilds from `peers` immediately

A failure of step 2 is not the same as a failure of the final history sweep
that closes the removal, and the window separates them with
`errors.Is(err, service.ErrHistorySweepFailed)`. The first leaves the contact
intact — the composer draft, the attachment, the alias and the selection stay
with it. The second leaves the contact gone and only its history in doubt:
the window finishes its own cleanup (`forgetPeerComposerState`, the alias,
the neighbour selection) and shows the error, because a draft belonging to a
conversation the user can no longer open, and a deleted chat left selected,
are worse than a reported failure.

### Sidebar data source

The sidebar combines the router's in-memory peers with identities the user has named. Saved names come from local preferences, so these identities appear after restart even without chat history.

```
snapRecipients()
  ├── snap.Peers (router in-memory state)
  │   ├── Seeded from chatlog at startup
  │   ├── Updated by incoming messages in real-time
  │   └── Cleaned on RemovePeer
  └── Preferences.Aliases (saved names)
```

### Address search

Typing in the new-recipient field does not filter a list the UI holds — it asks the node.

```
resolveIdentitySearchRows (layout)
  └── identitySearchMatches(query, status.KnownIDsVersion, recipients)
      ├── holds an answer for this query at this version → use it
      ├── this query already in flight → draw nothing, do not ask again
      └── otherwise → go DMRouter.SearchIdentities(query, recipients...)
                       ├── search_identities with the exclusions (self,
                       │   listed contacts and conversations) IN the request, so the
                       │   node applies them before its limit
                       └── on arrival: keep only if the request generation
                           is still current, then invalidate() the window
  └── searchKnownIdentities(matches, ReachableIDs, recipients, self, query)
      └── cap to identitySearchMaxRows (4)
```

The list used to live in `NodeStatus.KnownIDs`: every identity the node had ever observed, republished into the UI snapshot on every new discovery and filtered in the layout pass. That cost a copy of the whole list per discovery — quadratic over a node's lifetime — and the copy had no eviction of its own, so the sidebar went on offering identities the node's LRU had dropped. `NodeStatus` now carries `KnownIDsVersion`, a counter, and the search is a question for the node (`search_identities`, in-process only, capped at 64 matches).

The UI also matches routed identities (`ReachableIDs`), excludes the user's own address and identities already in the sidebar, offers a candidate row for a complete address nobody has heard of, and sorts by address before applying the four-row cap.

Two orderings the window owns: a query already in flight is not asked again (a render loop would otherwise issue a request per frame), and an answer whose request generation is no longer current is dropped rather than shown for a query the user has since edited past.

The exclusions travel WITH the query, and that is what keeps the cap on the answer from becoming a cap on the search: the node holds the whole set, so only it can take the smallest matches the caller can actually use. Filtering afterwards — at any limit, with or without paging — leaves a match invisible whenever the addresses before it are ones the UI was always going to discard. Nothing is cached in the router: the window already holds the answer it is drawing and re-asks when its key changes, so a second cache could only let an answer outlive it — which it did, for identities learned through a path that did not announce itself.

The window keys the answer by the query, `KnownIDsVersion`, and a membership digest of the sidebar contacts. Removing a contact invalidates the answer through the digest. Reordering the sidebar leaves `peerSetDigest` unchanged. The window stores each answer under the key used for its request.

`KnownIDsVersion` advances on every path that grows the node's known set, including the key-map imports that used to grow it silently. Eviction does not advance it: a held answer may therefore name an identity the node has since forgotten, which costs nothing — the address stays valid and opening the chat is what starts key discovery, exactly as it does for an address pasted from outside.

### UIEvent types

| Event | Trigger | UI effect |
|-------|---------|-----------|
| `UIEventMessagesUpdated` | New message, receipt update, conversation switch | Chat area redraws |
| `UIEventSidebarUpdated` | Peer added/removed, unread count changed, preview updated | Sidebar redraws |
| `UIEventStatusUpdated` | Health poll completed | Network status indicator updates |
| `UIEventBeep` | New incoming message (not during startup replay) | System notification sound |

### Contact presence

Each contact in the sidebar displays a person avatar. It shows what the node
BELIEVES about that contact's liveness, and — this is the part that changed —
how much that belief is worth:

- **Green filled** — the contact proved they are there. Either they signed a
  liveness challenge for us, or a frame carrying their verified signature
  arrived OVER THEIR OWN SESSION. A relayed copy does not count: a signature
  proves who wrote something, not that they are awake, and a relay can deliver
  or replay it long after they left. This is the only state that rests on
  evidence from the contact.
- **Striped green** — believed present, INFERRED from the routing table. Used
  for a contact who cannot answer a liveness probe at all (an older build, a
  node with the datagram layer disabled, a contact whose identity record was
  never resolved). Still green, because the belief is "present"; striped,
  because nothing they did supports it — a route outlives its owner by up to
  ten minutes, so this is a guess and it is drawn as one. The stripes cover the
  whole face rather than decorating the rim, so the difference survives the
  38dp the contact list actually uses. It disappears with the route fallback.
- **Slate filled** — a path exists and the contact has not answered yet. A short
  window, one round trip wide.
- **Gray filled** — believed absent, on an observation ABOUT them: their session
  closed, their last route vanished while our own connectivity was healthy, or
  they missed three consecutive probes.
- **Gray outline** — no answer. Either our own network is down or reconnecting
  (in which case every contact is outlined — our outage is not evidence about
  fifty other people), or the only path to them was removed by a suppression of
  ours (quarantine, flap hold-down, K-cap), or nobody has looked recently.

The distinction that matters: **a missing route is not the same as a missing
person.** A route we removed ourselves says nothing about the contact and is
never drawn as absence.

The sidebar starts directly with “My identity”; there is intentionally no extra “Clients” heading above it. This keeps the hierarchy aligned with the compact design and avoids repeating what the panel already communicates.

Presence is the SINGLE source for every presence-flavoured decision in the sidebar: the avatar, the online/offline sort tier, and whether a "last online" line is shown. They used to be decided separately — the sort and the timestamp consulted `ReachableIDs` on their own — which let a stale route put a departed contact into the online group under a grey avatar with no explanation beneath it. One question, one answer. Both online states (proven and inferred) count as online for sorting: the stripes say how much the claim is worth, which is a question about the contact and not about where they belong in a list. The normative contract is `docs/protocol/presence.md`.

Presence and reachability are two different answers and both are kept. `NodeStatus.Presence` is the per-contact belief described above, fetched with `fetch_presence` (or read directly in embedded mode); `NodeStatus.ReachableIDs` remains the routing answer and is what delivery-flavoured surfaces use. The interface reads presence and never derives it: deciding liveness from a routing projection is what produced up to ten minutes of false green. A contact absent from the presence set is UNKNOWN, never offline — that lookup goes through `PresenceSet.Get`, which is why the map is not indexed directly anywhere. When the node is older than the interface and does not answer `fetch_presence`, the reachability set is used instead and reported as the inferred (striped) state, because that is exactly what it is.

Reachability is computed once alongside every immutable routing snapshot and stored as a cached identity set. In embedded mode, `NodeProber.BuildReachableIDs()` clones that set directly (no RPC round-trip); remote TCP mode (`localNode == nil`) receives the same cached set through `fetch_reachable_ids`. It covers all identities in the routing table — not just those from `fetch_identities` — so sidebar peers that entered through chatlog or DM headers also get the correct status. Snapshot-published events keep `NodeStatus.ReachableIDs` current between full `ProbeNode` cycles.

Offline rows also show the latest available online observation; online rows rely on the green avatar instead of displaying a moving current time. `identity.presence.changed` is an offline-only observation containing the observing node in `Source`, the affected identity batch, and the transition time. A clean remote EOF on the final direct session is attributed at the lifecycle path that performs `RemoveDirectPeer`, so the normal two-node Alice↔Bob topology records Bob even when the routing table becomes empty. The timestamp is captured when the session closes and carried through withdrawal grace; the grace delay never shifts `last_online_at`. A deliberate local eviction/shutdown, reset, and timeout are not attributed: they may mean that the observing node lost its own interface, NAT mapping, firewall path, or route. `RemoveDirectPeer` returns the peer's post-mutation reachability under the routing-table lock and with the same selectable-route predicate as `Snapshot.ReachableIdentitiesWithTransit`, avoiding a second clock read and a racy `Lookup`. For transit identities the routing-snapshot comparison remains necessary; it records a final-route loss only while another remote route witnesses that the local node still has network reachability, and never turns a total collapse into a mass offline event. A serialized presence projection remembers whether each previously reachable identity had selectable direct and/or transit sources. Direct removal consumes the direct source in the same serialized interval as snapshot capture: a clean EOF consumes the whole final transition only when lifecycle actually publishes it, while an ambiguous close leaves any transit source snapshot-owned. Therefore a direct loss and a later transit loss produce the same durable result whether they land in one snapshot generation or two, without a cross-goroutine dedup marker. Both paths timestamp their observations through the same `presenceClock` provider.

The observing node queues `last_online_at` persistence exactly once in its tracked background runner before publishing the best-effort event; the event bus is a notification channel, not a command path back into the node. The desktop subscriber accepts only events whose `Source` equals its own node identity and updates contacts only. `ReachableIDs` has one writer: the snapshot-reason route event. If the desktop event is dropped, the next probe repairs the UI from durable state.

The field survives a restart and is separate from `last_seen_at`, which describes key-material observation. `peers.json` v3 also persists each known address-to-identity binding, so identity-matched `PeerHealth` activity/disconnect evidence remains usable immediately after restart instead of waiting for a new handshake. Durable contact time and peer health are compared by timestamp and the newest wins; **incoming** conversation activity is not in that comparison and is spent only as a fallback, described below. An outgoing message is never evidence that its recipient was online. Conversation activity is never read from the sidebar preview: the preview is the last row of the thread, which is our own message in every conversation we answered last, so a preview-derived reading loses the contact's message behind the reply.

The node-owned sources are the durable `last_online_at` on the contact and the `PeerHealth` activity timestamps. Both are this node's own observations, stamped with its own clock, and they are compared by recency — newest wins. The node is the only writer of `last_online_at`: it stamps a contact when the final route to it is lost, and when a DM arrives over that peer's own authenticated session. The arrival path also publishes `identity.presence.observed`, because the desktop probes the node once at startup and lives on events afterwards — without the event the durable write would not reach the running sidebar until the next launch. The monitor applies that topic and `identity.presence.changed` through one handler: they differ in what was observed, not in what the UI does with it, and neither touches `ReachableIDs`. An observation about an identity the monitor has no contact row for yet is held aside rather than dropped — the topics and `contact.added` run on independent subscriber goroutines — and the contact-added handler or the startup probe claims it. The hold is capped, entries expire after five minutes, and when it is full the entry evicted first is one that came from `identity.presence.changed`: those carry routing-table identities, most of which will never be contacts, while `identity.presence.observed` carries the sender of an accepted DM, whose contact row is already on its way.

`RouterPeerState.LastIncomingAt` is not one of those sources and never competes with them. It is the newest message this contact wrote — the SENDER's clock — recomputed by the router from the chatlog and deliberately never persisted: a durable copy would be a second thing to keep in step with the first, and ordering their writers needs a version that a sidebar label does not justify. The router recomputes it at startup, advances it on every incoming message (including startup replay and the open conversation, which the unread badge deliberately skips), and recomputes it again on the delete path, where the evidence legitimately moves backwards because the message that carried it is gone. It is spent only when the node-owned sources know nothing at all; letting it win on recency would let a peer push their own timestamp over an observation this node actually made.

A timestamp in the future is refused on the way in — the sender is the one party who gains from appearing recently online. Refusing a row never refuses the conversation: the chatlog query skips future rows while still returning the honest message behind them, so a forged date costs the forger their own last-online line rather than erasing it.

The node writes `last_online_at` at most once per contact per minute on the DM path. Persisting means marshalling every contact and rewriting the trust file, and an inbound DM — including the retries and re-gossips that arrive before the dedup gate — would otherwise buy one of those each. The durable value only has to survive a restart, so a minute of resolution costs nothing there, while the running sidebar still learns of every arrival through `identity.presence.observed`. Today is shown as local `HH:MM`, then “Yesterday”, a localized plural phrase for 2–6 calendar days, and a locale-specific short date. On compact rows the visual timestamp is hidden before it can steal space from the contact name, while accessibility keeps the full value. The clickable contact row emits one authoritative description (“Online”, “Last online: …”, or an unknown-status combination), so child avatar and timestamp operations cannot overwrite each other. The chat header uses the same presence avatar and a localized status.

### Counted phrases (plural forms)

A caption that contains a number has to agree with it, and which words
change is a property of the language: Russian needs three forms
("1 сообщение ждёт", "2 сообщения ждут", "5 сообщений ждут"), Arabic six,
Chinese one. `Window.tCount(key, count, …)` picks the catalogue entry for
the count's plural form — `key.one`, `key.few`, `key.many`, `key.other` —
and formats it with the count as the first argument. The rules live in
`i18n_plural.go` and follow the CLDR categories for the shipped languages.

A missing form falls back to `key.other` in the same language, then to
English, so a half-translated catalogue renders an awkward sentence rather
than a raw key; a key with no plural entries at all falls through to the
plain `translate`, so `tCount` is safe to use on any key.

Adding a language means adding its rule to `pluralFormFor` and its forms to
the catalogue. Only phrases whose wording actually changes need forms —
`"Known peers: %d"` reads correctly at any count and stays a plain entry.

### Contact list sorting

The sidebar contact list uses 4-tier priority sorting. This is a UI/product concern — the router provides data (peers, unread counts, reachability), and the presentation layer (`sidebar_sort.go`) decides display order. Sorting runs on every frame render using the current `RouterSnapshot`, so any state change (unread cleared, preview refreshed, reachability updated) is immediately reflected without explicit re-sort triggers.

| Tier | Condition | Sort key |
|------|-----------|----------|
| 1 | Online + unread messages | Unread count descending |
| 2 | Online, no unread | Most recent activity (`PeerOrder`) |
| 3 | Offline + unread messages | Unread count descending |
| 4 | Offline, no unread | Most recent activity (`PeerOrder`) |

"Online" means `ReachableIDs[identity] == true` — at least one live route exists in the routing table.

The sort pipeline in `snapRecipients()`:

1. `mergeRecipientOrder()` — merges peers from `Peers` map with `PeerOrder` (the router's most-recent-activity order: a conversation moves to the front when a message is applied to it). `sortSidebarPeers` is stable, so this order is what decides inside a tier
2. `sortSidebarPeers()` — applies 4-tier sort using `RouterSnapshot.Peers` and `RouterSnapshot.NodeStatus.ReachableIDs`

When `ReachableIDs` is nil (probe not completed or failed), all peers are treated as offline, and the sort degrades gracefully to 2-tier (unread first, then by activity).

The sort deliberately does NOT rank by `Preview.Timestamp`. That stamp is the sender's own clock, and the node accepts minutes of drift: ranking by it would let a peer with a fast clock hold the top of the sidebar for as long as it kept sending, while one running slow sank below conversations nothing had happened in.

### Single-pane navigation and the contact menu

Below the 600 dp breakpoint the UI shows one pane at a time, and the pane rule is `ActivePeer`: no peer selected means the contact list, a selected peer means that conversation. Selecting IS navigating there, which makes "who may select" the whole question.

Opening a contact's menu (a right-click, a 500 ms long-press, or the row's `⋯` button) selects the contact only in the **two-pane** layout, where the chat simply fills the pane beside the list the menu was opened from. In the **single-pane** layout it selects nothing: the selection would replace the contact list with a conversation the user never asked to open and leave them in it when the menu closed, and it would additionally clear the unread badge and send seen receipts for a chat nobody has looked at. Every item of the menu acts on `contextMenuPeer` — copy identity, set an alias, delete the identity, delete the chat for both sides — so none of them needs an active conversation. The layout is read from `Window.paneCompact`, recorded by `layoutMain`, the only place that measures the window against the breakpoint; a contact row cannot measure it itself, because its own constraints are the sidebar's and fall below the breakpoint in both layouts.

The `⋯` button is laid out INSIDE the row's own `Clickable`, and Gio delivers the press to both, so one tap on it produces a menu click AND a row click on the same frame. `layoutRecipientButton` therefore answers the menu button ABOVE the row's own click: the row's handler then sees the menu already open for its peer and drops the click instead of selecting. Answering them the other way round is the original defect — the row selected first, the menu opened after, and the phone user was already in the chat. The same check catches the tail of a long-press, where the finger's Release completes the row's `Clickable` a frame after the timer opened the menu. An ordinary tap dismisses any open menu on Press, before its own Release, so it is never mistaken for either.

### Фразы со счётчиком (формы множественного числа)

Подпись, в которой есть число, обязана с ним согласовываться, и какие
именно слова меняются — свойство языка: русскому нужны три формы
(«1 сообщение ждёт», «2 сообщения ждут», «5 сообщений ждут»), арабскому
шесть, китайскому одна. `Window.tCount(key, count, …)` выбирает запись
каталога под нужную форму — `key.one`, `key.few`, `key.many`, `key.other`
— и форматирует её, подставляя счётчик первым аргументом. Правила лежат в
`i18n_plural.go` и следуют категориям CLDR для поддерживаемых языков.

Отсутствующая форма откатывается к `key.other` того же языка, затем к
английскому, поэтому недопереведённый каталог даёт корявую фразу, а не
голый ключ; ключ, у которого форм нет вовсе, уходит в обычный `translate`,
поэтому `tCount` безопасен для любого ключа.

Добавить язык — значит добавить его правило в `pluralFormFor` и его формы
в каталог. Формы нужны только фразам, у которых действительно меняются
слова: `«Известных пиров: %d»` читается при любом числе и остаётся обычной
записью.

### Сортировка списка контактов

Sidebar список контактов использует 4-уровневую приоритетную сортировку. Это UI/продуктовая логика — роутер предоставляет данные (peers, счётчики непрочитанных, доступность), а слой представления (`sidebar_sort.go`) определяет порядок отображения. Сортировка выполняется на каждом кадре рендеринга из текущего `RouterSnapshot`, поэтому любое изменение состояния (очистка непрочитанных, обновление preview, изменение доступности) немедленно отражается без явных триггеров пересортировки.

| Уровень | Условие | Ключ сортировки |
|---------|---------|-----------------|
| 1 | Online + есть непрочитанные | Число непрочитанных по убыванию |
| 2 | Online, нет непрочитанных | Последняя активность (`PeerOrder`) |
| 3 | Offline + есть непрочитанные | Число непрочитанных по убыванию |
| 4 | Offline, нет непрочитанных | Последняя активность (`PeerOrder`) |

"Online" означает `ReachableIDs[identity] == true` — хотя бы один живой маршрут существует в таблице маршрутизации.

Конвейер сортировки в `snapRecipients()`:

1. `mergeRecipientOrder()` — объединяет peers из `Peers` map с `PeerOrder` (порядок последней активности роутера: диалог уходит в начало, когда в него применено сообщение). `sortSidebarPeers` стабильна, поэтому именно этот порядок решает внутри уровня
2. `sortSidebarPeers()` — применяет 4-уровневую сортировку используя `RouterSnapshot.Peers` и `RouterSnapshot.NodeStatus.ReachableIDs`

Когда `ReachableIDs` равен nil (проба не завершена или не удалась), все peers считаются offline, и сортировка корректно деградирует до 2-уровневой (непрочитанные первыми, затем по активности).

Сортировка НАМЕРЕННО не ранжирует по `Preview.Timestamp`. Этот штамп — часы самого отправителя, а нода допускает расхождение в минуты: ранжирование по нему позволило бы peer'у со спешащими часами держать верх сайдбара, пока он пишет, а отстающему — проваливаться ниже диалогов, в которых ничего не происходило.

### Однопанельная навигация и меню контакта

Ниже порога 600 dp интерфейс показывает одну панель за раз, и правило панели — `ActivePeer`: нет выбранного контакта — список, есть — его диалог. Выбор ТАМ и есть переход, поэтому весь вопрос в том, кому позволено выбирать.

Открытие меню контакта (правый клик, долгое удержание 500 мс или кнопка `⋯`) выбирает контакт только в **двухпанельной** раскладке, где чат просто заполняет панель рядом со списком, из которого меню вызвали. В **однопанельной** не выбирает ничего: выбор заменил бы список контактов диалогом, который пользователь не просил открывать, и оставил бы его там после закрытия меню, а кроме того снял бы бейдж непрочитанного и отправил seen-квитанции по чату, на который никто не смотрел. Все пункты меню работают с `contextMenuPeer` — скопировать identity, задать псевдоним, удалить identity, удалить чат у обеих сторон, — поэтому активный диалог им не нужен. Раскладка берётся из `Window.paneCompact`, его записывает `layoutMain` — единственное место, где ширина окна сравнивается с порогом; сама строка контакта измерить это не может: её ограничения — это ограничения сайдбара, и они меньше порога в обеих раскладках.

Кнопка `⋯` раскладывается ВНУТРИ собственного `Clickable` строки, и Gio отдаёт нажатие обоим, поэтому один тап по ней даёт на одном кадре и клик по меню, и клик по строке. Поэтому `layoutRecipientButton` обрабатывает кнопку меню ВЫШЕ клика по строке: обработчик строки видит, что меню для этого контакта уже открыто, и отбрасывает клик вместо выбора. Обратный порядок — это и есть исходный дефект: сначала строка выбирала контакт, потом открывалось меню, и пользователь телефона уже был в чате. Та же проверка ловит хвост долгого удержания, где Release пальца завершает `Clickable` строки на кадр позже, чем таймер открыл меню. Обычный тап гасит открытое меню на Press, до своего Release, поэтому его ни с тем, ни с другим не спутать.

### RPC architecture

```mermaid
flowchart TD
    subgraph External["External clients"]
        CLI[corsa-cli]
        API[Third-party tools]
    end

    subgraph Desktop["Desktop app"]
        CON[Console window]
        WIN[Main window]
    end

    subgraph RPC["RPC layer"]
        HTTP[HTTP server]
        CMD[CommandTable]
    end

    subgraph Commands["Command groups"]
        SYS[System: help, ping, version]
        NET[Network: getPeers, addPeer]
        ID[Identity: fetchContacts,<br/>fetchTrustedContacts]
        MSG[Messages: sendDm,<br/>fetchMessages]
        CHAT[Chatlog: fetchChatlogPreviews]
        METRICS[Metrics: fetchTrafficHistory]
        DIAG[Diagnostic: recordPeerTraffic*,<br/>stopPeerTrafficRecording]
    end

    subgraph Core["Core services"]
        NODE[node.Service]
        ROUTER[DMRouter]
        CHATLOG[chatlog.Store]
        CAP[CaptureManager]
    end

    CLI --> HTTP
    API --> HTTP
    HTTP --> CMD
    CON --> CMD
    CMD --> SYS
    CMD --> NET
    CMD --> ID
    CMD --> MSG
    CMD --> CHAT
    CMD --> METRICS
    CMD --> DIAG
    SYS --> NODE
    NET --> NODE
    ID --> NODE
    MSG --> NODE
    MSG --> ROUTER
    CHAT --> CHATLOG
    DIAG --> CAP
```

*RPC architecture*

The `CommandTable` is a single registry of all available commands. Desktop UI calls `Execute()` directly (no HTTP round-trip). External clients go through the HTTP server which wraps the same `CommandTable`.

### Console modal — Traffic Recording Indicators

The console modal (opened via the composer footer console button) displays per-peer diagnostic information. When a capture session is active, the following UI elements appear:

- **Recording dot** — a small red ellipse on the peer card header next to the peer address. Visible when `NodeStatus.CaptureSessions` contains an `Active` entry whose `ConnID` matches the peer row.
- **Recording info row** — displayed below the peer card health data. Shows scope (`conn_id` / `ip` / `all`), file path (selectable text), capture start time, and dropped event count if non-zero. An error string is shown if the capture writer encountered a disk error.
- **Stop all recording banner** — a red banner at the top of the peers tab. Visible when `NodeStatus.CaptureSessions` contains any `Active` entry. Contains a "Stop all" button that dispatches `stopPeerTrafficRecording scope=all` via `CommandTable.Execute()`.

Capture sessions live in a dedicated `map[domain.ConnID]service.CaptureSession` field on `NodeStatus` — separate from `PeerHealth`. This separation guarantees that capture bookkeeping cannot corrupt peer-health rows: capture-start never materializes a peer row, and capture-stop never strips fields from one. The UI derives recording visibility by looking up the peer's `ConnID` in that map.

State is seeded from `ProbeNode` at startup — `captureSessionsFromFrame` extracts one `CaptureSession` per `fetch_peer_health` entry whose `Recording` flag is set — and kept live via two ebus topics published from `traffic_capture_bridge.go`:

- `TopicCaptureSessionStarted` inserts a `CaptureSession` keyed by the event's `ConnID` with `Active=true`, `FilePath`, `StartedAt`, `Scope`, and `Format` copied from the event. Unknown/empty `Format` falls back to `domain.CaptureFormatCompact`. A restart on the same `ConnID` overwrites any lingering stopped entry so diagnostic counters reset.
- `TopicCaptureSessionStopped` marks the matching entry `Active=false`, stamps `StoppedAt` from the monitor's injectable clock, and records the terminal `Error` / `DroppedEvents`. Stopped entries linger for `NodeStatusMonitor.captureRetention` (default 60 seconds) so the UI can surface the failure reason after the writer goes away. A stop event for an unknown `ConnID` is logged and ignored — no peer-row side effects.

The lazy TTL sweep runs at the start of every `applyCaptureStarted` and at the end of every `applyCaptureStopped`: entries whose `StoppedAt` is older than `captureRetention` are deleted in-place. There is no background goroutine — retention is bounded by the frequency of capture-handler invocations, which is acceptable because a stopped session only matters to the UI while the user is still looking at it.

The `CaptureSessionStarted` payload carries the overlay identity envelope (`Address`, `PeerID`, `Direction`) so the UI can still label a recording when the corresponding `PeerHealth` row has not yet arrived — the label is read directly off the `CaptureSession` rather than from a cross-referenced peer row. This removes the earlier class of bugs where capture-only placeholder rows survived after stop, accidentally graduated via address-scoped traffic events, or silently overwrote real health state.

The payload contract permits an empty `Address` when the publisher could not resolve the connection (torn down between `StartCapture` and the publish, or never tracked). The session is still stored on `NodeStatus.CaptureSessions` so the writer stays visible to the "Stop all recordings" path, but the desktop fallback treats such sessions as unlabeled: `captureHasIdentity` returns false when both `Address` and `PeerID` are empty, and `mergeCapturesIntoPeers` / `countUniquePeers` / `countConnectedPeers` all skip them. Without this gate, unresolved captures would render as blank peer cards and all collapse into a single phantom entry under the empty-string dedup key (`peerIdentityKey("", "") == ""`), inflating `known_peers` / `connected_peers` by exactly one regardless of how many unresolved captures are active.

`mergeCapturesIntoPeers` reconciles each active capture against `peers` with three ordered rules: (1) an existing row with the same `ConnID` is authoritative and the capture is skipped; (2) otherwise, if a `ConnID=0` address-level placeholder (seeded by `applySlotStateDelta` or `applyPeerPendingDelta`) shares the capture's `Address`, the placeholder is promoted in place — `ConnID`, `Direction`, and `Connected` come from the capture, while `SlotState`, `PendingCount`, and any already-observed `PeerID` are preserved; (3) otherwise a fresh synthetic row is appended via `synthesizePeerHealthFromCapture`. Promotion prevents the split-state duplicate where a slot-only placeholder and an orphan capture for the same peer would render as two separate cards until a later health delta reconciles them. The function still honors the "does not mutate the caller's slice" contract via copy-on-write: the input slice is cloned the first time a promotion is required so diagnostic snapshots keep reading the original placeholder unchanged.

---

## Русский

### Обзор

Desktop UI построен на [Gio](https://gioui.org) — кроссплатформенной immediate-mode GUI библиотеке для Go. UI-слой тонкий: читает состояние из `DMRouter` через атомарные снимки и делегирует всю бизнес-логику в сервисный слой.

### Локальная идентичность сообщения

Metadata сообщений, виджеты строк, чипы реакций, запомненные пути изображений,
выбор картинки в viewer и состояние jump/highlight используют полный
локальный `MessageRef{Topic, ID, Sender, Recipient}`. Для DM topic равен `dm`.
Входящее и исходящее сообщение одной переписки могут иметь одинаковый ID;
выделение текста, меню, изображение или удаление одной строки не подменяют
другую. Проверки устаревшего reply/menu и очистка после удаления сравнивают
точный ref. Вкладка Files передаёт ref трансфера между peer и через
асинхронные download/cancel/restart/удаление локальной копии.

Wire-поля `reply_to`, селекторы delete/reaction и `file_id` файловых команд
не меняются. Цитата только с ID разрешается, лишь когда в активной переписке
есть один различный ref для этого ID; неоднозначная цитата не получает
угаданную цель или jump. Composer сохраняет точный ref выбранной строки,
а валидация send/delete/reaction отказывает, если wire-селектор не может
однозначно назвать цель. Это не добавляет различение конфликтующих payload
одного ref или новый wire-протокол. Ограничения хранения и импорта вложений описаны в
[локальной идентичности трансфера](protocol/file_transfer.md#локальная-идентичность-трансфера).

### Иерархия компонентов

```
Window (Gio event loop)
  ├── Header (бейдж обновления)
  ├── Sidebar (карточка контактов)
  │   ├── Карточка «Мой identity» (fingerprint, полный адрес с переносом, число известных identity)
  │   │   └── Оверлей сведений об identity
  │   │       ├── QR-ссылка контакта + полный адрес
  │   │       ├── Действия «Скопировать identity» / «Поделиться контактом»
  │   │       └── Центрированная модалка на desktop; непрозрачный полноэкранный вид в compact-режиме
  │   ├── Поиск identity (короткий визуальный hint, расширенный accessibility label)
  │   ├── Список известных identity (из peers роутера)
  │   │   └── Аватар присутствия (зелёный/серый/контурный) + время последнего online
  │   └── Контекстное меню (правый клик, долгое удержание 500 мс или кнопка ⋯ на карточке: копировать, псевдоним, удалить)
  ├── Область чата
  │   ├── Список сообщений (скроллируемый)
  │   └── Пузыри сообщений (со статусом доставки)
  │       ├── Автор + дата (ДД.ММ.ГГГГ ЧЧ:ММ)
  │       ├── Цитата ответа (если ответ): отправитель · дата + текст
  │       │   └── Клик прокручивает к оригинальному сообщению
  │       ├── Тело сообщения (выделяемый текст)
  │       ├── Карточка файла, с превью для вложений-изображений
  │       │   └── Клик открывает просмотр изображения на всё окно
  │       ├── Чипы реакций (настоящее состояние по этому сообщению)
  │       ├── Статус доставки (отправлено/доставлено/прочитано)
  │       └── Контекстное меню (правый клик, долгое удержание 500 мс или кнопка ⋯ на пузыре)
  │           ├── Пилюля быстрых реакций над карточкой (7 эмодзи + «ещё»)
  │           │   └── Панель эмодзи в режиме реакции (Escape возвращает к пилюле)
  │           └── Ответить, Копировать, Удалить
  └── Карточка ввода
      ├── Отображение получателя
      ├── Баннер предпросмотра ответа (при ответе)
      ├── Поле ввода (однострочный текст выровнен по вертикали, вертикальная скрепка, выбор эмодзи, встроенная кнопка отправки)
      │   └── Выбор эмодзи (категории, поиск по ключевым словам с выравниванием по лупе, недавние)
      ├── Строка статуса (обратная связь по отправке/удалению/синхронизации)
      └── Нижняя строка (гибкий статус защищённой сети со щитом, toolbar-кнопка консоли с иконкой графика в той же desktop-строке до 360dp, на всех платформах)
```

**Редактирование черновика.** В поле сообщения `Ctrl+A` выделяет весь текст,
`Ctrl+C` копирует выделение, `Ctrl+X` вырезает его, а `Ctrl+V` вставляет
содержимое буфера. В русской раскладке работают те же клавиши (`Ф`, `С`, `Ч`, `М`).
На macOS можно использовать и Cmd. `Shift+Enter` добавляет новую строку.
При переходе в другой чат или отправке сообщения история правок сбрасывается.
У каждого чата сохраняется свой неотправленный черновик.

**Вставка файла на компьютере.** Скопируйте один непустой локальный файл
в файловом менеджере, щёлкните в поле сообщения и нажмите `Cmd+V` на macOS
или `Ctrl+V` на Windows и Linux. Файл заменит текущее вложение в черновике.
Набранный текст сохранится как подпись. Проверьте имя файла и нажмите кнопку
отправки или Enter.
Путь, скопированный как обычный текст, останется текстом. В Linux для вставки
файла нужен `wl-paste` (Wayland) или `xclip` (X11). Также можно воспользоваться
скрепкой.

Пикер эмодзи немодальный. При открытии и выборе эмодзи фокус
остаётся в редакторе сообщения; `Escape` и системный `Back`
сначала закрывают пикер, а не чат или Activity. При сенсорном вводе пикер
скрывает экранную клавиатуру без потери фокуса. Команда показа гасится только в layout
открытия: тап по тексту сообщения при открытом пикере снова поднимает клавиатуру. При закрытии
восстанавливается состояние до открытия независимо от того, была ли кнопка нажата пальцем или мышью,
а поисковый запрос и позиция прокрутки сетки сбрасываются: переживший закрытие
запрос открывал бы пикер на одной ячейке без подсвеченной категории, и
объяснял бы это только мелкий текст в поле, на которое никто не смотрит. При
открытии ряд чипов подскролливается к выбранной категории — иначе прокручиваемый
ряд не подсвечивает ни один из чипов, которые в нём поместились.
Поиск глобальный по всем категориям и совпадает с началом ключевого слова;
каждая запись каталога имеет свои английские и русские имена. Поэтому `piz`
уже находит pizza, но произвольная подстрока в середине слова не даёт ложного совпадения.
При активном глобальном запросе категория не подсвечивается. До 12 недавних эмодзи
хранятся в desktop-настройках: быстрые выборы объединяются в одну запись,
ожидающий снимок сохраняется при завершении, а при следующем запуске список восстанавливается.

**Карточка композера рисуется по размеру своего содержимого.** Раньше её
высота считалась заранее — хром плюс редактор плюс пикер, — и ровно этим
размером карточка и закрашивалась, тогда как содержимому внутри ничто не
мешало потребовать больше. Когда оно требовало, содержимое рисовалось за
нижней границей, поверх рамки: при вложении файла контур оставался разорван,
потому что чип занимает 44dp, а хром резервировал под него 40. На узком
экране в ту же арифметику упирается перенос шапки. Высоту, записанную рядом
с тем, чьей высотой она является, невозможно держать в согласии с ним —
поэтому её больше нет: каждый слой закрашивается под тем размером, который
содержимое заняло (`ui.Filled`).

Ряды над редактором по той же причине **измеряются**. Их высота — то, от чего
считается бюджет редактора и эмодзи-пикера, поэтому оценка, не дотягивающая до
них, не перестаёт быть неверной оттого, что карточка стала рисоваться честно:
она переезжает с рамки на резерв футера, и композер забирает место, которое
собиралась занять строка состояния. Поэтому `layoutComposerChrome`
раскладывается ОДИН раз, шириной, которую получит внутри карточки, а запись
переигрывается во flex: одна раскладка, один набор обработчиков и высота,
которую бюджеты уже знают. Тот же record-and-replay, каким композер уже
пользуется для футера.

Композер один раз измеряет отрисованный footer и использует его точную
высоту при расчёте пикера. Если остатка не хватает на собственный хром пикера
плюс один ряд эмодзи, поверхность не рисуется вовсе: пикер остаётся открытым,
просит убрать сенсорную клавиатуру и появляется, когда место освободится, —
обрезанная полоса без единой доступной ячейки была бы хуже ожидания. Всё это
время `Escape`, системный `Back` и кнопка пикера продолжают его закрывать:
они обрабатываются вне layout. Клавиша закрытия побеждает тап по тумблеру,
пришедший в том же кадре, — один жест, один результат.

Ряд категорий распределяет чипы по ширине пикера, когда все девять помещаются
в полный размер, и прокручивает их полноразмерными, когда не помещаются, — так
же, как устроена сетка под ним. Альтернатива — ужимать чипы — хуже: при ширине
ряда 140dp иконка становится 15dp, при 40dp — 4dp, наезда нет, но и попасть по
такому чипу нельзя, а горизонтальное место, в отличие от вертикального, не у
кого попросить убиранием клавиатуры. Каждое эмодзи в сетке центрируется по своим
чернилам, а не по строчному боксу: чернила эмодзи заканчиваются на базовой
линии, а нижний выносной элемент шрифта под ней пуст, поэтому центровка бокса
поднимала глиф выше центра ховер-подсветки. Заблокированная отправка показывает
локализованную причину рядом со стрелкой, а не только в accessibility.
Высота редактора и видимость скроллбара считаются из той же высоты
строки 21sp, которую использует отрисовка текста, а предельная высота
округляется вниз до целого числа таких строк, поэтому упёршийся в предел
редактор не показывает верхний срез нечитаемой строки; масштаб высоты строки Gio
явно равен `1`, а не значению 1,2 по умолчанию.

Пока оверлей identity открыт, он владеет клавиатурным фокусом. Сначала фокус
получает кнопка закрытия, Tab и Shift+Tab циклически переключают «Закрыть»,
«Скопировать identity» и «Поделиться контактом», а Escape закрывает оверлей.
Поэтому поиск и поле сообщения под ним не получают текст и сочетания клавиш.
При закрытии с клавиатуры фокус возвращается на карточку «Мой identity».

### Шрифты

Четыре семейства едут внутри бинаря: Go-начертания для латиницы, кириллицы и
греческого, Noto Color Emoji для эмодзи, Noto Sans Arabic для арабского и
SC-начертание Noto Sans CJK для китайского, японского и корейского. Три
встроенных файла зарегистрированы под собственными именами проекта — `Corsa
Emoji`, `Corsa Arabic`, `Corsa CJK`, — а тема просит `Go, Corsa Emoji, Corsa
Arabic, Corsa CJK`. Точное совпадение семейства выигрывает у любого
установленного в системе шрифта, поэтому пользователь видит те глифы, которые
несёт эта сборка.

Системному набору шрифтов не доверено ничего, и каждая половина этого правила
выучена на баге. Первая — эмодзи, о ней ниже. Вторая — арабский, и там с
рендерером всё было в порядке: шрифта просто не было. go-text на Android
сканирует `/system/fonts`, `/system/font` и `/data/fonts` и больше ничего,
поэтому на устройстве, которое держит арабское начертание где-то ещё
(`/product/fonts`, вендорский оверлей, подмонтированный шрифтовой модуль),
шейпер не находил глифа ни для одной арабской буквы и рисовал `.notdef` —
по пустому квадрату на кодовую точку, на весь интерфейс. Китайский на том же
устройстве уцелел только потому, что его CJK-шрифт случайно оказался в
сканируемом каталоге; поэтому он тоже встроен, а не оставлен на эту случайность.

Имя семейства важно не меньше самого файла. `emoji` — это ОБЩЕЕ (generic)
семейство в подсистеме подбора шрифтов, наравне с `serif` и `monospace`, и
таблица подстановок fontconfig заводит под него системный эмодзи-шрифт:
регистрация встроенного файла как `emoji` ставила его в очередь за Segoe UI
Emoji на Windows, и до встроенных байтов дело не доходило. Имя, на которое
никто больше не претендует, снимает эту конкуренцию — ценой того, что для
эмодзи, которого в сборке нет, отката на системный шрифт больше не будет.

У эмодзи-шрифта поверх этого есть вторая причина быть встроенным: системные
шрифты для нашего рендерера не взаимозаменяемы. Gio рисует контуры, SVG и БИТМАПЫ, а всё остальное молча
пропускает, тогда как Windows хранит цветные глифы Segoe UI Emoji в таблице
COLR: на Windows каждое эмодзи выводилось пустым местом, а пары региональных
индикаторов, из которых состоят флаги, откатывались на обычные контуры букв и
показывались как `UA`, `DE` и так далее. Флагов в шрифтах Windows нет вовсе,
поэтому со стороны системы их получить было нельзя.

Значит, файл обязан оставаться БИТМАПНОЙ сборкой (CBDT/sbix). Noto Color Emoji
с Google Fonts — это COLRv1, он вернул бы баг с пустыми эмодзи; битмапная
сборка лежит в репозитории `googlefonts/noto-emoji` как
`fonts/NotoColorEmoji.ttf`. Контракт держат два теста: один читает каталог
таблиц встроенных байтов и отвергает шрифт без битмапной таблицы, второй
шейпит каждое эмодзи пикера и падает на тех, что вернулись как `.notdef`, —
именно шейпинг, а не поиск в `cmap`, потому что флаги это лигатуры двух
региональных индикаторов, а радужный флаг — ZWJ-последовательность.

`TestBundledFontsDrawEveryTranslatedRune` задаёт скриптовым шрифтам тот вопрос,
на котором арабская сборка провалилась: для каждой строки переводов `ar` и `zh`
каждая руна соответствующего письма обязана шейпиться во что-то отличное от
`.notdef`. Вопрос задаётся строкам, которые реально доходят до экрана, а не
образцовому алфавиту, — переводчик, потянувшийся за буквой вне покрытия
встроенного шрифта, падает здесь, а не перед пользователем. Шрифта касаются
только руны того письма, ради которого он встроен: латиница и глаголы формата,
подмешанные в те же строки, — забота Go-начертаний.

CJK-файл намеренно одно начертание. `.ttc` с десятью языковыми вариантами
заставил бы разбирать на старте все десять ради одного, а варианты отличаются
не покрытием, а тем, какую форму выбирают по умолчанию, — поэтому SC-начертание
отвечает и за японский, и за корейский текст. Оба скриптовых файла взяты из
`notofonts/arabic` как `NotoSansArabic-Regular.ttf` и из `notofonts/noto-cjk`
как `NotoSansCJKsc-Regular.otf`.

Сборка коллекции стоит около 30 мс и около 34 МиБ кучи, один раз на процесс,
и почти всё это — CJK-начертание. Плата берётся на старте на любой платформе,
включая телефоны: шейпер Gio принимает коллекцию целиком и не умеет разбирать
начертание в момент, когда его руна впервые понадобилась.

Цена — около двадцати семи мегабайт в каждом бинаре, включая Android-пакет, где
часто хватило бы системных шрифтов. Это плата за одинаковые глифы везде и за
независимость от того, что установлено у пользователя: Linux-десктоп без
эмодзи-шрифта имел ровно ту же проблему с пустыми глифами, а арабский интерфейс
имел её на Android. Каждый шрифт разбирается один раз на процесс, а его face
переиспользуется между окнами — Gio это прямо разрешает; лицензия едет рядом с
ними в `internal/app/desktop/assets/fonts/OFL.txt` — все три под SIL Open Font
License 1.1.

### Направление письма

`layout.Context.Locale` в Gio, по его собственной документации, никогда не
заполняется автоматически, а нулевой `Locale` читается как слева направо.
Цикл кадра заполняет его из языка самого приложения (`textLocale`, `i18n.go`)
до того, как что-либо раскладывается: интерфейс рисуется на языке, который
выбрал здесь пользователь, а не на системном, значит именно о нём и должен
знать шейпер.

`textDirections` содержит только исключения — сегодня один `ar`. Нулевое
значение `system.TextDirection` и так означает слева направо, поэтому язык,
отсутствующий в карте, не может разъехаться со значением по умолчанию, а язык,
добавленный в переключатель без направления, ловится тестом
`TestTextLocaleDirection`.

Локаль решает вопросы текста: где начинается строка, на какую сторону садятся
нейтральные символы и пунктуация, куда едут курсор и выделение в редакторе.
Раскладку она НЕ зеркалит — сайдбар остаётся слева, иконки сохраняют свою
сторону строки, пузыри сообщений сохраняют выравнивание по автору. Зеркалирование
контейнеров — отдельная задача.

Локаль кадра — это значение по умолчанию, а не приговор: в окне живут три вида
текста, и язык интерфейса отвечает только за один из них
(`text_direction.go`).

**Переведённый интерфейс** берёт локаль кадра, и делать с ним ничего не надо.

**Технический текст** языком не является вовсе: identity, адреса `corsa:`,
имена файлов, размеры, таймстемпы, команды и всё, что узел сообщает о себе.
Его фиксирует `leftToRight`, и это не косметика — внутри редактора локаль
решает, куда едут курсор и стрелки, поэтому правка отпечатка в арабском
интерфейсе иначе гоняла бы курсор задом наперёд по строке, в которой нет ни
одного RTL-символа. Переопределения стоят на поле поиска identity, на вводе
консоли, на командной строке истории и её таймстемпе, на подсказках команд, на
URL доната, на подписях осей графика трафика, на имени файла и счётчиках байт в
карточке файла, на чипе прикреплённого файла, на разбивке статуса сети, на
адресе `corsa:` в сайдбаре и в панели identity, на отпечатке над композером, на
таймстемпе и строке доставки в пузыре, а также на подписи и подтверждении
удаления в просмотрщике изображений.

Это листья, а не поддеревья, и намеренно. Переопределение, поставленное на
карточку или панель, дотягивается до переведённых подписей, кнопок и текстов
ошибок, лежащих рядом с данными, — именно так консоль, карточка файла и строка
статуса сети уже однажды потеряли свой арабский.

**Свободный пользовательский текст** принадлежит тому, кто его написал, а не
тому, кто читает, поэтому `directedByContent` берёт направление из самого
текста: тело сообщения, черновик композера, алиас контакта, поиск эмодзи и
реакций, превью в сайдбаре, имя контакта, цитата ответа и превью
неотправленного. Арабское сообщение читается справа налево в английской
сборке, английское — слева направо в арабской.

`directedByContent` отвечает и всюду, где обе категории приходят одним и тем же
путём, — а таких мест больше, чем кажется. Через `layoutSelectableText` идут и
адреса пиров, И переведённая meta-строка здоровья пира; через
`layoutSelectableOutput` — и сырой вывод узла, И переведённое приветствие, с
которого консоль начинается. Info-строки, сводки по пирам и файлам, бейджи
трафика и строка статуса сети — это переведённая фраза вокруг числа. Везде там
правильный решатель — собственный первый сильный символ строки: он ставит
арабское первым и оставляет адрес или счётчик LTR-прогоном внутри. Именно это
сломало бы принудительное направление всего пути в любую сторону.

Эти пути композируют оба хелпера — `directedByContent(leftToRight(gtx), s)`, —
чтобы строка, которая не решает НИЧЕГО, откатывалась к данным, а не к
интерфейсу. В `1.2.3.4:9000` и `4/500 | 996` сильных символов нет вовсе, и
наследование арабского кадра прижало бы их вправо. Это зафиксировано в
`TestDataFallbackComposition`.

Редактор читает локаль из того контекста, с которым ему отдают СОБЫТИЯ, а не из
того, с которым его рисуют, поэтому переопределение обязано стоять до слива
событий — и при этом не дотягиваться дальше самого поля. Этот шов —
`aliasEditorContext`: его берут и слив событий, и строка с редактором, а
заголовок меню, «сохранить» и «отменить» остаются на языке интерфейса. Поиск
эмодзи и реакций выставлен в `SearchWrap` по той же причине — до того, как
пикер разложит свой редактор.

`contentDirection` — правило первого сильного символа из UAX#9 (P2/P3).
«Сильный» — это bidi-класс L, R или AL, читаемый из юникодных таблиц
`golang.org/x/text/unicode/bidi`, а не из списка письменностей, поддерживаемого
руками: такой список ошибается в момент, когда кодируют очередную RTL-письменность,
и ему некуда девать невидимые метки, существующие ровно ради этого вопроса
(U+200E — это L, U+200F — R, U+061C — AL). Текст без сильного символа — пустой
черновик, счётчик байтов, строка арабо-индийских цифр (класс AN) — сохраняет
направление языка интерфейса, а не выдумывает своё.

Ответ — ОДНО направление на виджет, и это грубее UAX#9: алгоритм разрешает
базовое направление на КАЖДЫЙ абзац, поэтому в `hello\nمرحبا` вторая строка
должна стоять сама за себя. Она не стоит: текстовый виджет Gio несёт одну
Locale — `widget.Label` и `widget.Editor` строят один `text.Parameters` на всё,
что в них лежит. ЧИТАЕТСЯ арабская строка всё равно правильно, потому что
go-text разрешает bidi-прогоны внутри этой базы; теряются выравнивание и
сторона, на которую садится завершающая пунктуация. Купить абзац можно только
виджетом на абзац, а для тела сообщения и композера это хуже самого дефекта:
`Selectable` на абзац нельзя выделить и скопировать через перенос строки, а
`Editor` на абзац — уже не редактор. Обе половины зафиксированы в
`TestContentDirection`, чтобы предел не сдвинулся незаметно.

`layout.Context` — значение, поэтому оба хелпера возвращают контекст, а не
меняют существующий: переопределение достаётся своему поддереву и никому больше.

`inReadingOrder` — третий хелпер, и он не про начертание, а про расстановку.
`layout.Flex` ставит детей в том порядке, в каком их отдали, и про направление
не знает ничего, поэтому строка, написанная как «подпись, имя, ID, отпечаток»,
сохраняет эту расстановку и в арабском: подпись брошена слева, имя, которое она
вводит, — справа, а текст flexed-ребёнка уезжает к дальнему краю своей коробки,
потому что RTL-текст оттуда и начинается. Строка при этом ничего не переполняет
— она меряется теми же 68px на любой ширине и любом языке, — она просто
читается наоборот, и это выглядит так, будто поле налезло на карточку вокруг.
Хелпер взяла шапка композера «Message body for: ИМЯ  ID: отпечаток».

Разворот допустим только для строки с симметричными детьми: подписи, значения и
спейсеры, ни у одного из которых нет своей стороны. Строке с иконкой, которая
обязана остаться на ведущем крае, или с односторонним отступом нужно
собственное решение, и отдавать её сюда нельзя. Поэтому хелпер применяется
построчно, а не ко всем `Flex` пакета, — и поэтому контейнеры, перечисленные
выше как НЕ зеркалимые, по-прежнему не зеркалятся.

### Общие компоненты интерфейса

Семь частей интерфейса — отдельные компоненты, а не сборка на каждом месте
использования, и лежат они в собственном пакете `internal/app/desktop/ui`. Они
пришли из `docs/design/CHANGES.md` и `CHANGES1.md`; те файлы — задание
дизайнера и перегенерируются целиком, поэтому реализация описана здесь, где
следующий экспорт её не затрёт.

Граница пакета и есть смысл. Каждый из компонентов начинался методом на
`*Window`, то есть мог дотянуться до любого состояния окна. Теперь компонент
получает `ui.Kit` — тему и иконку — и свои аргументы, а всё остальное запрещает
компилятор: «компонент», которому нужен список пиров, — это экран, и вот это
теперь так и говорит.

`ui.Chip` — скруглённая кликабельная заливка под пилюлей вкладки,
toolbar-кнопкой и строкой попапа, `ui.Filled` — скруглённая заливка под всем
этим плюс карточка попапа. Оба появились потому, что заливка по
`Constraints.Max` покрывает место, которое виджету ПРЕДЛОЖИЛИ, а не которое он
занял: отсюда непрозрачная полоса вниз по окну консоли под открытым меню
вкладок и прямые углы у всех пилюль — скругления оказывались за пределами
внешнего клипа. Чипы идут через `widget.Clickable`, а не `material.Clickable`,
и тем самым теряют Material-ink: его hover-заливка обрезается прямоугольником и
вылезала четырьмя светлыми точками по углам скруглённой пилюли, а ripple давал
белое кольцо на каждый клик. Ни того, ни другого в макете нет.

Таких в приложении два, и различаются они только привязкой: меню вкладок
консоли висит под правым концом полосы, а лукап языка на вкладке «Настройки» —
под левым краем кнопки внутри прокручиваемой секции. К какому краю привязываться,
решает вызывающий; подрезка (`MenuPopupAnchorX`) не даёт ни одному вылезти за
область, в которой он рисуется.

**Checkbox** (`checkbox.go`) — переключатель вкл/выкл. Не `material.CheckBox` —
по той же причине, по какой чип не `material.Clickable`: Material-ink рисуется
по прямоугольному клипу и вылезает светлыми точками по углам и мигающим
кольцом, которых в макете нет. Вместо этого он берёт палитру чипа, и отмеченный
флажок читается тем же «выбрано», что и активная вкладка или строка меню. Цель
нажатия — вся строка, включая подпись: в коробку 18dp трудно попасть пальцем, а
смотрит пользователь именно на подпись. Вторая, приглушённая строка под
подписью (`Note`) несёт последствие включения.

**Modal shell** (`modal_shell.go`) — любое модальное окно: подложка, карточка,
шапка с заголовком и кнопкой закрытия, правила размера. На нём identity-панель
и консоль. Подложка накрывает всё окно и съедает КАЖДОЕ нажатие по себе, и это
две разные гарантии: нажатие мимо карточки закрывает модалку, а нажатие по
пустому месту самой карточки (padding, зазор под коротким содержимым, весь
экран на телефоне) не доходит ни до модалки, ни до приложения под ней. На
desktop размер — либо карточка 384×520dp по центру (identity), либо окно минус
6dp по краям (консоль); в компактной раскладке модалка занимает весь экран, без
рамки и радиуса.

**Круглая кнопка с иконкой** — один компонент (`RoundIconButton`) под всеми
круглыми контролами, которые макет рисует как одно и то же: кнопка закрытия
модалки и все семь кнопок просмотрщика изображений. Круг 44dp с рамкой 1dp,
два состояния — обычное и под курсором — плюс недоступный вид на 40%, который
сохраняет своё место в ряду и не оборачивает `Clickable` вовсе, так что не
подсвечивается и не принимает нажатие. Рамка рисуется внешним кругом с залитым
поверх внутренним, а не обводкой: `clip.Stroke` кладёт линию ПО ЦЕНТРУ пути,
половина уходит за границы кнопки, а `widget.Clickable` обрезает ровно по ним.
Клавиатурный фокус подсветку НЕ включает: identity-панель отдаёт фокус своей
кнопке закрытия сразу при открытии, и подсветка по фокусу оставляла именно её
навсегда в hover-состоянии, пока остальные реагировали на мышь.

Просмотрщик сначала рисовал свои круги сам — и именно так остался вообще без
hover: компонент, скопированный на глаз, — это компонент, чьи состояния
скопированы на глаз. Теперь различается только палитра: у деструктивной кнопки
удаления своя пара, у остальных общая.

**Toolbar button** (`toolbar_button.go`) — кнопка консоли в футере. Ширина по
содержимому, иконка с любой стороны, активна пока открыта поверхность, которой
она владеет. У неё был второй потребитель — выбор языка в шапке, — пока тот не
переехал на вкладку «Настройки» в консоли.

**Menu popup** (`menu_popup.go`) — выпадающее меню (вкладки консоли, не
поместившиеся на узкую полосу) и строки, из которых оно собрано. Компонент —
это карточка и подложка; куда карточку поставить, решает вызывающий.

Именно подложка делает так, что нажатие по пустому месту закрывает меню, а не
выбирает то, что под ним. Поймать нажатие и затемнить фон — разные задачи, и
дизайн описывает их раздельно.

Карточка обжимает содержимое в обе стороны. Высота ограничена местом под якорем
и дальше прокручивается, но никогда не растягивается до него; ширина либо берётся
из ограничений, либо измеряется по самой широкой строке, и все строки затем
раскладываются на эту ширину, чтобы две строки в одной
карточке не вышли разного размера. Скроллбар рисуется поверх строк, а не
резервирует жёлоб, — по умолчанию в Gio наоборот, и карточка выглядела
кособокой.

Фон маленького выбираемого элемента — пилюли вкладки, toolbar-кнопки, строки
попапа — общий (`chipFill`): макет описывает каждый из них через остальные.
Цвет текста в неактивном состоянии не общий: полоса вкладок намеренно тусклее.

Тени карточки модалки и попапа не реализованы. В Gio нет примитива box-shadow,
а имитация слоями рисуется поверх подложки и выглядит хуже, чем её отсутствие.

**Компоновка чата.** При ширине меньше 600 dp кнопка «Назад» возвращает
из чата к контактам. В двухколоночном режиме «Мой identity» остаётся над
списком. Статус сети и консоль находятся под редактором, контакты занимают
всю высоту слева. Кнопка консоли и статус сети стоят рядом, если ширины
хватает для переведённой надписи и счётчиков, даже в режиме одного чата.
Шапка, история, поле ввода и панель сети лежат на общем фоне. У статуса
отправки и уведомления PQ отдельные подложки.
В шапке видны название чата и статус контакта.
У PQ и ID общая рамка и отдельные области нажатия. Полный ID показывается
в одну строку, когда хватает места. На узком экране многоточие заменяет
середину адреса. Нажатие на адрес открывает полную карточку. Кнопка PQ открывает меню контакта и отражает состояние
ключа, включая конфликты, понижение версии и ожидание. Защиту конкретного
сообщения показывают значок слоёв и меню этого сообщения.

**Пузырь сообщения** (`message_bubble.go`). Входящие сообщения выровнены
слева, исходящие справа. Их различают заливка, рамка и форма нижнего угла.
Ширина обычного текста ограничена 80% строки и 520 dp. Цитаты и файлы могут
занять больше места на узком экране. Кнопки действий с файлом переносятся
на следующую строку. Внутри идут цитата, необязательная шапка, выделяемый
текст или карточка вложения, затем реакции. Статус и меню располагаются
рядом с коротким текстом или под ним. Реакции помещаются в строку статуса,
пока хватает места. Если их много, они переносятся в пределах ширины
карточки файла. При измерении каждый компонент
обрабатывает ввод один раз. Переход по цитате подсвечивает сообщение
поверх обычной заливки.

**Строка статуса** (`ui.MessageStatusRow`). Число слоёв, время сообщения и
квитанция исходящего читаются слева направо во всех локалях. При доставке
в ту же минуту остаются только галочки. В остальных случаях видны время
доставки и дата, если локальный день отличается. Дата и разделитель
непрочитанных входят в строку следующего сообщения, поэтому индексы списка
совпадают с индексами сообщений. Меню показывает автора, дату и время,
полный ID собеседника.

**Значок защиты** (`protection_mark.go`; отображение — в
`desktop/message_protection.go`) говорит, что сообщение прочитано из-под
нескольких слоёв шифрования: иконка 14dp и сразу за ней точное число слоёв
цифрами Caption, обе одним цветом. Для двух слоёв — форма Material `layers`;
для трёх и больше — трёхлистовая иконка в той же 24-сетке (ромб над двумя
лентами-шевронами, промежуток и толщина ленты 2 единицы по линии x = 12, все
грани с наклоном `layers` 5.5/9). Обе иконки заливаются через `clip.Path`
(`layoutLayerIcon`) ровно тем цветом, которым нарисованы цифры. Material-глиф
не рисуется через `widget.Icon`: тот растеризует через палитру, переведённую в
линейный свет, и показывает результат как sRGB, — иконка выходила заметно
темнее числа рядом. Цвет — цвет строки статуса, `ui.MessageStatusColor()`
(`#6e82a0` с альфой 180), для любого происхождения (`ui.ProtectionMarkColor`,
решение владельца от 13.12.2026): значок поясняет сообщение так же, как
галочки и время, а собственный оттенок делал его самым громким в пузыре.
Профиль из реестра и собственный различаются заголовком в меню, а не цветом;
второго сейчас не порождают никакие данные — конструктора профилей ещё нет.
Значок не зависит от статуса доставки: он рисуется при любом статусе и у
входящих тоже.

Что говорит значок, берётся из `service.DirectMessage.Protection`
(`domain.MessageProtection`): защита, под которой сообщение прочитано; её
заполняют все пути чтения (история, live-событие, сайдбар) и эхо отправки.
`describeProtection` превращает её в представление из двух частей: ЗАГОЛОВОК на
языке интерфейса — какого рода защита, и СТРОКИ АЛГОРИТМОВ, из которых она
состоит, по одной на слой, от внутреннего к внешнему.

Собственное сообщение несёт значок того, что его отправка действительно
запечатала: два слоя — для контакта, чей ключ известен и запинен, классику — для
контакта без слоя ([protocol/layered-encryption.md](protocol/layered-encryption.md)
§19). Текстовое сообщение, которое шлюз защиты удержал, остаётся в переписке:
строка доставки его пузыря показывает `chat.status.awaiting_key` (`awaiting key`
/ `ожидает ключ`), в поле ввода ничего не возвращается, а заголовок считает его
среди сообщений, ещё ждущих доставки. Когда ключ станет известен, оно
отправляется на своём месте, и строка переходит к «в очереди» или «отправлено»,
как у любого своего сообщения (§20). Сообщение, которое завершилось без
доставки, — ожидающая строка не открылась, получатель выключил личные
сообщения, узел получателя его отверг (`layer_rejected`), сборка получателя
больше не читает слой (`unreadable_by_recipient`), за него так и не
расписались (`no_signed_receipt`), или любой другой конечный вердикт,
объявленный как
`message.undeliverable`, — показывает один из двух статусов, смотря по тому,
уходило ли оно в сеть (`domain.UndeliverableReason.ReachedNetwork`):
`chat.status.not_delivered` (`not delivered` / `не доставлено`) для
`layer_rejected`, `unreadable_by_recipient`, `no_signed_receipt` и для вердикта
без сохранённой причины, `chat.status.not_sent` (`not sent` / `не отправлено`)
для `pending_open_failed`, `recipient_refused_dm` и `file_missing`. Сама
причина — в меню сообщения (см. «Постквантовая защита» ниже). Роутер ставит
вердикт на пузырь сразу после объявления. Анонс файла удерживается так же: его карточка остаётся в
переписке со строкой доставки `chat.status.awaiting_key`, а вкладка файлов
показывает его передачу как `console.file.state.awaiting_send` (`Awaiting key` /
`Ждёт ключ`) — файл сохраняется, но ничего не раздаётся, пока анонс не ушёл.
Когда ключ станет известен, анонс уходит на своём месте в очереди; если к этому
времени его файла уже нет, он завершается `chat.status.not_sent` (причина
`file_missing`). Удержанное сообщение — не неудачная отправка, поэтому подписи
в строке статуса для него нет. Подписи неудачных отправок — одна таблица в
`window.go` (`sendFailureCaptions`): подпись выбирает первая запись, чью ошибку
оборачивает неудача.

| Состояние | Значок | Заголовок (en / ru) | Строки алгоритмов |
| --- | --- | --- | --- |
| только классический слой (классический конверт dm-v1, любое сообщение dm-v2) | нет | `Encryption: P2P, no PQ` / `Шифрование: P2P, без PQ` (`chat.protection.header.classic`) | `X25519 + AES-256-GCM` |
| встроенный профиль (сейчас профиль 1 = классика + ML-KEM-768) | число, цвет статуса | `Encryption: P2P, post-quantum` / `Шифрование: P2P, постквантовое` (`chat.protection.header.builtin`) | `1 · X25519 + AES-256-GCM`, `2 · ML-KEM-768` |
| свой профиль (данные его пока не порождают) | число, цвет статуса | `Encryption: P2P, custom profile “%s”` / `Шифрование: P2P, свой профиль «%s»` (`chat.protection.header.custom`) | по нумерованной строке на слой |
| не определено | нет | `Encryption: unknown` / `Шифрование: не определено` (`chat.protection.unknown`) | нет |

Слои и их порядок берутся из реестра профилей (`LayerProfileID.Layers()`), а не
из сообщения; номер профиля не показывается. Строка нумеруется, только если
слоёв больше одного: номер — позиция слоя, и последний номер равен числу на
значке. Имена алгоритмов не переводятся — `X25519 + AES-256-GCM` это
классический слой dm-v1 (`domain.LayerKindClassic`), `ML-KEM-768` — внешний, —
и все точки возможного переноса внутри строки закрыты неразрывными пробелами и
символами word joiner: меню при переносе не разорвёт имя по дефису или вокруг
« + » и не оставит номер позиции в конце строки. Плюральных ключей у защиты в
каталоге нет: число слоёв словами не пишется, оно читается по нумерации и
значку. Профиль, слой которого эта сборка назвать не может, показывается как
«не определено», а не как то, чем он, возможно, не является.

`protectionView.text()` склеивает заголовок и строки через перенос строки; этот
один текст — подсказка значка и его семантическое описание. До читателя он
доходит тремя путями. На desktop-сборке у значка `component.TipArea` с
`component.PlatformTooltip`, как у бейджа `dht` в консоли; подпись подсказки
переносит строку по `\n`, поэтому в ней заголовок и под ним по строке на
алгоритм. Состояние — на сообщение, в `msgProtectionTips`, сбрасывается вместе
с `messageSelectables` при смене собеседника и чистится с остальными картами
сообщений, когда сообщение уходит. На телефоне TipArea нет: долгое нажатие на
пузырь открывает меню сообщения, а TipArea пропускает нажатие насквозь и
срабатывает на тот же порог 500 мс — одно нажатие открыло бы и то, и другое. На
всех сборках меню сообщения начинается с блока-заголовка и разделителя под
ним: иконка значка, если он есть, — БЕЗ числа, его и так дают пронумерованные
строки алгоритмов ниже (`ui.Kit.ProtectionMarkIcon`, для экранного диктора та
же фраза, что у полного значка; решение владельца от 13.12.2026), — 6dp и
заголовок цветом заголовка (Caption `#8c9bb2`); ниже, через 2dp, каждая строка алгоритма — Caption того же
размера, но моноширинным шрифтом адреса из шапки чата (`monoTypeface`, Go Mono)
и цветом пунктов меню (`contextMenuItemColor`, `#f5f7fa`): алгоритм — это
содержание, о котором говорит заголовок, и читается он посимвольно. Строки
алгоритмов идут слева направо в любой локали, как строка статуса, чтобы номер
не оказался в дальнем конце строки. Блок не нажимается и не входит в фокусное
кольцо меню. Только там различаются классическое сообщение и сообщение с
неопределённой защитой: значка нет ни у того, ни у другого.

Каждая строка блока и каждый пункт под ним начинают ЧЕРНИЛА в одной колонке —
на краю содержимого, в 12dp от края карточки (`ink_alignment.go`). Коробок на
одном краю мало: иконка нарисована с отступом 3 единицы в своей 24-сетке
(`ui.ProtectionMarkLeadingInkPx`), а у каждого глифа свой боковой отступ,
который читается из шейпера (`leadingInkPx`), поэтому строка заголовка, каждая
строка алгоритма и каждый пункт (`contextMenuItem`) сдвигаются назад на свою
величину и получают ровно столько же места. Только слева направо: у строки
справа налево чернила начинаются с другого конца. Запрос ширины карточки
считает каждую строку за вычетом её сдвига. Тест рендером проверяет первую
колонку чернил каждой строки на плотностях 1, 1.5, 2 и 3.

Карточка просит 180dp или столько, сколько нужно блоку, чтобы заголовок и каждая
строка алгоритма уместились в одну строку (`msgMenuWantWidthPx`), — что больше.
Внутри имён алгоритма разрывов нет, поэтому узкая карточка переносила бы строку
не по пробелу, а посреди имени («AES-256-GC» и ниже «M»). Запрос по-прежнему
урезается до окна в `msgOverlayWidth`.

**Постквантовая защита** (`pq_message.go`, `pq_contact.go`, `pq_state.go`,
`pq_dialog.go`, `pq_layout.go`) — то, что окно показывает и предлагает о
постквантовом слое контакта сверх значка; протокольная сторона —
[protocol/layered-encryption.md](protocol/layered-encryption.md), «What the
interface shows». Всё здесь читает защиту контакта как
`service.ContactProtectionView` (`DesktopClient.ContactProtection`): политику,
обязателен ли слой и с какой записи, проверенный ключ, понижение версии,
конфликты ключа, пометку «без PQ, пока нет ключей», а для каждого сообщения,
ждущего ключ, — почему оно ждёт (`domain.LayerWaitReason`) и можно ли автору
отправить его без слоя. Чтение идёт вне UI-горутины (`readContactProtection`);
его запускает кадр, когда меняются ждущие или завершённые сообщения открытой
переписки, когда открывается меню, и для всех закэшированных контактов после
выбора автора или после того, как пометка снялась сама
(`TopicContactClassicMarkEnded`). Пока ответа нет, ничего не предлагается.
Каждое своё сообщение несёт `OwnNote` (`domain.OwnMessageNote`): почему оно ушло
без слоя (`domain.ClassicSendReason`, сохраняется при отправке), запечатано ли
оно под оспоренным ключом, и сохранённую причину, по которой оно завершено
недоставленным.

| | Где | Когда |
| --- | --- | --- |
| A. статус | строка статуса пузыря | `ожидает ключ`, пока ждёт; `не доставлено` / `не отправлено` после завершения (выше) |
| B. пояснение | меню сообщения, строки Caption под блоком защиты, цвет заголовка, с переносом | причина ожидания своего сообщения (`chat.protection.why.<причина>`, `behind_earlier_message`, если оно не голова очереди, ничего — для головы, которая вот-вот уйдёт, `awaiting_key` до ответа чтения); причина завершения; под заголовком «без PQ» — классическая причина (`chat.protection.classic.<причина>`); конфликт ключа; `Файл: P2P, без PQ` у любого сообщения с файлом |
| C. пункты | меню сообщения, после «Копировать» | только prefer: `Отправить без PQ` у головы очереди, `Без PQ — это и все предыдущие` глубже в очереди (только если уйти могут все сообщения до него), `Отправить заново без PQ` у текстового сообщения, завершённого `no_signed_receipt` или `unreadable_by_recipient` |
| D. подтверждение | модальное окно | перед каждым пунктом C и кнопкой плашки: заголовок (одиночный или пакетный со счётчиком), тело, абзац о понижении версии, если контакт её понизил; `Отправить без PQ` / `Отмена` |
| E. ждущая очередь | подпись в шапке `· очередь ждёт PQ-ключ` после счётчика ждущих; плашка над полем ввода | пока своё сообщение открытой переписки ждёт ключ; плашка предлагает `Отправить без PQ` (голову, через D), если голове можно уйти, и `Подробнее` (открывает меню головы); под require_layered она говорит `Отправка без PQ отключена в настройках.` и ничего не предлагает |
| F. состояние контакта | меню контакта, под заголовком | `PQ: обязательно`, `PQ: адресат понизил версию`, `Без PQ, пока нет ключей`, `Конфликт ключа: N` с подсказкой — каждое, только если верно |
| G. пометка | пункт меню контакта | пока слой не обязателен: `Без PQ, пока нет ключей` (сначала спрашивает, модально) / `Снять «без PQ»` (сразу); когда контакт публикует ключ, пометка снимается сама, и строка статуса говорит об этом |
| H. снятие требования | пункт меню контакта `Снять требование PQ…`, модально | пока слой обязателен: просмотр (`PQ обязателен с записи №N · Ключ проверен · Конфликтов ключа: N`), тело, галка `Понимаю: новые сообщения могут уйти без PQ.`, затем `Снять требование`; устаревший просмотр отвергается, и его просят посмотреть ещё раз |
| I. уведомление | разовое модальное окно | после запуска, который мигрировал существующую базу через формат layered-delivery (`migrations.CrossedLayeredDelivery`), отмечено в настройках (`layered_delivery_notice`: `due` → `shown`); на свежей установке никогда; закрытие любым способом считается показом |
| J. строка статуса | строка статуса контакта | `Отправлено без PQ.` после D; автоснятие пометки; `Требование PQ снято.` после H |

Каждый выбор — явное действие автора и касается только того, что он называет:
отправка без слоя помечает в хранилище выбранные сообщения, от головы до
выбранного (`chatlog.MarkSendWithoutLayer`), а отправляет их по порядку штатная
выгрузка очереди — второго пути отправки нет; повторная отправка — НОВОЕ
сообщение с новым id и `retry_of` на оригинал, отправленное без слоя, оригинал
остаётся как есть. Под require_layered ничего из этого не предлагается, и
сервис отвечает отказом `domain.ErrSendWithoutLayerRefused`. Снятие требования
идёт через внутрипроцессные команды окна `previewContactLayerReleaseUI` /
`confirmContactLayerReleaseUI` (`TransportInProcessOnly`, проверяется до
вызова) — те же обработчики, что у loopback-only пары оператора
([rpc/message.md](rpc/message.md)). Пока открыт диалог защиты, окно под ним
ввода не принимает. Статус помещается в строку статуса телефона (20 знаков
по-русски), а каждый новый пункт меню переносится в своей карточке не больше
одного раза на любом языке; и то, и другое — тесты (`pq_mobile_width_test.go`).

**Прыжок к цитируемому сообщению** (`chat_jump.go`) — то, что делает клик по
цитате: диалог сдвигается так, чтобы цитируемое сообщение оказалось по центру,
и это сообщение подсвечивается примерно на полторы секунды, чтобы глаз нашёл
его среди соседей.

Позиция считается в ПИКСЕЛЯХ, и это стоит записать, потому что предыдущая
версия считала иначе. `layout.List` даёт два способа сказать, где стоит список:
`Position.First` — индекс, `Position.Offset` — пиксели. Старый код их смешивал:
брал высоту клика внутри вьюпорта как долю ПИКСЕЛЕЙ, умножал на
`Position.Count` — число ДЕТЕЙ — и использовал произведение как «сколько
сообщений показать выше цели». Это позиция только если все сообщения одинаковой
высоты. Одно длинное сообщение на пути — и прыжок промахивался на его высоту,
выше или ниже в зависимости от того, с какой стороны от цели оно стояло; а
`Position.Count` брался с предыдущего кадра, то есть описывал то место, откуда
уходим, а не то, куда приходим. Отрицательному `Offset` ничего этого не нужно:
он говорит «оставь столько-то пикселей над целью», а список сам идёт назад по
предыдущим сообщениям, измеряя каждое. Сколько их туда влезет — одно или
девять — дело списка, и ответить на это может только он.

Прыжок длится ровно два кадра. Центрирование требует высоты самой цели, а
высоту сообщения никто не знает, пока оно не разложено, — поэтому первый кадр
ставит верхнюю кромку цели на середину вьюпорта (для короткого сообщения это
уже в пределах половины пузыря) и запоминает, что список для неё намерил, а
второй поднимает её на половину этой высоты. Второй кадр завершает прыжок
независимо от того, пришла ли высота: прыжок, ждущий измерения, выглядит
безобидно ровно до случая, когда список не раскладывается вовсе, и тогда окно
перерисовывается на полной частоте всё это время. Края доделывают собственные
зажимы списка: сообщение среди первых или последних центрировать не на чем, и
«центрируй» вырождается в «настолько близко, насколько позволяет диалог», без
проверок на стороне приложения. Сообщение выше вьюпорта показывается с начала.

Держат это две вещи, и обе пришлось делать дважды, прежде чем они стали верны.
Прыжок владеет позицией списка на кадр ДОЛЬШЕ, чем занимает её установка,
потому что прыжок, снимавший себя в момент записи финальной позиции, оставлял
кадр, который её рисует, без владельца. Раньше это владение сдерживало и
запросы прокрутки в конец — тогда их делало каждое пришедшее сообщение, и
запрос посреди прыжка переносил читателя куда-то и тут же бросал внизу.
Теперь пришедшие сообщения ничего не просят (см. правило читателя ниже).
Конец показывают собственные действия пользователя, и каждое случается в
момент действия, поэтому каждое завершает ещё не устоявшийся прыжок
(`showConversationEnd`): оно новее клика по цитате. Запрос роутера
(`PendingActions.ScrollToEnd`, `applyScrollToEnd`) — это читатель, уведённый
в конец, — открытие диалога, клик по открытому с ждущими непрочитанными, — а
прыжок, оставивший список у цитаты, был бы читателем, которого роутер считает
в конце, без изменения позиции, о котором UI мог бы сообщить. Нажатие
«отправить» показывает конец сразу, на UI-горутине, для текста и для файла —
в композере (`triggerSend`) и по «Повторить» в баннере «не отправлено»
(`retryFailedSends`), что тоже нажатие «отправить», — а не когда ответит RPC
отправки, как было раньше: к тому времени пользователь мог прыгнуть к цитате
или прокрутить вверх, и стаскивание вниз от этого более нового действия и было
ошибкой. Это происходит в момент нажатия, даже если отправка тут же
отклонена (идёт wipe, неизвестны ключи получателя): действие — само нажатие,
что бы ни ответил RPC. Список, прижатый к концу,
показывает сообщение, когда оно приземлится; пользователь, ушедший с тех пор,
остаётся там, куда ушёл. И постановка прыжка запрашивает кадр (`op.InvalidateCmd`),
потому что всё, что он делает, происходит наверху ПОЗДНЕЙШЕГО кадра, а сам себя
никто не планирует: за нажатием обычно идёт отпускание, а отпускание рисует
кадр, — поэтому пропуск был не виден, пока эти два события не приходят вместе.

Третье, что прыжок обязан пережить, — картинки. Миниатюра декодируется в
фоновой горутине и появляется в ПОЗДНЕЙШЕМ кадре, и пузырь, в который она
приезжает, вырастает при этом до 200dp; тот, что вырос ВЫШЕ цели, сдвигает цель
вниз на всю свою высоту, потому что к этому моменту список закреплён на
сообщении выше цели, а не на самой цели, — замерено 582 px при вьюпорте 400, то
есть за пределами экрана, на который цель только что поставили. Поэтому прыжок
перезакрепляется на цели, пока не пройдёт целый кадр, в котором никто не ждёт
картинку; об этом сообщает `chatImagesArriving` из двух мест, которые их рисуют
(карточка файла и цитата, обе через `thumbnailCache.lookup`, а не `get`:
`get` схлопывает «ещё декодируется» в тот же nil, что и «картинки нет»). Запись
`Position.First` обратно на цель каждый кадр делает всё, что выше, неважным по
построению, а не по коррекции.

Зарезервировать место было бы лучше, и сегодня это невозможно: пропорции
картинки известны только после декода, а `file_announce` их не несёт
(`domain.FileAnnouncePayload`), поэтому заглушка была бы догадкой — крупное
смещение поменялось бы на мелкое под каждой недекодированной картинкой в
приложении и навсегда. У удержания есть потолок (`jumpHoldCap`, 600 мс):
декод, который не завершается, не должен владеть списком.

Запись позиции наверху каждого кадра — это ещё и то, что читатель обязан уметь
отобрать, а первая версия этого не позволяла: прокрутка колесом применялась и
отменялась на следующем кадре, снова и снова, пока декодировалась картинка.
Поэтому каждый удерживаемый кадр закрывается вычислением того, где цель ОБЯЗАНА
была оказаться, если списка не трогал никто, кроме прыжка; расхождение с этим
завершает удержание (`noteChatJumpDrawn`).

Предсказывать, а не запоминать — это то, что заняло три попытки. Сравнивать
позицию с запрошенным смещением неверно у краёв диалога, где список зажимает и
цель законно оказывается не там. Сравнивать ответ этого кадра с ответом
прошлого на ТОТ ЖЕ запрос неверно ровно для случая, ради которого удержание и
существует: у начала диалога цель нельзя отцентрировать, пока сверху слишком
мало, а приехавшая выше картинка ДОБАВЛЯЕТ места — тот же запрос тогда законно
даёт другой ответ, и прочтение этого как прокрутки завершало удержание на
единственном кадре, где оно было нужно. Поэтому зажимы предсказываются: какой
из них действует, читается у списка (`Position.First`, вернувшийся в ноль, —
придержало начало; `!BeforeEnd` — конец), а высоты, нужные каждому случаю, —
ровно те, что список намерил: когда действует начало, разложены все дети от
первого до цели, когда конец — все от цели до последнего.

Позиция, которую вычислить нельзя вовсе, — тоже читатель, и это не запасной
вариант, а тот случай, который создаёт полоса прокрутки. `material.List`
двигает список за полосой ПОСЛЕ измерения сообщений и на число ЭЛЕМЕНТОВ
(`widget/material/list.go`, `ScrollBy`), поэтому длинное перемещение попадает
туда, где ни один ребёнок этого кадра не измерен: в отчёте, который это нашёл,
`Position.First` ушёл 47 → 83 и был возвращён на 47. Прочтение «не могу
определить» оставляло перемещение незамеченным; между тем это единственное, чего
прыжок заведомо не делал, — он пишет `First` обратно на цель каждый кадр, и цель
поэтому всегда среди разложенных детей. Что читатель сохраняет, когда удержание
отпускает, — подсветку: сообщение остаётся отмеченным, его просто перестают
догонять.

**Непрочитанные в открытом диалоге** (`chat_reader.go`,
`ui.UnreadDivider`). Сообщение прочитано, когда читатель видел его на экране,
а не когда выбран его диалог — см. «Чтение открытого диалога» в
`docs/dm_router.md`. Половина этого, которая на стороне окна:

- **Пришедшее сообщение не прокручивает.** Сообщение, пришедшее в открытый
  диалог, прокрутку не запрашивает. Читатель в конце там и остаётся, потому
  что `layout.List{ScrollToEnd: true}` держит не-`BeforeEnd` список прибитым
  к последнему ребёнку; читатель, прокрутивший выше, остаётся ровно там, где
  был, а пришедшее видно в сайдбаре как бейдж и превью, как сообщение любого
  другого диалога. Конец диалога по-прежнему показывается при открытии, при
  клике по открытому диалогу с ждущими непрочитанными и при нажатии
  «отправить» (в композере или «Повторить» в баннере). Каждый из этих случаев завершает ещё не устоявшийся прыжок к
  цитате (см. прыжок к цитате выше).
- **Позиция читателя.** Сразу после раскладки списка диалога
  `reportReaderPosition` вычисляет самое новое сообщение на экране и виден ли
  конец (`!Position.BeforeEnd`) и передаёт это в
  `DMRouter.ReportReaderPosition` — только если сменился диалог или позиция,
  потому что вызов берёт мьютекс роутера, а окно рисуется с частотой кадров;
  последний отчёт забывается при смене диалога
  (`resetConversationStateOnPeerChange`), как и позиция списка: её индексы —
  сообщения покинутого диалога, и, перенесённая, она разложила бы новый
  диалог там, где был прокручен старый, а первый отчёт оттуда сообщил бы
  роутеру о читателе, ушедшем наверх, хотя тот не двигался. Нулевая позиция —
  это конец, где открытие и показывает диалог; роутер к тому же просит конец
  ещё при выборе. Самое новое сообщение на экране —
  последний видимый ребёнок (`First + Count − 1`), засчитываемый, только если
  видно не меньше `min(половина его высоты, 48dp)`, иначе — предыдущий.
  Высоты — те, что список намерил для детей этого кадра, снятые в колбэке
  элемента, как у прыжка к цитате. Кадр, на котором полоса прокрутки сдвинула
  список (`ScrollDistance() != 0` — `material.List` применяет его после
  измерения детей, поэтому `Count` и `OffsetLast` ещё описывают прежнее
  место), ничего не сообщает, как и кадр, чей последний ребёнок не измерен;
  следующий кадр разложит этих детей и сообщит. Один случай отвечается до
  этой проверки: диалог, который целиком помещается на экране (`Count`
  равен его длине, `OffsetLast >= 0`), сообщает своё последнее сообщение и
  конец. Его полоса прокрутки прокручивать не может, поэтому
  `ScrollbarStyle.Layout` выходит до `Scrollbar.Update`, и последняя
  дельта перетаскивания остаётся ненулевой кадр за кадром — при обратном
  порядке проверок короткий диалог не сообщал бы никогда. У списка, который
  не помещается, полоса обновляется — с обнулением дельты — на каждом кадре.
  Рисовать ли разделитель над сообщением, решает `unreadDividerAbove`.
- **Разделитель.** Полоса на всю ширину с подписью «Непрочитанные сообщения»
  (`chat.unread_messages`, все шесть языков) стоит над сообщением, которое
  называет `RouterSnapshot.UnreadMarker`, — первым непрочитанным на момент
  открытия или первым из нового «забега» непрочитанных, пришедшего, пока
  читатель был выше. Она рисуется ВНУТРИ элемента списка этого сообщения, над
  пузырём, а не отдельным элементом, чтобы индексы списка оставались
  индексами сообщений: на этом построены и прыжок к цитате, и позиция
  читателя. Цвета — из существующей палитры (полоса `ChipFill(false)`,
  подпись серым цветом автора входящих), одна строка, по центру. Она стоит на
  месте, пока читатель прокручивает отмеченный «забег», и переезжает только с
  началом нового.

**Панель эмодзи** (`emoji_picker.go`) — один компонент в двух местах: под
композером, где выбор вставляется в черновик, и над сообщением, где он
становится реакцией. Режим меняет ровно две вещи: появляется шапка с заголовком
и кнопкой закрытия, и вызывающий закрывает панель после выбора, а не оставляет
открытой. КАТАЛОГА в пакете нет: какие эмодзи существуют, как они называются на
шести языках, какие из них подходят под запрос и какие двенадцать использовались
последними — данные приложения, поэтому фильтрует экран и отдаёт готовый список.
`EmojiPickerChromeHeight` учитывает шапку режима, так что панель реакции
резервирует место, которое композеру не нужно.

Панель композера шириной с композер; панель реакции ставится вручную, и её
ширину нужно задать. Берётся та, в которую влезают семь колонок макета
(`EmojiPickerWidthForColumns`), а не ширина пилюли, которую панель заменяет:
подгонка под пилюлю выглядела аккуратно и стоила колонки — 365dp минус 18dp
рамки и отступов дают шесть ячеек по 52dp, а не семь. В эту ширину входят и 8dp
под скроллбар, а число колонок считается от той же ширины ЗА вычетом жёлоба:
`material.List` забирает жёлоб из строки, которую раскладывает, поэтому «сначала
посчитать, потом зарезервировать» рисует каждую ячейку на пиксель уже, и колонка
теряется на первом же округлении.

Слот категории — скруглённый КВАДРАТ, нарисованный руками, а не через
`material.IconButton`: тот рисует фон эллипсом, и выбранная категория читалась
синей точкой там, где в макете слот радиусом 7dp — та же форма, что у всех
остальных маленьких выбираемых элементов.

Один эмодзи рисует `Kit.EmojiGlyph`, и он отдаёт ВСЮ строку целиком. Отдавать
только ascent правильно для текста и неправильно для эмодзи: тот не стоит на
базовой линии, а сидит на ней верхом. Замеры по встроенному шрифту на 22sp:
строка 27px, базовая линия в 6px от низа, чернила идут от 20.4px над ней до
5.4px под ней. Центрирование 21px ascent центрировало коробку, из которой
чернила вылезают вниз, и опускало каждый глиф примерно на 2.5px ниже середины
ячейки — заметно мимо подсветки под курсором.

Панелей две: один компонент, но два СОСТОЯНИЯ. Обе могут быть на экране
одновременно — меню сообщения открывается поверх композера с уже поднятым
пикером, — и общее состояние склеивало их поля поиска и кнопки сетки; хуже того,
обработчик кликов композера отрабатывает раньше, чем раскладывается оверлей, и
тап, задуманный как реакция, вставлялся в черновик. Общие только недавние: какие
эмодзи человек берёт чаще, не зависит от того, пишет он или реагирует.

Пилюля берёт столько быстрых вариантов, сколько влезает в окно, начиная с
первых: семь из макета требуют 365dp, а поверхность, нарисованную в собственный
размер и поставленную по якорю, никто не обрезает — фиксированный ряд из семи на
телефоне 320dp уносил кнопку «ещё» целиком за правый край. Меньше одного
быстрого варианта — пилюля не рисуется вовсе. Какие слоты нарисованы,
записывается до сборки кольца фокуса — по той же причине, что и ответ «влезла ли
пилюля по высоте».

Окно без пригодной ширины идёт по тому же пути, что и без пригодной высоты:
ничего не рисуется, кольцо фокуса пустое, работают и Escape, и нажатие.
Подложка остаётся — против неё нажатие и закрывает, — но перестаёт ЗАТЕМНЯТЬ:
40-процентная заливка поверх чата, на котором нет меню, читается как зависшее
приложение, а не как ожидание места.

Пол — собственная обвязка карточки меню: `layout.Inset` обрезает вычитание нулём
и возвращает карточку ШИРЕ, чем ей разрешили, — та же ловушка, которую
`menuMinUsableDp` называет для высоты. Складывается она в ПИКСЕЛЯХ из тех же
слагаемых, что рисует карточка, а не переводом их суммы из dp: при 1.5 px/dp
собственные 2×`Dp(1)` + 2×`Dp(6)` дают 22px, а `Dp(14)` — 21, и проверка,
написанная коротко, пропускала окно, где содержимому карточки не оставалось
ничего. Для другой оси то же правило формулирует `emojiPickerChromeHeight`.

Все три поверхности, которые ставит оверлей сообщения — пилюля, панель и карточка
меню, — получают ширину через `msgOverlayWidth` и позицию через
`placeMsgOverlay` (это `placeMenu` плюс тот же отступ 8dp от краёв). По одному
правилу на каждое, потому что половины обязаны сходиться: зарезервировать отступ
при подсчёте быстрых реакций и не применить его при размещении — значит сделать
резерв фикцией, а подогнать под окно пилюлю с панелью, оставив карточке плоские
180dp, — значит увести карточку за край под теми самыми поверхностями, вместе с
которыми она ставится.

Обе плавающие поверхности — пилюля и панель — съедают каждое нажатие по себе
(`SwallowPresses`). Без этого на ввод регистрируются только их интерактивные
виджеты, и нажатие по отступу, по шапке панели или в промежутке между блоками
проваливалось на подложку, задача которой — закрыть: пользователь жал в середину
открытой панели, и она исчезала. Оболочка модалки решает то же самое проверкой
попадания в границы карточки, а поверхность, поставленная офсетом, так не может.

Фильтруются только НАЖАТИЯ, и колеса это тоже касается: область Gio, которая
зарегистрировала `event.Op`, непрозрачна для маршрутизации указателя — всё, что
под ней, не рассматривается ни для какого события указателя, какие бы фильтры эта
область ни объявила. Прокрутить чат сквозь открытый оверлей нельзя, а добавление
`pointer.Scroll` в эти фильтры только выдавало бы им события, с которыми им
нечего делать.

Пилюля вычитывает нажатия и тех слотов, которые нарисовала на ПРОШЛОМ кадре, и
делает это независимо от того, нашлось ли ей место сейчас, — в том числе на
кадре, где из-за нехватки высоты отложен весь оверлей:
список быстрых вариантов пересчитывается под новую ширину раньше, чем читаются
события прошлого кадра, поэтому сузившееся окно убирает как раз тот слот, по
которому нажали, — а нажатие, о котором никто не спросил, Gio выбрасывает в
конце кадра, а не откладывает.

**Поверхности реакций** (`reactions.go`) — пилюля быстрых вариантов,
открывающаяся вместе с контекстным меню сообщения, и ряд чипов под сообщением, у
которого реакции уже есть. Список идёт от начала и обрезается по ширине окна:
семь слотов и кнопка «ещё» дают 365dp, что и влезает в телефон 412dp с инсетами
по 8dp, поэтому на телефоне видно начало списка, а остальное — в одном нажатии
за кнопкой «ещё». Ни одна из поверхностей не знает, ЧТО такое
реакция: им дают эмодзи и счётчики, они сообщают, что нажали. Тень пилюли не
рисуется — по той же причине, что и тени карточки модалки и попапа.

Пилюлю и карточку меню оверлей ставит ОДНИМ блоком, а при нехватке места пилюля
не рисуется вовсе: меню важнее, потому что «Ответить», «Скопировать» и
«Удалить» — единственный способ что-то сделать с сообщением, а пилюля лишь
короткий путь к тому, что меню и так достаёт. Получила ли пилюля место, решается
ДО сборки кольца фокуса, потому что кольцо перечисляет её слоты: кольцо с
элементом, которого нет в кадре, теряет фокус на Frame и вытягивает его обратно
каждый следующий кадр. При открытой панели эмодзи кольцо — только поле поиска и
кнопка закрытия, девять кнопок категорий и ОДИН стоп на всю сетку — ячейка, на
которой стоит клавиатурный курсор: его двигают стрелки, а Enter срабатывает сам,
потому что `widget.Clickable` в фокусе активируется по Return. Сетка одним
стопом, потому что перечислить все ячейки — это минута на Tab; категории все
девять, потому что девять пройти можно, а без них клавиатура застревала в той
категории, на которой панель открылась. Поле поиска поднято вперёд кнопки
закрытия, нарисованной выше него, — то же исключение, что `peerMenuItems` делает
для редактора имени.

Left и Right не уходят со своей строки: шаг по индексу на единицу кладёт курсор
в первую ячейку следующей строки — не туда, куда показывал пользователь. Шаг
вверх за край сетки возвращает в поле поиска, остальные три края не делают
ничего. Всё, до чего дошла клавиатура, — ячейка сетки или чип категории на
слишком узкой строке — подкручивается в видимую область: Gio роняет фокус тега,
которого нет в кадре, и кольцо тогда каждый кадр утаскивало бы фокус на первый
элемент. Кольцо СООБЩАЕТ, куда отправило фокус (`menuFocusState.want` →
`RevealTag`) — тот же контракт, по которому работает `menuScroll`, — а не панель
спрашивает `gtx.Focused`: Gio применяет `FocusCmd` немедленно только пока его
очередь событий не в defer-режиме, так что чтение ответа работает на спокойном
кадре и перестаёт на загруженном. Escape возвращает к пилюле, а не закрывает меню. Панель привязана к ОТКРЫТОМУ МЕНЮ — к указателю, который
кладёт `openMsgMenu`, а не к ID сообщения, — поэтому ни одному из девяти путей
закрытия меню не нужно помнить про закрытие панели. Привязка по ID выглядела тем
же самым и им не была: нажатие по подложке гасит меню и оставило бы ID, так что
повторное открытие меню на том же сообщении поднималось сразу панелью — и с тем
запросом, от которого пользователь ушёл.

Чипы рисуют настоящее состояние. Тап означает «противоположное тому, что у меня
сейчас», и что именно из двух — решает сервис по сохранённому состоянию, а не
экран по чипам: чипы отстают на кадр, и два быстрых тапа, прочитанных с них,
оба решили бы «поставить».

Решение сначала сохраняется и только потом уходит пиру — типом датаграмм
`dm_control`. Отправка намеренно асинхронна: узел собирает пачку тапов в один
кадр примерно через полторы секунды, поэтому UI не блокирует тап на сети и не
сообщает исход отправки. Сообщает он ровно одно — что ПОДТВЕРЖДЕНО: собеседник
не может принимать реакции (`ReactionsSupportOf` → `absent`): его собственный
подписанный ответ или то, что ни одно живое соединение, через которое пошла бы
отправка, не объявило `dm_control`. Такую реакцию никто, кроме автора, не
увидит никогда, а молчание сделало бы её неотличимой от доставленной. «Нет
актуальных сведений» (`unknown`: нет живого соединения, чьё объявление можно
прочитать, и нет подписанного ответа) — другой ответ, и отказом он НЕ
показывается — как и «офлайн», которого он не означает: собеседник может быть
достижим через маршруты. Доступность и очередь — разные вопросы: «реакция в
очереди» можно говорить только когда реакция действительно стоит в очереди
(`QueuedReactionsFor`), а не выводить из доступности. Отсутствие объявления у
соединения не помнится дольше самого соединения, поэтому надпись снимается,
когда оно закрывается.

Реакции пира приходят в горутине шины событий, которой не принадлежит ничего из
состояния окна. Поэтому она поднимает один атомарный флаг и просит кадр, а
перезагрузка происходит в начале следующего layout — в горутине-владельце кэша.
Запись кэша из подписчика — это конкурентный доступ к map, то есть падение
процесса, а не устаревшее значение; `Invalidate()` барьером не является.

Отправка сообщения закрывает все эмодзи-поверхности: пикер композера, пилюлю
реакций, панель над ней и меню сообщения, которому пилюля принадлежит. Отправка
завершает жест набора, а поверхность, пережившая свой жест, — это то, что
пользователю приходится убирать руками, прежде чем он увидит отправленное.
Нажатие, стоявшее в очереди на том же кадре, снимается вместе с ними — как на
любом другом пути закрытия: иначе тап по быстрому слоту в кадре отправки
ответило бы следующее открытое меню, на каком угодно сообщении.

Тап, не доехавший до хранилища, сообщается. Запись может проиграть гонку другому
решению по тому же ключу или упереться в потолок хранения; и то и другое
оставляет чипы ровно как были, поэтому молча закрыть поверхность значит оставить
пользователя с уверенностью в реакции, которой нет.

Открытые вопросы вёрстки — в `docs/design/CHANGES-reactions.md`
§5.

### Консоль

Консоль — модальное окно поверх главного, а не отдельное окно. Экземпляр один
на процесс и создаётся при первом открытии, поэтому история команд и выбранная
вкладка переживают закрытие; подписки ebus и тикер трафика живут только пока
консоль открыта, а временные файлы слишком большого вывода снимаются при
завершении приложения.

Снапшот роутера консоль берёт у родителя, а не запрашивает свой, — иначе
консоль и список контактов рядом с ней могли бы показывать разные поколения
одного состояния.

Открытие консоли переносит клавиатуру в неё. Gio оставляет фокус там, где он
был, — то есть в composer-е, который модалка накрыла: без передачи всё
набранное уходило контакту, которого пользователь не видит, а Enter это
ОТПРАВЛЯЛ вместо выполнения команды. Отложенный запрос «сфокусировать composer»
пока консоль открыта аннулируется — то же правило, что у контекстных меню.

Дальше Tab не выходит наружу, и держится это СТРУКТУРНО: окно под модалкой
раскладывается с отключённым вводом, поэтому там никто не объявляет
key.FocusFilter и обходу Gio доступны только виджеты самой модалки. По той же
причине Window.handleActions при открытой модалке останавливается на первой
строке, и это менее очевидная половина: Clickable.Clicked РЕГИСТРИРУЕТ этот
фильтр, так что одно только чтение кликов Send или Attach оставляло бы их
достижимыми по Tab, как бы их потом ни рисовали, — а Enter на Send отправляет
скрытый черновик. Пока модалка открыта, читается только Back: это фильтр
клавиши, а не виджет, и именно им модалка закрывается на Android. Первая
попытка сделала это так же, как в контекстных меню, — кольцом со списком
элементов, — и здесь так нельзя. В меню четыре строки; во вкладках консоли —
кнопка Copy на каждую запись истории, набор delete/download/restart на каждую
передачу файла, строки донатов и управление записью. Перечисление сделало
недостижимым всё, что в список не попало, а кольцо, отдающее Tab списку
подсказок, выпускало Shift+Tab наружу: фильтр редактора совпадает с Tab без
модификатора. Убирать то, что снаружи, масштабируется; перечислять то, что
внутри, — нет.

Цель фокуса — командная строка на вкладке Console и кнопка закрытия в шапке на
всех остальных: командная строка раскладывается только на одной вкладке, а
выбранная вкладка переживает закрытие, так что консоль может открыться на Peers
или Donate. Сфокусировать виджет, которого в кадре нет, — то же самое, что не
фокусировать ничего: Gio снимет фокус на Frame. Кольцо фокуса у модалки осталось ради одной половины контракта — возврата
клавиатуры при закрытии — и не «драйвится». Переход с вкладки Console и на
неё перенаводит фокус по той же причине, что выше, и запрашивает кадр, который этот
перенос применит: снятый фокус — изменение состояния, на которое никто не
подписан, иначе он ждал бы постороннего ввода. Закрытие возвращает клавиатуру
кнопке Console через восстановление того же кольца: оно ждёт кадр, пока фокус
снимут, и этот кадр запрашивает — иначе закрытие, за которым нет другого
invalidate (Escape или нажатие по подложке), оставило бы возврат висеть до
постороннего ввода.

Escape и системный Back выходят по одному слою за раз и идут одной лестницей:
сначала меню «Ещё» или список подсказок, и только потом сама модалка. Открыт ли
список, решается по тому, что видит пользователь: по непустому списку подсказок
и на той вкладке, которая его рисует. Вне вкладки Console список не
существует — иначе он съедал бы клавишу, а на экране ничего не менялось бы.
Строки списка прокручиваются: панель ровно по высоте строк, а дальше список
скроллится, а не раскладывает хвост нулевой высоты, — именно это позволяло
стрелками выбрать и выполнить команду, которой нет на экране. Перемещение
выделения прокручивает список, только если строка вне экрана, и к ближней
границе видимого участка: безусловная прокрутка делает строку ПЕРВЫМ элементом
списка, а layout.List не рисует ничего до First, из-за чего Down ко второй
подсказке прятал первую. Первая версия спрашивала, есть ли замороженный снапшот или скрыт ли
список, и это наизнанку: у обычного отфильтрованного списка нет ни того, ни
другого, он отвечал «закрывать нечего», и Escape забирал всю модалку; а список,
уже закрытый выбором из него, отвечал «да», съедал нажатие и сбрасывал
редактор, стирая набранную команду. Раньше
они расходились — Back закрывал всю консоль из открытого меню; и ничто открытое
ВНУТРИ консоли не переживает её закрытие — ни меню, ни список подсказок, — так
что заново открытая консоль не восстанавливает поверхность, которой
пользователь не просил. То, что он НАБРАЛ, поверхностью не является и
сохраняется, как и история команд, — в том числе посреди навигации по
подсказкам, когда в редакторе стоит выделенная команда, а настоящий ввод
отложен: закрытие возвращает настоящий ввод.

На полосе вкладок: Настройки, Консоль, Пиры, Трафик, Файлы, Инфо, Донаты —
столько, сколько влезает по ширине; остальные уезжают в выпадающее меню «Ещё»,
кнопка которого берёт имя выбранной вкладки, если выбранная среди них. Escape
закрывает сначала меню, потом модалку; до перевода консоли в модалку Escape при
закрытом списке подсказок проваливался дальше и ВЫПОЛНЯЛ набранную команду.

Сколько влезает — ИЗМЕРЯЕТСЯ, а не берётся из breakpoint-а. Раньше сворачивание
решал `Window.isCompactLayout`, то есть PANE-breakpoint однопанельной раскладки
на 600dp, а он отвечает на другой вопрос: вкладкам нужно столько, сколько нужно
их ПОДПИСЯМ, а подписи переведены — китайский набор вдвое уже французского.
Отсюда две поломки. Между breakpoint-ом и шириной, которой подписи на самом деле
хотят, полоса рисовалась несвёрнутой и уезжала за край карточки — ровно то, ради
чего меню и существует; а ниже breakpoint-а показывались фиксированные четыре
вкладки плюс слот «Ещё», и четыре арабские подписи вместе с этим слотом в 360dp
телефона тоже не помещаются. Поэтому число видимых вкладок — это то, что влезло,
с потолком в четыре на узком окне, как просит макет. Измеряются только подписи,
никогда не пилюли: пилюля это `widget.Clickable`, её раскладка вычерпывает
очередь кликов, и обмер пилюль съедал бы каждое второе нажатие по полосе.

#### Вкладка «Настройки»

На вкладке «Настройки» можно выбрать язык интерфейса. В настольной версии
и обычных сборках Android там же можно включить проверку релизов на GitHub.

Она ПЕРВАЯ на полосе — это порядок показа, и он намеренно не совпадает с
порядком объявления констант: константы это идентичность, и нулевым значением
остаётся вкладка «Консоль», потому что консоль открывается именно на ней.
«Настройки» первые потому, что это единственная вкладка, которую пользователь
ищет, а не встречает по дороге: ниже компактного breakpoint хвост уезжает под
кнопку «Ещё», а настройка, о существовании которой не догадываются, — это
настройка за кнопкой, которую не нажимают.

Выбор языка живёт здесь, а не в шапке окна. Это тот же лукап, каким он и был —
кнопка с названием текущего языка, карточка вариантов под ней, — и лукапом он
остался намеренно: шесть вариантов, разложенных строками во всю ширину, это
стена на вкладке, где кроме них одна настройка. Перестал он стоить шапки,
которая держала постоянный слот — на телефоне самый широкий — ради контроля, к
которому пользователь прикасается раза два за всю жизнь установки.

Карточка рисуется ПОСЛЕ колонки вкладки, а не внутри неё. Более поздние ops
рисуются поверх и выигрывают нажатие, поэтому карточка накрывает секции, а не
раздвигает их; внутри прокручиваемого списка её обрезало бы нижней границей
вьюпорта. Привязка восстанавливается — абсолютной позиции Gio не даёт, — но
только из того, что эта вкладка сама раскладывает над кнопкой, и только из
ПОДПИСЕЙ: заголовок, подзаголовок и два зазора. Обмер подписи ничего не портит,
а обмер кнопки вычерпал бы её очередь кликов. Смещение прокрутки вычитается,
иначе карточка осталась бы на месте, пока кнопка, которой она принадлежит,
уезжает вверх. Лукап стоит на той же лестнице Back/Escape, что и меню вкладок, и
закрытие консоли убирает его вместе со всем остальным открытым внутри.

За пределы вкладки карточка не выходит. Под кнопкой — естественная сторона, и
она сохраняется, пока там есть место или пока его там просто больше, чем сверху:
переворот ради нескольких пикселей заставлял бы карточку прыгать со стороны на
сторону при прокрутке секции. Когда ни одна сторона не вмещает даже одной
строки, карточка занимает всю вкладку и прокручивается. Первый вариант всегда
клал её под кнопку и, если снизу оставалось меньше пригодной строки, поднимал ей
ВЫСОТУ до минимума, не сдвигая: последние варианты оказывались за нижней
границей, где прокрутка внутри карточки до них не достаёт. Меню, которое не
влезает, должно переехать, а не вырасти — минимум это решение о том, какую
сторону взять, а не размер, который надо выставить.

**Проверка релизов.** В сборках Google Play и iOS нет проверки GitHub и её
настроек. Эти сборки игнорируют ранее сохранённое согласие. В тестовом APK
Google Play и релизном AAB кнопка обновления появляется по сигналу от пиров.
При нажатии открывается страница `chat.corsa.app` в Google Play. На iOS
кнопка скрыта.

В настольной версии и обычных сборках Android `internal/core/updatecheck`
обращается к GitHub напрямую, поэтому GitHub видит IP-адрес оператора узла.
Проверка по умолчанию выключена. Флажок отображает значение
`Preferences.CheckGitHubReleases`.

Чекер читает список тегов репозитория и берёт МАКСИМАЛЬНУЮ версию, а не первую
запись: порядок тегов эндпоинт не документирует, так что «самый новый сверху»
верно ровно до того, как кто-нибудь перетегирует старый коммит. Сравнение идёт
через `domain.ReleaseVersion` — три упорядоченных числовых компонента:
`ClientVersion` это строка для показа, а две строки для показа ставят «2.3.9»
выше «2.3.70», то есть ровно в том компоненте, которым релизы и отличаются.

Читается ВЕСЬ список, а не одна страница. По умолчанию эндпоинт отдаёт 30
тегов, и два допущения складываются: единственная причина ждать самый новый тег
на первой странице — тот самый непообещанный порядок, а значит релиз подальше по
списку это релиз, про который программа скажет «обновлений нет». Запрос просит
максимальный размер страницы и дальше идёт по `rel="next"` из заголовка `Link`.
URL следующей страницы приходит ИЗ ОТВЕТА, поэтому он проверяется, а не
принимается на веру: страница не может увести запрос на другой хост — то же
правило, что у обработчика редиректов.

Обход ограничен десятью страницами, и **упереться в этот потолок — это провал
проверки, а не ответ**. Заголовок, указывающий сам на себя, иначе заставил бы
чекер ходить по кругу до конца жизни процесса — но остановиться и отчитаться
прочитанным это худшая половина той же ошибки: максимум префикса не есть
максимум. Десять страниц старых тегов, а самый новый релиз на одиннадцатой —
прочиталось бы как «у вас актуальная версия», то есть ровно тот вывод, которого
неполный список не поддерживает и по которому пользователь бездействует.
Усечение отдаётся как `ErrTagListingTruncated`, поэтому бейдж остаётся тёмным, а
вкладка «Настройки» пишет, что проверка не удалась.

Расписанием владеет одна горутина, и периодический тик, и кнопка «Проверить
сейчас» будят ИМЕННО ЕЁ, а не запускают свой запрос, — поэтому двух проверок в
полёте к одному эндпоинту быть не может. Первая автоматическая проверка ждёт
стартовую задержку — это не прогрев: запрос, уходящий в момент открытия
приложения, связывает IP оператора с фактом «этот узел только что поднялся», а
именно такие временные факты остальная программа старается не публиковать.
Согласие, данное щелчком по флажку, само является запросом, поэтому оно не ждёт.

В этих сборках кнопка обновления появляется по любому из двух сигналов. Ни один не
поглощает другой: пиринговая version policy требует нескольких пиров на более
новой сборке, прежде чем что-то заключить, и вообще молчит на узле без пиров, а
проверка релизов отвечает сразу, но только тому, кто её включил. УПАВШАЯ
проверка сигналом обновления не является — отказ ничего не говорит о том, есть
ли релиз, и бейдж от него загорался бы на каждом обрыве связи. Для этого под
чекбоксом и стоит блок статуса: бейдж тёмный и когда сборка актуальна, и когда
проверить не удалось, а вывод, который иначе сделает пользователь, поддерживает
только один из этих случаев.

Снятие согласия делает три вещи, и нужны все три. Останавливает будущие
проверки; выбрасывает последний результат, потому что оставленный стоять, он
продолжал бы показывать вывод из источника, который пользователь только что
отключил; и ОТМЕНЯЕТ летящий запрос. Третье — не уточнение второго: выброшенный
ответ не мешает запросу, который уже ушёл (или всё ещё сидит в connect-е, на
который у клиента пятнадцать секунд), дойти до эндпоинта уже после снятия
галочки, а показывает третьей стороне адрес узла именно сам запрос. Гейт на
старте проверки и снятие согласия берут один и тот же мьютекс, так что окна
между «согласие ещё есть» и «запрос ушёл» тоже нет.

Чекер есть только у UI. У headless-узла некого спросить о согласии, поэтому
ничто под `cmd/corsa-node` не импортирует `internal/core/updatecheck`, и
пиринговая policy остаётся его единственным сигналом обновления.

Теперь в одном окне две поверхности с полем ввода, которое не должна закрывать
экранная клавиатура: composer снизу и командная строка консоли сверху. Решать,
сколько места оставить клавиатуре, должна только достижимая из них, поэтому у
keyboard-tail кадра есть явный владелец (`keyboardTailOwner`): `layout.Stack`
раскладывает Stacked-детей ДО Expanded, так что ни «первый выигрывает», ни
«последний выигрывает» из порядка раскладки сами не следуют.

### Просмотр изображения

Клик по превью открывает изображение внутри приложения: одна картинка на всё
окно поверх непрозрачного фона, из неё достижимы все остальные изображения
открытого чата, под ней — сохранение и удаление (`image_viewer*.go`, экраны
макета 8a—8d). Этот фон — единственный в приложении, который не пропускает
ничего: при заданных макетом 88% яркий пузырь сообщения и его белый текст
оставались читаемыми за картинкой, и поверхность, вся задача которой —
показать одно изображение, показывала сквозь него переписку. Раньше клик
отдавал файл тому, чем система открывает изображения, а на Android не делал
ничего: `openFile` там заглушка (gogio не поставляет FileProvider), и превью
не было даже кнопкой. Внешнее приложение осталось только запасным вариантом
для файла, который просмотрщик нарисовать не может.

Открывают его две поверхности: превью в бабле чата и миниатюра во вкладке
Files консоли. Они знают разное — у одной есть сообщение, у другой снапшот
передачи, — поэтому каждая собирает открываемый элемент сама, а просмотрщик
принимает его как есть.

**Что он листает.** Вложения-изображения открытого чата в порядке сообщений:
те, чей файл лежит на диске, плюс те, что ещё качаются, — идущая загрузка
держит своё место в полосе без пути и рисуется состоянием загрузки, потому что
иначе картинку нельзя посмотреть до конца передачи, а потом она появляется
ниоткуда.

Список пересобирается, когда сдвинулась DM-генерация роутера (пришло
сообщение, удаление забрало одно из них), а не каждый кадр: обойти переписку и
сделать stat каждому вложению — работа на открытие, а не на кадр. Завершение
загрузки не двигает ничего из этого — оно меняет диск, а не переписку, —
поэтому список, в котором есть элемент без файла, дополнительно перерешает
себя дважды в секунду, пока файл не появится, и сам просит нужные для этого
кадры. Список, где всё уже на диске, по таймеру не пересобирается никогда.

Пересборка оставляет выбранной ту же картинку по id сообщения и сохраняет
МАСШТАБ, если выбор не изменился: генерация двигается и от квитанции о
доставке, и сброс масштаба на каждой такой выбрасывал бы пользователя из
увеличенного изображения. Если картинки больше нет, просмотрщик переходит к
следующей, к предыдущей — если удалена была последняя, и закрывается на пустом
списке. Файл, открытый из консоли, может принадлежать не открытому чату; тогда
просмотрщик показывает ровно этот файл и перерешает только этот один путь, а
не пересобирает список, которым не владеет.

**Как он открывается.** Его открывает вложение-изображение в бабле чата, а что
именно принимает клик, зависит от того, что у карточки есть: превью, когда
миниатюра декодирована, и строка с именем файла, когда нет. Вкладка Files в
консоли делает то же самое плиткой: картинка, если она есть, и заглушка с
песочными часами или «битым изображением», если нет. Второй случай — не
экзотика: это качающийся файл и картинка с упавшим декодом, ровно те два
состояния, которые просмотрщик рисует как «загрузка» и «нельзя показать этот
файл». Пока клик был привязан к готовой миниатюре, оба были недостижимы с
обеих поверхностей.

**Где он находится.** Это не ещё один Stacked-оверлей рядом с контекстными
меню и консолью: он накрывает и консоль, поэтому всё окно вместе с консолью
раскладывается под ним с отключённым вводом (`disableUnderImageViewer`), а
`Window.handleActions` при поднятом просмотрщике не доходит до собственных
контролов окна. Это те же две меры, которые модалка консоли принимает по
отношению к окну, и по тем же причинам: чтение виджета на клики — это то, что
помещает его в обход фокуса Gio, а нажатие рядом с картинкой не должно
доставать до строки контакта под ней. Escape и системный Back снимают по
одному слою: сначала подтверждение удаления, затем сам просмотрщик. Открытие
переводит клавиатуру на кнопку закрытия (единственный контрол, который рисуют
все состояния), закрытие возвращает её в composer и просит консоль забрать
фокус себе, если просмотрщик накрывал именно её: composer под открытой
консолью отключён, и Gio сбросил бы этот фокус на Frame.

**Два кэша битмапов.** `thumbnailCache` хранит картинки, уменьшенные до
1024px, потому что его потребители рисуют их в коробке 260dp. Просмотрщик
декодирует в полном разрешении в собственный кэш, и единственное, что
ограничивает размер, — железо: Gio выдаёт рисуемому изображению отдельную
текстуру и ПАДАЕТ, если драйвер отказался её создать, так что битмап шире
`GL_MAX_TEXTURE_SIZE` устройства не выглядел бы плохо — он уронил бы окно.
Поэтому `viewerStoreMaxPx` равен 4096: это нижняя граница, гарантированная
OpenGL ES 3.0 (базовая для минимальной версии Android, на которую нацелено
приложение) и не превышающая возможности ни одного настольного драйвера;
уменьшается только картинка крупнее неё.

Держит он текущее изображение плюс по одному соседу с каждой стороны, в
пределах `viewerCacheMaxBytes`: полноразмерные битмапы велики (снимок 12 Мп —
это 48 МБ в NRGBA), так что «три штуки» сами по себе памятью не ограничены, а
на Android это OOM-kill. Картинку на экране бюджет не вытесняет никогда — он
существует, чтобы ограничить предзагрузку, — а на закрытии отдаётся всё.
Расширить вместо этого общий кэш миниатюр означало бы декодировать каждую
карточку прокрученной переписки в размере просмотрщика. Общим у двух кэшей
остаётся то, что реально ограничивает декод: `estimateDecodeBytes` читает
заголовок и отсекает бомбы, а байтовый бюджет `thumbDecodeAdmit` сериализует
крупные декоды сразу для обоих.

**Для чего именно лежит битмап.** Оба кэша спрашивают через `imageSource` —
где читать картинку И какое содержимое там ожидается (хеш файла из
анонса). Путь сам по себе идентичностью не является: принятый файл
сохраняется под именем, которое дал отправитель, и это имя выдаётся снова,
как только его никто не занимает. Очистка переписки удаляет такие файлы, и
следующая картинка с именем `photo.jpg` ложится ровно на тот путь, на
который всё ещё ссылается декодированный битмап: пузырь чата перерисовывал
УДАЛЁННУЮ картинку, а просмотрщик, который после закрытия не хранит ничего,
декодировал файл и показывал новую. Поэтому запись отдаётся только под тот
content id, под которым она декодирована; любой другой её заменяет — одна
запись на одно место, и вытесненные мегабайты возвращаются сразу, а не
дожидаются постороннего вытеснения.

Уход из переписки отдаёт всё, что было декодировано для неё
(`thumbnailCache.clear` рядом с per-message картами виджетов в
`resetConversationStateOnPeerChange`). Размер кэша ОГРАНИЧИВАЕТ LRU; здесь
речь о другом — не держать картинки чата ради экрана, на который никто не
смотрит, а входящий чат всё равно декодирует свои. Там же сбрасываются
карты кнопок файловых карточек — цель клика по превью и ряд
скачать / отменить / перезапустить / показать в папке / открыть / удалить, —
которые до этого не сбрасывались нигде: ключ у них — id сообщения, и они
держали по `widget.Clickable` на каждое вложение, которое процесс когда-либо
нарисовал, во всех переписках и всё время работы.

**Удаление — это не смена переписки.** Сообщение, удалённое здесь, удалённое
собеседником, и полная очистка ветки с любой стороны оставляют ActivePeer
там же, где он был, поэтому сброс выше их не видит: до
`dropStateOfRemovedMessages` битмапы стёртых картинок лежали в кэше, пока
пользователь случайно не переключит чат. Этот проход выполняется раз на
DM-поколение и утверждает факт, а не применяет дельту: всё, что ключевано
сообщением, которого в открытой переписке больше нет, отдаётся. Он
идемпотентен, поэтому пропущенное поколение исправляется следующим, и берёт
тот же гейт `CacheReady`, что и `dropStaleReply`: пустая переписка, которая
всего лишь ещё грузится, — не та, у которой удалили сообщения.

Битмапам нужно то, чего id сообщения дать не может: удалённое сообщение
уносит с собой mapping файловой передачи, и к моменту, когда окно видит его
исчезновение, где лежала картинка, не знает уже никто. `msgImagePaths` — это
и есть та память: файл, из которого превью сообщения читалось последний раз;
пишется там, где путь резолвят карточка, квота ответа или лента
просмотрщика, и подчищается тем же проходом.

У прохода два обязательства с разными триггерами. То, чем владеет только
лента чата, закрывается раз на DM-поколение. Три кнопки, которые рисует ещё
и вкладка Files консоли, закрыть можно лишь при закрытой консоли: та вкладка
перечисляет передачи всех собеседников, поэтому открытая переписка их ключам
не хозяйка, а отнять кнопку у строки, которую сейчас рисуют, — значит
потерять нажатие на лету. Закрытие консоли не двигает поколение, поэтому её
долг именно ЗАПОМИНАЕТСЯ (`sharedFileButtonsOwed`), а не выводится из
счётчика: одиночный гейт по поколению проскакивал удаление и больше не
возвращался, и эти карты держали стёртое сообщение до следующего изменения
или переключения чата.

Источников у долга два, и второй к удалению не относится вовсе: он стоит всё
время, пока вкладка Files ОТКРЫТА, потому что она пишет в эти карты
собственные ключи — передачи других переписок, — а её просмотр не меняет
ничего из того, что окно считает. Поднимается на смене поколения и на каждом
проходе, пока консоль видима; гасится первым проходом после её закрытия,
против живого набора, как и всё здесь. Если консоль не открывали вовсе, долг
возникает и гасится в том же вызове, так что в обычном случае ничего не
откладывается.

Пока полный битмап декодируется, его подменяет растянутая миниатюра — это то
же изображение с тем же соотношением сторон, поэтому при появлении полного
кадра ничего не сдвигается; если нет и её, просмотрщик так и говорит, а
упавший декод даёт состояние «нельзя показать» со ссылкой на внешнее
приложение.

**Масштаб и жесты.** 100% — это изображение, вписанное в область и никогда не
растянутое выше собственных пикселей; ступени над ним — 200% и 400%. Настольное
окно шагает по ним кнопками шапки и колесом с Ctrl, и обе кнопки гаснут на том
краю, за который не могут выйти, а не исчезают: исчезнувший контрол сдвигает всё,
что разложено рядом, — по той же причине гаснут стрелки на краях списка. У
сенсорного ввода кнопок масштаба нет вовсе: пинч плавно ходит между теми же
границами, а двойной тап переключает 100 ↔ 200 в точке касания. Любое изменение
масштаба удерживает точку под указателем на месте, а переход к соседнему
изображению возвращает вписанный размер.

Указатель работает по самой картинке, а не по коробке вокруг неё: область
жестов — прямоугольник, который изображение реально занимает, поэтому место
сбоку от портретной или небольшой картинки — это backdrop, и нажатие там
закрывает просмотрщик. Исключение — телефонная раскладка, когда рисовать
нечего (файл ещё идёт, картинку не удалось декодировать): там свайп по этому
месту — единственный способ перейти к следующему изображению.

Пока изображение увеличено, один палец возит его и просит соседнее только после
того, как край доведён до границы области, — так что панорамирование и свайп это
один жест в фиксированном порядке, а не два конкурирующих. Свайпа мышью нет:
мышь возит, а листают стрелки и клавиши. Распознаватель (`viewerGestures`) —
конечный автомат, которому скармливают по одному событию указателя, и своего
состояния просмотрщика он не держит: что означает перетаскивание, зависит от
масштаба и сдвига, и они передаются ему на каждом событии. Он проверяется
тестами напрямую, потому что пинча и двойного тапа нет в `gioui.org/gesture`, и
ни один из них не бывает правильным случайно.

**Под изображением.** Полоса миниатюр появляется от двух изображений и
рисуется из того же кэша миниатюр, который уже наполнил чат, так что открытие
просмотрщика декодирует одну картинку, а не переписку.

Сохранение копирует файл в папку загрузок платформы под его собственным именем
и ничего не спрашивает. Какая это папка, решает платформа. Windows спрашивают
(`FOLDERID_Downloads`): там папка — Known Folder, её переносит пользователь,
перенаправляет OneDrive и релоцирует политика, а старый
`%USERPROFILE%\Downloads` обычно остаётся на месте, так что догадка сохраняет
в папку, в которую никто не смотрит. Во всём остальном — цепочка XDG:
экспортированная переменная `XDG_DOWNLOAD_DIR`, затем `~/.config/user-dirs.dirs`
— где XDG user dirs на самом деле и живут, и единственное место, знающее про
перенесённую пользователем или созданную рабочим столом локализованную папку
(«Загрузки»), — затем `~/Downloads`, который на macOS и есть весь ответ. Имена не конфликтуют: файл создаётся с
`O_EXCL` под именами «photo.png», «photo (2).png», «photo (3).png», пока одно
не возьмётся, так что два одновременных сохранения дают два файла, а не одну
ошибку. На Android такой доступной приложению папки нет — его файлы
приватны, — поэтому там, как и везде, где папку не удалось найти, сохранение
уходит в системный document picker.

Удаление удаляет копию файла на ЭТОМ узле и больше ничего
(`FileBridge.DeleteLocalCopy`). Сообщение остаётся в переписке и показывает
вложение без превью; на приёмной стороне оно снова предлагает скачать файл у
собеседника. Удаление сообщения — другое действие с другой кнопкой (Delete в
меню сообщения, которое ещё и просит собеседника удалить свою копию), и эти
два не должны быть одним контролом.

На ОТПРАВЛЕННОМ этим узлом изображении кнопка неактивна, и ядро такой вызов
тоже отклоняет (`ErrOutgoingCopy`): копия отправителя — это transmit-блоб, из
которого обслуживается получатель, он общий по содержимому между сообщениями,
и вернуть его нечем — см. docs/dm-commands.md.

Даже для полученного файла удаление закрыто подтверждением на той же карточке,
что и деструктивные действия чата, и горячей клавиши у него нет. Вопрос
принимает ровно один ответ: двойной клик приносит в один кадр два клика, и
второй — нацеленный на картинку, которую удалил первый, — выбрасывается, а не
исполняется и не остаётся в очереди до следующего открытия вопроса. Пока
вопрос открыт, в просмотрщике ничего не двигается: поверхность под ним
разложена с отключённым вводом, а его собственный backdrop закрывает только
вопрос — сама карточка поглощает попадающие в неё нажатия
(`ui.SwallowPresses`), так что нажать её отступ или промежуток между вопросом
и ответами не значит нажать backdrop. Подтверждённое удаление выбрасывает файл из обоих кэшей битмапов ещё
до начала стирания, потому что бабл чата за просмотрщиком читает ту же запись
миниатюры; а если удаление не удалось, картинка возвращается на следующей
пересборке списка.

### Сенсорная клавиатура (Windows-планшеты)

Windows-бэкенд Gio сам экранную клавиатуру не вызывает, поэтому приложение
управляет ею явно: тап пальцем в любое поле ввода показывает клавиатуру
(`InputPane.TryShow`, на старых сборках Win10 — legacy-путь TabTip/Toggle);
пока видна **пристыкованная** (docked) клавиатура, окно добавляет нижний
отступ, равный высоте её `OccludedRect`, чтобы поле ввода не перекрывалось.
**Плавающая** (floating) клавиатура окклюзию не даёт (нулевая высота — так
определено контрактом `OccludedRect`), и, как и другие приложения Windows,
компоновка под неё не подстраивается: пользователь двигает плавающую
клавиатуру сам, а приложение продолжает отслеживать сессию, чтобы
повторная стыковка снова дала отступ. Когда все редакторы окна теряют фокус —
включая тап вне полей ввода — клавиатура, открытая самим приложением,
скрывается (`TryHide`), а открытая пользователем вручную не трогается.
Владение «приложенческой» сессией следует за активным окном: клавиатуру,
открытую из главного окна, можно закрыть и после перехода в консоль, и
наоборот.

### Последовательность инициализации

```mermaid
sequenceDiagram
    participant Main as main()
    participant App as desktop.Run()
    participant Node as node.Service
    participant Client as DesktopClient
    participant Router as DMRouter
    participant Cmd as CommandTable
    participant Win as Window

    Main->>App: desktop.Run()
    App->>App: config.Default()
    App->>App: identity.LoadOrCreate()
    App->>App: LoadPreferences()

    App->>App: eventBus = ebus.New()
    App->>Node: node.NewService(cfg, id, eventBus)
    App->>App: NodeRuntime.Start(ctx)
    Note over Node: Запускает: bootstrap loop,<br/>TCP listener, relay ticker,<br/>routing TTL loop

    App->>Client: NewDesktopClient(cfg, id, node, database)
    Note over Client: Создает chatlog.Store<br/>Регистрирует как MessageStore<br/>Собирает шлюз защиты DM

    App->>Router: NewDMRouter(client, DMRouterOpts{fileBridge, eventBus, statusMonitor})
    Note over Router: Пустые peers, cache,<br/>32-слотовый event channel

    App->>Cmd: NewCommandTable()
    App->>Cmd: RegisterAllCommands(cmdTable, nodeService, client, router, metricsCollector)
    App->>Cmd: RegisterDesktopOverrides(cmdTable, client, nodeService)

    App->>App: rpc.NewServer(cfg, cmdTable, node)
    Note over App: HTTP сервер для<br/>внешних клиентов

    App->>Win: NewWindow(client, router, cmdTable, runtime, prefs)
    App->>Win: window.Run()
```

*Последовательность инициализации*

### Запуск DMRouter

```mermaid
sequenceDiagram
    participant Win as Window
    participant Router as DMRouter
    participant eBus as ebus.Bus
    participant Client as DesktopClient
    participant DB as chatlog.Store
    participant Node as node.Service

    Win->>Router: Start()
    Router->>eBus: subscribeEvents()
    Note over Router: Подписка на:<br/>aggregate.status.changed,<br/>peer.connected/disconnected,<br/>peer.health.changed,<br/>contacts.changed,<br/>identity.changed
    Router->>Router: runStartup() [горутина 1]
    Router->>Router: runEventListener() [горутина 2]

    Note over Router: горутина 1: initializeFromDB

    Router->>Router: resetIdentityState()
    Router->>Client: FetchConversationPreviews()
    Client->>DB: ReadLastEntryPerPeer()
    Client->>DB: ListConversations()
    DB-->>Client: []ConversationPreview
    Client-->>Router: previews

    Router->>Router: seedPreviews(previews)
    Note over Router: ensurePeerLocked() для<br/>каждого peer из chatlog.<br/>Сортировка: непрочитанные<br/>первыми, потом по времени.

    Router->>Router: AutoSelectPeer(firstPeer)
    Router->>Client: FetchConversation(peer)
    Client->>DB: Read("dm", peer)
    DB-->>Router: []DirectMessage

    Router->>Router: pollHealth() [deferred, однократно]
    Router->>Client: ProbeNode()
    Client->>Node: fetch_peer_health, fetch_dm_headers, ...
    Node-->>Router: NodeStatus

    Router->>Router: close(startupDone)
    Note over Router: Обновления в реальном<br/>времени через ebus события
```

*Последовательность запуска DMRouter*

### Event-driven обновление UI

Слой node.Service отправляет изменения состояния через внутреннюю шину событий (`ebus.Bus`). DMRouter подписывается на нужные топики и обновляет свой снапшот при каждом событии. Сообщения и квитанции доставки пока доставляются через legacy-канал `SubscribeLocalChanges` в процессе миграции.

```mermaid
flowchart LR
    subgraph Node["node.Service"]
        MSG[Приходит сообщение]
        RCV[Обновление статуса доставки]
        PEER[Изменение состояния пира]
        AGG[Изменение агрегатного статуса]
    end

    subgraph eBus["ebus.Bus"]
        PUB[Publish topic]
    end

    subgraph Router["DMRouter"]
        EVT[handleEvent]
        EBUS_H[ebus handler]
        SIDE[updateSidebarFromEvent]
        ENSURE[ensurePeerLocked]
        NOTIFY[notify UIEvent]
    end

    subgraph Window["Window"]
        SUB[Subscribe channel]
        INV[window.Invalidate]
        SNAP[router.Snapshot]
        LAYOUT[layout / render]
    end

    MSG --> EVT
    RCV --> EVT
    PEER --> PUB
    AGG --> PUB
    PUB --> EBUS_H
    EBUS_H --> NOTIFY
    EVT --> SIDE
    SIDE --> ENSURE
    ENSURE --> NOTIFY
    NOTIFY --> SUB
    SUB --> INV
    INV --> SNAP
    SNAP --> LAYOUT
```

*Поток event-driven обновлений UI*

### Жизненный цикл Identity

```mermaid
stateDiagram-v2
    [*] --> InMemory: Запуск приложения
    InMemory --> InMemory: Новое сообщение (ensurePeerLocked)

    state InMemory {
        [*] --> Loaded: seedPreviews (из chatlog)
        Loaded --> Updated: updateSidebarFromEvent
        Updated --> Updated: repairUnreadFromHeaders
    }

    InMemory --> Deleted: RemovePeer()

    state Deleted {
        [*] --> TrustStoreCleared: DeleteContact
        TrustStoreCleared --> ChatlogCleared: DeletePeerHistory
        ChatlogCleared --> MemoryCleared: delete(peers), removePeerLocked, cache.Evict
        MemoryCleared --> UINotified: notify(UIEventSidebarUpdated)
    }

    Deleted --> [*]
```

*Жизненный цикл identity*

Identity попадает в систему двумя путями:

1. **При запуске** — `seedPreviews` читает превью разговоров из chatlog БД и вызывает `ensurePeerLocked` для каждого адреса.
2. **В рантайме** — когда приходит сообщение от неизвестного identity, `updateSidebarFromEvent` и `repairUnreadFromHeaders` вызывают `ensurePeerLocked`.

Identity удаляется через `RemovePeer`:

1. `DeleteContact` — удаляет из trust store ноды (JSON файл)
2. `DeletePeerHistory` — удаляет все сообщения из SQLite
3. Очистка памяти — `peers`, `peerOrder`, `cache`
4. Уведомление UI — sidebar перестраивается из `peers` мгновенно

Падение шага 2 и падение финальной зачистки истории в конце удаления — разные
случаи, и окно различает их через
`errors.Is(err, service.ErrHistorySweepFailed)`. Первое оставляет контакт на
месте: черновик композера, вложение, алиас и выбор остаются с ним. Второе
оставляет контакт удалённым, и под вопросом только его история: окно доводит
свою очистку (`forgetPeerComposerState`, алиас, выбор соседнего диалога) и
показывает ошибку, потому что черновик диалога, который уже нельзя открыть, и
выбранным оставшийся удалённый чат хуже, чем сообщённая ошибка.

### Источник данных для sidebar

В sidebar попадают `peers` роутера и identity, которым пользователь дал имя. Имена хранятся в локальных настройках, поэтому эти identity появляются после перезапуска даже без истории переписки.

```
snapRecipients()
  ├── snap.Peers (in-memory состояние роутера)
  │   ├── Загружается из chatlog при старте
  │   ├── Обновляется входящими сообщениями в реальном времени
  │   └── Очищается при RemovePeer
  └── Preferences.Aliases (сохранённые имена)
```

### Поиск по адресу

Набор текста в поле нового получателя не фильтрует список, который держит UI, — он спрашивает ноду.

```
resolveIdentitySearchRows (layout)
  └── identitySearchMatches(query, status.KnownIDsVersion, recipients)
      ├── держим ответ на этот запрос при этой версии → используем
      ├── этот запрос уже в полёте → строк не рисуем, повторно не спрашиваем
      └── иначе → go DMRouter.SearchIdentities(query, recipients...)
                   ├── search_identities с исключениями (свой адрес,
                   │   контакты из sidebar и диалоги) В САМОМ запросе, чтобы нода
                   │   применила их до своего лимита
                   └── по приходу: оставляем, только если поколение запроса
                       ещё актуально, затем invalidate() окна
  └── searchKnownIdentities(matches, ReachableIDs, recipients, self, query)
      └── обрезка до identitySearchMaxRows (4)
```

Раньше список жил в `NodeStatus.KnownIDs`: все identity, что нода когда-либо наблюдала, переиздавались в UI-снимок на каждое новое обнаружение и фильтровались в layout-проходе. Это стоило копии всего списка на обнаружение — квадратично за время жизни ноды, — а у копии не было собственного вытеснения, поэтому sidebar продолжал предлагать identity, выброшенные LRU ноды. Теперь `NodeStatus` несёт `KnownIDsVersion` — счётчик, а поиск стал вопросом к ноде (`search_identities`, только внутри процесса, не более 64 совпадений).

UI также проверяет маршрутизируемые identity (`ReachableIDs`), исключает собственный адрес и identity из sidebar, предлагает строку-кандидат для полного неизвестного адреса и сортирует результаты по адресу перед ограничением в четыре строки.

Два порядка, за которые отвечает окно: запрос, уже находящийся в полёте, повторно не задаётся (иначе render-цикл выдавал бы по запросу на кадр), а ответ, чьё поколение запроса больше не актуально, отбрасывается, а не показывается для запроса, который пользователь уже сменил.

Исключения едут ВМЕСТЕ с запросом, и именно это не даёт ограничению ответа стать ограничением поиска: весь набор держит нода, поэтому только она может взять наименьшие совпадения, которыми вызывающая сторона действительно может воспользоваться. Фильтрация после — при любом лимите, с пагинацией или без — оставляет совпадение невидимым всякий раз, когда адреса перед ним UI всё равно собирался выбросить. В роутере ничего не кэшируется: окно и так держит ответ, который рисует, и переспрашивает при смене своего ключа, поэтому второй кэш мог бы только дать ответу пережить его — что он и делал для identity, выученных путём, который о себе не сообщал.

Ключ ответа включает запрос, `KnownIDsVersion` и digest состава sidebar. При удалении контакта digest меняется и окно обновляет выдачу. Переупорядочивание sidebar сохраняет `peerSetDigest`. Окно хранит ответ под ключом, с которым отправило запрос.

`KnownIDsVersion` растёт на каждом пути, который увеличивает известный ноде набор, включая импорт ключевого материала, который раньше увеличивал его молча. Вытеснение счётчик не двигает: удерживаемый ответ поэтому может назвать identity, которую нода уже забыла, и это ничего не стоит — адрес остаётся валидным, а открытие чата как раз и запускает поиск ключей, ровно как для адреса, вставленного извне.

### Типы UIEvent

| Event | Триггер | Эффект в UI |
|-------|---------|-------------|
| `UIEventMessagesUpdated` | Новое сообщение, обновление статуса доставки, переключение разговора | Перерисовка области чата |
| `UIEventSidebarUpdated` | Peer добавлен/удален, счетчик непрочитанных изменен, превью обновлено | Перерисовка sidebar |
| `UIEventStatusUpdated` | Завершен health poll | Обновление индикатора сети |
| `UIEventBeep` | Новое входящее сообщение (не во время стартового replay) | Системный звук уведомления |

### Статус присутствия контакта

Каждый контакт в sidebar отображает аватар пользователя. Он показывает, что нода
ДУМАЕТ о живости контакта, и — это и есть изменение — сколько это мнение стоит:

- **Зелёный заполненный** — контакт доказал, что он здесь. Либо подписал нашу
  liveness-пробу, либо от него пришёл кадр с проверенной подписью ПО ЕГО
  СОБСТВЕННОЙ СЕССИИ. Транзитная копия не считается: подпись доказывает
  авторство, а не то, что автор не спит, и релей может доставить или повторить
  её сильно позже его ухода. Единственное состояние, опирающееся на
  свидетельство самого контакта.
- **Полосатый зелёный** — считаем, что он здесь, ВЫВЕДЕНО из таблицы маршрутов.
  Для контакта, который в принципе не умеет отвечать на пробу (старая сборка,
  узел с выключенным слоем датаграмм, контакт, чью identity-запись мы не
  резолвили). Зелёный — потому что считаем его присутствующим; полосатый —
  потому что за этим не стоит ничего, что сделал он сам: маршрут переживает уход
  владельца до десяти минут, значит это догадка, и нарисована она как догадка.
  Полосы покрывают весь аватар, а не украшают ободок, поэтому различие выживает
  на тех 38dp, которые реально использует список. Исчезнет вместе с фаллбеком.
- **Сине-серый заполненный** — путь есть, ответа ещё нет. Короткое окно шириной в
  один round-trip.
- **Серый заполненный** — считаем, что его нет, и это наблюдение О НЁМ: закрылась
  его сессия, исчез последний маршрут при живой нашей связности, либо он пропустил
  три пробы подряд.
- **Серый контурный** — ответа нет. Либо упала наша собственная сеть (тогда
  контурные все контакты: наша авария — не свидетельство о полусотне других
  людей), либо единственный путь к нему сняли мы сами (карантин, flap hold-down,
  K-cap), либо давно никто не смотрел.

Существенное различие: **отсутствие маршрута — не то же самое, что отсутствие
человека.** Маршрут, снятый нами самими, не говорит о контакте ничего и никогда
не рисуется как отсутствие.

Sidebar сразу начинается с карточки «Мой identity»: отдельного заголовка «Клиенты» над ней намеренно нет. Так иерархия соответствует компактному дизайну и не повторяет уже очевидное назначение панели.

Присутствие — ЕДИНСТВЕННЫЙ источник для всех решений сайдбара, связанных с присутствием: аватар, тир сортировки online/offline и показ подписи «последний раз онлайн». Раньше они решались порознь — сортировка и подпись смотрели в `ReachableIDs` самостоятельно, — из-за чего устаревший маршрут помещал ушедший контакт в «онлайн»-группу с серым аватаром и без объяснения под ним. Один вопрос — один ответ. Для сортировки оба online-состояния (доказанное и выведенное) считаются онлайном: полосы говорят, сколько стоит утверждение, а это вопрос о контакте, а не о его месте в списке. Нормативный контракт — `docs/protocol/presence.md`.

Присутствие и достижимость — два разных ответа, и оба сохранены. `NodeStatus.Presence` — это описанное выше мнение о каждом контакте, забирается командой `fetch_presence` (в embedded-режиме читается напрямую); `NodeStatus.ReachableIDs` остаётся маршрутным ответом и используется поверхностями, связанными с доставкой. UI присутствие ЧИТАЕТ, а не выводит: вывод живости из маршрутной проекции и давал до десяти минут ложной зелёной точки. Контакт, отсутствующий в наборе присутствия, — НЕИЗВЕСТЕН, а не офлайн; за это отвечает `PresenceSet.Get`, поэтому карта нигде не индексируется напрямую. Если нода старше интерфейса и `fetch_presence` не понимает, используется набор достижимости и показывается как выведенное (полосатое) состояние — потому что ровно этим он и является.

Достижимость вычисляется один раз вместе с каждым immutable routing snapshot и хранится как кэшированный набор identity. В embedded-режиме `NodeProber.BuildReachableIDs()` напрямую клонирует этот набор (без RPC round-trip), а remote TCP-режим (`localNode == nil`) получает тот же кэш через `fetch_reachable_ids`. Набор строится по всей routing table — не только из `fetch_identities` — поэтому sidebar peers, попавшие через chatlog или DM headers, тоже получают корректный статус. События публикации снапшота поддерживают `NodeStatus.ReachableIDs` актуальным между полными циклами `ProbeNode`.

В offline-строке также показано последнее доступное наблюдение online; для online-контакта достаточно зелёного аватара, поэтому бегущие текущие часы не выводятся. `identity.presence.changed` — offline-only наблюдение: оно несёт ноду-наблюдателя в `Source`, батч затронутых identity и время перехода. Чистый удалённый EOF последней direct-сессии атрибутируется в lifecycle-пути, который выполняет `RemoveDirectPeer`: поэтому обычная двухузловая схема Алиса↔Боб записывает уход Боба даже при опустевшей routing table. Timestamp захватывается при закрытии сессии и переносится через withdrawal grace, поэтому задержка grace не сдвигает `last_online_at`. Намеренный local eviction/shutdown, reset и timeout не атрибутируются — они могут означать потерю интерфейса, NAT mapping, firewall-path или маршрута самой ноды-наблюдателя. `RemoveDirectPeer` возвращает post-mutation reachability peer-а под локом routing table и с тем же selectable-route предикатом, что `Snapshot.ReachableIdentitiesWithTransit`, поэтому второй clock-read и гоняющийся `Lookup` не нужны. Для transit identity сравнение routing snapshot по-прежнему нужно: исчезновение последнего маршрута записывается, только пока другой удалённый маршрут подтверждает сетевую доступность локальной ноды; тотальный коллапс не превращается в массовый offline. Сериализованная presence-проекция помнит, какие selectable-источники — direct и/или transit — обеспечивали достижимость каждой identity в предыдущем наблюдаемом состоянии. Direct removal потребляет direct-источник в том же сериализованном интервале, что и snapshot capture: clean EOF потребляет весь финальный переход только когда lifecycle действительно его публикует, а при ambiguous close остававшийся transit-источник сохраняется за snapshot-путём. Поэтому последовательность direct-loss, затем transit-loss даёт одинаковую durable-запись независимо от того, попали изменения в одно поколение снапшота или в два, без cross-goroutine dedup marker. Оба пути ставят время наблюдения через общий провайдер `presenceClock`.

Нода-наблюдатель ровно один раз ставит `last_online_at` в свой tracked background runner до публикации best-effort события; event bus служит каналом уведомления, а не командным путём обратно в node. Desktop subscriber принимает только события, чей `Source` совпадает с identity его ноды, и меняет только контакты. У `ReachableIDs` остаётся единственный writer — route event с snapshot reason. Если desktop-событие потеряно, следующий probe восстановит UI из durable-состояния.

Поле переживает перезапуск и не связано с `last_seen_at`, который описывает наблюдение ключевого материала. `peers.json` v3 дополнительно сохраняет связь address→identity, поэтому identity-связанные activity/disconnect timestamps из `PeerHealth` доступны сразу после рестарта, а не только после нового handshake. Durable timestamp контакта и PeerHealth сравниваются по времени — выбирается самое свежее значение; последняя **входящая** активность диалога в этом сравнении не участвует и тратится только как fallback, описанный ниже. Собственное исходящее сообщение никогда не доказывает, что получатель был online. Активность диалога никогда не берётся из превью сайдбара: превью — это последняя строка треда, то есть наше собственное сообщение в любом диалоге, где мы ответили последними, поэтому чтение из превью теряет сообщение контакта за нашим ответом.

Источники, принадлежащие ноде, — это durable `last_online_at` в контакте и activity-таймстемпы `PeerHealth`. Оба являются собственными наблюдениями этой ноды, поставленными её часами, и сравниваются по свежести: побеждает самое новое. Единственный писатель `last_online_at` — нода: она штампует контакт при потере последнего маршрута и при приходе DM по собственной аутентифицированной сессии этого peer-а. Путь прихода дополнительно публикует `identity.presence.observed`: desktop опрашивает ноду один раз при старте и дальше живёт на событиях, поэтому без события durable-запись не дошла бы до работающего сайдбара до следующего запуска. Монитор применяет этот топик и `identity.presence.changed` одним обработчиком: они отличаются тем, что наблюдалось, а не тем, что с этим делает UI, и ни один не трогает `ReachableIDs`. Наблюдение об идентичности, для которой у монитора ещё нет строки контакта, откладывается, а не выбрасывается — топики и `contact.added` работают на независимых горутинах-подписчиках, — и его забирает обработчик contact-added или стартовая проба. Отложенное ограничено по объёму, записи протухают через пять минут, а при переполнении первой вытесняется запись из `identity.presence.changed`: она несёт идентичность из таблицы маршрутизации, которая контактом может не стать никогда, тогда как `identity.presence.observed` несёт отправителя принятого DM, чья строка контакта уже в пути.

`RouterPeerState.LastIncomingAt` в число этих источников не входит и никогда с ними не конкурирует. Это самое свежее написанное контактом сообщение, то есть время с часов ОТПРАВИТЕЛЯ; роутер пересчитывает его из chatlog и намеренно нигде не сохраняет: durable-копия была бы вторым значением, которое надо согласовывать с первым, а упорядочивание их писателей требует версии, которой строчка в сайдбаре не оправдывает. Роутер пересчитывает поле при старте, продвигает на каждом входящем сообщении (включая startup replay и открытый диалог, которые счётчик непрочитанного намеренно пропускает) и пересчитывает заново на пути удаления, где значение законно уходит назад, потому что подтверждавшее его сообщение удалено. Тратится оно, только когда источники ноды не знают ничего вообще; победа по свежести позволила бы peer-у продавить собственный timestamp поверх наблюдения, которое нода действительно сделала.

Время в будущем отвергается на входе — отправитель единственный, кому выгодно выглядеть недавно онлайн. Отказ от строки никогда не означает отказа от диалога: запрос chatlog пропускает будущие строки, но возвращает честное сообщение за ними, поэтому подделка стоит подделывающему его собственной строки last-online, а не стирает её.

Нода пишет `last_online_at` не чаще одного раза на контакт в минуту на DM-пути. Запись означает маршалинг всех контактов и перезапись trust-файла, а входящий DM — включая ретраи и повторный gossip, приходящие до гейта дедупликации — покупал бы по такой записи каждый. Durable-значению достаточно пережить рестарт, поэтому минутное разрешение там ничего не стоит, а работающий сайдбар всё равно узнаёт о каждом приходе через `identity.presence.observed`. Сегодняшнее время отображается локальным `HH:MM`, затем используются «Вчера», локализованная plural-форма для 2–6 календарных дней и соответствующая локали короткая дата. В компактной строке визуальный timestamp скрывается раньше, чем начнёт отнимать место у имени; accessibility по-прежнему получает полное значение. Clickable-строка контакта публикует одно итоговое описание («Онлайн», «Последний раз онлайн: …» либо комбинацию с неизвестным статусом), поэтому дочерние avatar/timestamp операции не затирают друг друга. В шапке чата видны тот же аватар присутствия и локализованный статус.

### Архитектура RPC

```mermaid
flowchart TD
    subgraph External["Внешние клиенты"]
        CLI[corsa-cli]
        API[Сторонние инструменты]
    end

    subgraph Desktop["Desktop приложение"]
        CON[Модалка консоли]
        WIN[Главное окно]
    end

    subgraph RPC["RPC слой"]
        HTTP[HTTP сервер]
        CMD[CommandTable]
    end

    subgraph Commands["Группы команд"]
        SYS[System: help, ping, version]
        NET[Network: getPeers, addPeer]
        ID[Identity: fetchContacts,<br/>fetchTrustedContacts]
        MSG[Messages: sendDm,<br/>fetchMessages]
        CHAT[Chatlog: fetchChatlogPreviews]
        METRICS[Metrics: fetchTrafficHistory]
        DIAG[Diagnostic: recordPeerTraffic*,<br/>stopPeerTrafficRecording]
    end

    subgraph Core["Core сервисы"]
        NODE[node.Service]
        ROUTER[DMRouter]
        CHATLOG[chatlog.Store]
        CAP[CaptureManager]
    end

    CLI --> HTTP
    API --> HTTP
    HTTP --> CMD
    CON --> CMD
    CMD --> SYS
    CMD --> NET
    CMD --> ID
    CMD --> MSG
    CMD --> CHAT
    CMD --> METRICS
    CMD --> DIAG
    SYS --> NODE
    NET --> NODE
    ID --> NODE
    MSG --> NODE
    MSG --> ROUTER
    CHAT --> CHATLOG
    DIAG --> CAP
```

*Архитектура RPC*

`CommandTable` — единый реестр всех доступных команд. Desktop UI вызывает `Execute()` напрямую (без HTTP round-trip). Внешние клиенты работают через HTTP сервер, который оборачивает тот же `CommandTable`.

### Модалка консоли — индикаторы записи трафика

Окно консоли (открывается кнопкой консоли в нижней строке карточки ввода) отображает диагностическую информацию по каждому peer'у. Когда capture-сессия активна, появляются следующие UI-элементы:

- **Точка записи** — маленький красный эллипс на заголовке peer-карточки рядом с адресом. Виден когда `NodeStatus.CaptureSessions` содержит запись с `Active=true` и `ConnID`, совпадающим со строкой пира.
- **Строка информации о записи** — отображается под данными здоровья peer-карточки. Показывает scope (`conn_id` / `ip` / `all`), путь к файлу (выделяемый текст), время старта записи и количество потерянных событий если ненулевое. Строка ошибки показывается если capture writer столкнулся с ошибкой диска.
- **Баннер остановки записи** — красный баннер вверху вкладки peers. Виден когда `NodeStatus.CaptureSessions` содержит хотя бы одну запись с `Active=true`. Содержит кнопку "Stop all", которая отправляет `stopPeerTrafficRecording scope=all` через `CommandTable.Execute()`.

Capture-сессии хранятся в отдельном поле `map[domain.ConnID]service.CaptureSession` на `NodeStatus` — независимо от `PeerHealth`. Это разделение гарантирует, что capture-bookkeeping не может повредить строки peer-health: capture-start никогда не материализует строку пира, а capture-stop никогда не вычищает поля. UI определяет видимость записи, обращаясь по `ConnID` пира к этой карте.

Состояние изначально заполняется из `ProbeNode` при старте — `captureSessionsFromFrame` извлекает по одной `CaptureSession` на каждую запись `fetch_peer_health` с выставленным флагом `Recording` — и поддерживается актуальным через две ebus-темы, публикуемые из `traffic_capture_bridge.go`:

- `TopicCaptureSessionStarted` вставляет `CaptureSession` по ключу `ConnID` со значениями `Active=true`, `FilePath`, `StartedAt`, `Scope`, `Format`, скопированными из события. Неизвестный/пустой `Format` подменяется на `domain.CaptureFormatCompact`. Перезапуск на том же `ConnID` перезатирает любую "залежавшуюся" остановленную запись, чтобы сбросить диагностические счётчики.
- `TopicCaptureSessionStopped` помечает соответствующую запись как `Active=false`, фиксирует `StoppedAt` через инжектируемые часы монитора и записывает терминальные `Error` / `DroppedEvents`. Остановленные записи живут `NodeStatusMonitor.captureRetention` (по умолчанию 60 секунд), чтобы UI мог показать причину сбоя после ухода writer'а. Stop для неизвестного `ConnID` логируется и игнорируется — никаких побочек на peer-строки.

Ленивая чистка по TTL запускается в начале каждого `applyCaptureStarted` и в конце каждого `applyCaptureStopped`: записи, у которых `StoppedAt` старше `captureRetention`, удаляются in-place. Фоновой goroutine нет — частота чистки ограничена частотой вызовов capture-обработчиков, что приемлемо: остановленная сессия важна для UI ровно до тех пор, пока пользователь смотрит на неё.

Payload `CaptureSessionStarted` несёт overlay-идентичность (`Address`, `PeerID`, `Direction`), чтобы UI мог подписать запись, даже когда соответствующая строка `PeerHealth` ещё не пришла — лейбл читается прямо из `CaptureSession`, а не через cross-reference с peer-строкой. Это устраняет прежний класс багов, когда capture-only placeholder-строки выживали после stop, ошибочно "graduate"-или через address-scoped traffic-события или молча перезатирали реальное health-состояние.

Контракт payload разрешает пустой `Address`, если publisher не смог разрешить соединение (оно было закрыто между `StartCapture` и публикацией или никогда не отслеживалось). Сессия всё равно сохраняется в `NodeStatus.CaptureSessions`, чтобы writer оставался виден для пути "Stop all recordings", но desktop-fallback считает такие сессии неопознанными: `captureHasIdentity` возвращает false, когда оба поля `Address` и `PeerID` пусты, и `mergeCapturesIntoPeers` / `countUniquePeers` / `countConnectedPeers` их пропускают. Без этого фильтра неопознанные captures рендерились бы как пустые peer-карточки и все коллапсировали бы в единственную фантомную запись под пустым ключом дедупа (`peerIdentityKey("", "") == ""`), раздувая `known_peers` / `connected_peers` ровно на один элемент вне зависимости от количества активных неопознанных captures.

`mergeCapturesIntoPeers` сверяет каждую активную capture со списком `peers` по трём упорядоченным правилам: (1) строка с тем же `ConnID` авторитетна и capture пропускается; (2) иначе, если существует address-level placeholder с `ConnID=0` (создан `applySlotStateDelta` либо `applyPeerPendingDelta`) и совпадающим `Address`, placeholder promote'ится на месте — `ConnID`, `Direction` и `Connected` берутся из capture, а `SlotState`, `PendingCount` и уже наблюдаемый `PeerID` сохраняются; (3) иначе через `synthesizePeerHealthFromCapture` добавляется новая синтетическая строка. Promotion исключает split-state дубликат, при котором slot-only placeholder и сиротская capture для одного и того же peer'а рендерились бы как две отдельные карточки до прихода следующей health-delta. При этом инвариант "не мутировать слайс вызывающего" сохраняется через copy-on-write: входной слайс клонируется при первой же promotion, чтобы диагностические снапшоты продолжали видеть исходный placeholder без изменений.
