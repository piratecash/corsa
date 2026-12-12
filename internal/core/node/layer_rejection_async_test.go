package node

import (
	"go/ast"
	"go/parser"
	"go/token"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"

	"github.com/piratecash/corsa/internal/core/config"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/protocol"
)

// TestRefusalDoesNotWaitForItsNotice: the notice of a final refusal is
// sealed and handed to the send path off the receive path, so a send path
// that does not return never holds up the admission of the next frame.
func TestRefusalDoesNotWaitForItsNotice(t *testing.T) {
	t.Parallel()
	svc := newTestService(t, config.NodeTypeFull)
	svc.RegisterMessageStore(newChatlogBackedStore(t, domain.PeerIdentityFromWire(svc.Address())))
	author := registerSenderKey(t, svc)
	release := make(chan struct{})
	entered := make(chan struct{}, 1)
	submitter := NewMockcontrolDMSubmitter(t)
	submitter.EXPECT().submitControlDM(mock.Anything).RunAndReturn(func(frame protocol.Frame) protocol.Frame {
		entered <- struct{}{}
		<-release
		return protocol.Frame{Type: "message_stored", Topic: frame.Topic, ID: frame.ID}
	}).Once()
	svc.controlDMs = submitter
	t.Cleanup(func() {
		close(release)
		svc.WaitBackground()
	})
	id, err := protocol.NewMessageID()
	if err != nil {
		t.Fatal(err)
	}
	createdAt := time.Now().UTC().Truncate(time.Second)
	body, _ := refusedEnvelopeForTest(t, svc, author, id, createdAt)

	admitted := make(chan struct{})
	go func() {
		defer close(admitted)
		svc.storeIncomingMessage(t.Context(), incomingMessage{
			ID: id, Topic: "dm", Sender: author.Address, Recipient: svc.Address(),
			Flag: protocol.MessageFlagSenderDelete, CreatedAt: createdAt, Body: body,
		}, true)
	}()
	select {
	case <-admitted:
	case <-time.After(5 * time.Second):
		t.Fatal("the refusal waited for its notice to be sent")
	}
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the notice was never handed to the send path")
	}
}

// refusalPathFuncs are the functions a final refusal runs after the
// admission read. None of them may read the envelope again.
var refusalPathFuncs = []string{
	"refuseLayeredEnvelope", "rememberLayeredRefusal", "logLayeredRefusal", "dispatchLayerRejected",
	"prepareLayerRejected", "sendLayerRejected", "logLayerRejectedSend", "authorBoxKey", "attachedBoxPairValid",
}

// rereadsEnvelope reports whether name is one of the envelope reads: the
// reader's methods, the classifier, and any Verify*Envelope* function.
func rereadsEnvelope(name string) bool {
	switch name {
	case "AdmitDataEnvelope", "ReadForMessage", "DecryptForMessage", "DataEnvelopeReceiptPolicy", "InspectEnvelope":
		return true
	}
	return strings.HasPrefix(name, "Verify") && strings.Contains(name, "Envelope")
}

// TestRefusalReadsTheEnvelopeOnce: the refusal names the envelope by the
// fingerprint of the read that refused it; it never verifies or parses the
// envelope a second time on the receive path or in the notice job. The
// scan covers the refusal path by function, not the whole file: the
// outbox reseed in the same file reads own envelopes legitimately.
func TestRefusalReadsTheEnvelopeOnce(t *testing.T) {
	t.Parallel()
	wanted := map[string]bool{}
	for _, name := range refusalPathFuncs {
		wanted[name] = false
	}
	for _, path := range []string{"layered_admission.go", "service.go"} {
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatal(err)
		}
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok {
				continue
			}
			if _, onPath := wanted[fn.Name.Name]; !onPath {
				continue
			}
			wanted[fn.Name.Name] = true
			// Every name is an identifier, the selected one of x.Name
			// included, so this catches method calls, package functions
			// and dot-imported ones alike.
			ast.Inspect(fn.Body, func(node ast.Node) bool {
				if id, ok := node.(*ast.Ident); ok && rereadsEnvelope(id.Name) {
					t.Errorf("%s calls %s: the refusal re-reads the envelope", fn.Name.Name, id.Name)
				}
				return true
			})
		}
	}
	for name, found := range wanted {
		if !found {
			t.Errorf("refusal path function %s not found: the scan would pass for nothing", name)
		}
	}
}

// TestImportedRefusedEnvelopeIsRefusedWithoutNotice: importMessage has no
// delivery side effects, so a layered envelope addressed to this node that
// the import refuses for good sends its author nothing, and the RPC answers
// with the refusal's own code instead of message_known.
func TestImportedRefusedEnvelopeIsRefusedWithoutNotice(t *testing.T) {
	t.Parallel()
	svc := newTestService(t, config.NodeTypeFull)
	svc.RegisterMessageStore(newChatlogBackedStore(t, domain.PeerIdentityFromWire(svc.Address())))
	author := registerSenderKey(t, svc)
	sent := captureControlDMsForTest(t, svc)
	id, err := protocol.NewMessageID()
	if err != nil {
		t.Fatal(err)
	}
	createdAt := time.Now().UTC().Truncate(time.Second)
	body, _ := refusedEnvelopeForTest(t, svc, author, id, createdAt)

	reply := svc.importMessageFrame(t.Context(), protocol.Frame{
		Type: "import_message", ID: string(id), Topic: "dm", Address: author.Address, Recipient: svc.Address(),
		Flag: string(protocol.MessageFlagSenderDelete), CreatedAt: createdAt.Format(time.RFC3339), Body: body,
	})
	svc.WaitBackground()

	if reply.Type != "error" || reply.Code != protocol.ErrCodeLayeredEnvelopeRefused {
		t.Errorf("import reply = %s/%q, want error %q", reply.Type, reply.Code, protocol.ErrCodeLayeredEnvelopeRefused)
	}
	if notices, _ := sent.notices(t, svc, author); len(notices) != 0 {
		t.Errorf("an import sent layer_rejected: %+v", notices)
	}
}

// TestLocalSendOfRefusedEnvelopeAnswersTheRefusal: a local send_message of
// a layered envelope addressed to this node that it refuses for good is
// answered with the refusal's code, not with message_known — the client
// reads message_known as success — and sends nothing on its own.
func TestLocalSendOfRefusedEnvelopeAnswersTheRefusal(t *testing.T) {
	t.Parallel()
	svc := newTestService(t, config.NodeTypeFull)
	svc.RegisterMessageStore(newChatlogBackedStore(t, domain.PeerIdentityFromWire(svc.Address())))
	author := registerSenderKey(t, svc)
	sent := captureControlDMsForTest(t, svc)
	id, err := protocol.NewMessageID()
	if err != nil {
		t.Fatal(err)
	}
	createdAt := time.Now().UTC().Truncate(time.Second)
	body, _ := refusedEnvelopeForTest(t, svc, author, id, createdAt)

	reply := svc.storeMessageFrame(t.Context(), protocol.Frame{
		Type: "send_message", ID: string(id), Topic: "dm", Address: author.Address, Recipient: svc.Address(),
		Flag: string(protocol.MessageFlagSenderDelete), CreatedAt: createdAt.Format(time.RFC3339), Body: body,
	})
	svc.WaitBackground()

	if reply.Type != "error" || reply.Code != protocol.ErrCodeLayeredEnvelopeRefused {
		t.Errorf("send_message reply = %s/%q, want error %q", reply.Type, reply.Code, protocol.ErrCodeLayeredEnvelopeRefused)
	}
	if notices, _ := sent.notices(t, svc, author); len(notices) != 0 {
		t.Errorf("a local send sent layer_rejected: %+v", notices)
	}
}

// TestStuckSendPathBoundsTheNoticeJobs: the notice budget bounds how fast
// notice jobs start, not how many run at once. A send path that never
// returns must not let them pile up: beyond a fixed number in flight a
// notice is dropped without waiting, and dropping it spends no budget.
func TestStuckSendPathBoundsTheNoticeJobs(t *testing.T) {
	t.Parallel()
	svc := newTestService(t, config.NodeTypeFull)
	svc.RegisterMessageStore(newChatlogBackedStore(t, domain.PeerIdentityFromWire(svc.Address())))
	release := make(chan struct{})
	var entered atomic.Int32
	submitter := NewMockcontrolDMSubmitter(t)
	submitter.EXPECT().submitControlDM(mock.Anything).RunAndReturn(func(frame protocol.Frame) protocol.Frame {
		entered.Add(1)
		<-release
		return protocol.Frame{Type: "message_stored", Topic: frame.Topic, ID: frame.ID}
	}).Maybe()
	svc.controlDMs = submitter
	t.Cleanup(func() {
		close(release)
		svc.WaitBackground()
	})

	arrivals := maxLayerRejectedSendsInFlight + 3
	for i := 0; i < arrivals; i++ {
		author := registerSenderKey(t, svc)
		id, err := protocol.NewMessageID()
		if err != nil {
			t.Fatal(err)
		}
		createdAt := time.Now().UTC().Truncate(time.Second)
		body, _ := refusedEnvelopeForTest(t, svc, author, id, createdAt)
		svc.storeIncomingMessage(t.Context(), incomingMessage{
			ID: id, Topic: "dm", Sender: author.Address, Recipient: svc.Address(),
			Flag: protocol.MessageFlagSenderDelete, CreatedAt: createdAt, Body: body,
		}, true)
	}

	deadline := time.Now().Add(5 * time.Second)
	for entered.Load() < int32(maxLayerRejectedSendsInFlight) && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	time.Sleep(100 * time.Millisecond)
	if got := entered.Load(); got != int32(maxLayerRejectedSendsInFlight) {
		t.Fatalf("%d notice jobs reached the stuck send path, want %d", got, maxLayerRejectedSendsInFlight)
	}
	svc.layerRejections.mu.Lock()
	tokens := svc.layerRejections.budget.shared.tokens
	svc.layerRejections.mu.Unlock()
	if spent := layerRejectionGlobalPolicy.burst - tokens; spent > float64(maxLayerRejectedSendsInFlight)+0.5 {
		t.Errorf("the global budget paid for %.1f notices, want %d: a dropped notice spent budget", spent, maxLayerRejectedSendsInFlight)
	}
}
