package rpc_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"

	"github.com/piratecash/corsa/internal/core/config"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/ebus"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/node"
	"github.com/piratecash/corsa/internal/core/protocol"
	"github.com/piratecash/corsa/internal/core/rpc"
	"github.com/piratecash/corsa/internal/core/service"
	"github.com/piratecash/corsa/internal/core/storage"
	"github.com/piratecash/corsa/internal/core/storage/migrations"
	"github.com/piratecash/corsa/internal/testutil/secretscan"
)

// layered_dm_leak_test.go drives the post-quantum direct message end to end
// through the production stack — two running nodes, their state
// databases, desktop clients, routers and the RPC command tables the
// desktop and the SDK register — and scans everything that leaves the
// owner's keys: the RPC answers of every new command, the mp1. frames on
// the wire and in history, the identity records with layer_keys, the
// pd2. rows of the pending queue, the metadata of the chatlog rows, the
// database files themselves, the views and echoes the interface renders,
// and every log line written meanwhile. Each identity's signing key and
// seed, box key, the layer key derivation (its PRK and seed_gen, which is
// the ML-KEM decapsulation key in its 64-byte form) and the pending seal
// key are looked for in every encoding the scanner knows, the decimal one
// included.

// leakTestNode is one node of the stack with the RPC table on top.
type leakTestNode struct {
	id       *identity.Identity
	svc      *node.Service
	client   *service.DesktopClient
	table    *rpc.CommandTable
	dataDir  string
	database *storage.Database
}

func startLeakTestNode(t *testing.T, listen string, peers ...string) *leakTestNode {
	t.Helper()
	id, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	cfg := config.Node{
		ListenAddress:     listen,
		BootstrapPeers:    peers,
		Type:              domain.NodeTypeFull,
		EnableDatagramV1:  true,
		TrustStorePath:    filepath.Join(dir, "trust.json"),
		PeersStatePath:    filepath.Join(dir, "peers.json"),
		ChatLogDir:        dir,
		AllowPrivatePeers: true,
	}
	database, err := storage.Open(context.Background(), storage.Config{
		ExplicitPath: filepath.Join(dir, "state.db"),
		Owner:        domain.PeerIdentityFromWire(id.Address),
		Catalog:      migrations.Catalog(),
	})
	if err != nil {
		t.Fatalf("open the state database: %v", err)
	}
	bus := ebus.New()
	svc := node.NewService(cfg, id, bus)
	client := service.NewDesktopClient(config.App{Version: "leak-test"}, cfg, id, svc, database)
	router, err := service.NewDMRouter(client, service.DMRouterOpts{EventBus: bus})
	if err != nil {
		t.Fatalf("create the router: %v", err)
	}
	table := rpc.NewCommandTable()
	rpc.RegisterAllCommands(table, svc, client, router, nil)
	rpc.RegisterDesktopOverrides(table, client, svc)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = svc.Run(ctx)
	}()
	router.Start()
	var once sync.Once
	t.Cleanup(func() {
		once.Do(func() {
			router.StopLoops(10 * time.Second)
			router.ShutdownDrain(10 * time.Second)
			cancel()
			<-done
			svc.WaitBackground()
			bus.Shutdown()
			_ = database.Close()
		})
	})
	return &leakTestNode{id: id, svc: svc, client: client, table: table, dataDir: dir, database: database}
}

func (n *leakTestNode) address() domain.PeerIdentity {
	return domain.PeerIdentityFromWire(n.id.Address)
}

// addSecrets adds every secret of n's identity the scan looks for.
func (n *leakTestNode) addSecrets(t *testing.T, secrets secretscan.Secrets, label string) {
	t.Helper()
	seed := n.id.PrivateKey.Seed()
	secrets.AddEd25519(label, n.id.PrivateKey)
	secrets.Add(label+"/box-private", n.id.BoxPrivateKey.Bytes())
	network := n.svc.LayerNetwork().String()
	if _, err := secrets.AddLayerKeygen(label, seed, network, 1); err != nil {
		t.Fatal(err)
	}
	self := n.address()
	if _, err := secrets.AddPendingSeal(label, seed, network, self[:]); err != nil {
		t.Fatal(err)
	}
	if _, err := secrets.AddPendingSeal(label+"/mainnet", seed, domain.MainnetID, self[:]); err != nil {
		t.Fatal(err)
	}
}

// importContact gives n the keys of peer and nothing about its layer.
func (n *leakTestNode) importContact(t *testing.T, peer *identity.Identity) {
	t.Helper()
	reply := n.svc.HandleLocalFrame(protocol.Frame{Type: "import_contacts", Contacts: []protocol.ContactFrame{{
		Address: peer.Address,
		PubKey:  identity.PublicKeyBase64(peer.PublicKey),
		BoxKey:  identity.BoxPublicKeyBase64(peer.BoxPublicKey),
		BoxSig:  identity.SignBoxKeyBinding(peer),
	}}})
	if reply.Type != "contacts_imported" {
		t.Fatalf("import contact: %s/%s", reply.Type, reply.Code)
	}
}

// leakCorpus collects every artifact the test scans, by name.
type leakCorpus map[string]string

// execute runs one command on n's table and keeps its answer.
func (c leakCorpus) execute(t *testing.T, n *leakTestNode, name string, args map[string]interface{}) rpc.CommandResponse {
	t.Helper()
	response := n.table.Execute(rpc.CommandRequest{Name: name, Args: args, Ctx: t.Context()})
	if response.Error != nil {
		t.Fatalf("%s: %v", name, response.Error)
	}
	c[fmt.Sprintf("rpc %s %d", name, len(c))] = string(response.Data)
	return response
}

// render keeps value under every format verb and as JSON, when it has one.
func (c leakCorpus) render(name string, value any) {
	for _, verb := range secretscan.Verbs {
		c[name+" "+verb] = fmt.Sprintf(verb, value)
	}
	if encoded, err := json.Marshal(value); err == nil {
		c[name+" json"] = string(encoded)
	}
}

// files keeps the bytes of every file under dir.
func (c leakCorpus) files(t *testing.T, label, dir string) {
	t.Helper()
	err := filepath.WalkDir(dir, func(path string, entry os.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		content, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		c[label+" file "+entry.Name()] = string(content)
		return nil
	})
	if err != nil {
		t.Fatalf("read the files of %s: %v", label, err)
	}
}

// tables keeps every row of every table of n's state database, every
// column rendered as text.
func (c leakCorpus) tables(t *testing.T, label string, n *leakTestNode) {
	t.Helper()
	executor := n.database.Executor()
	names, err := executor.QueryContext(t.Context(), `SELECT name FROM sqlite_master WHERE type = 'table'`)
	if err != nil {
		t.Fatal(err)
	}
	var tableNames []string
	for names.Next() {
		var name string
		if err := names.Scan(&name); err != nil {
			t.Fatal(err)
		}
		tableNames = append(tableNames, name)
	}
	if err := names.Close(); err != nil {
		t.Fatal(err)
	}
	for _, name := range tableNames {
		rows, err := executor.QueryContext(t.Context(), `SELECT * FROM "`+name+`"`)
		if err != nil {
			t.Fatalf("read table %s: %v", name, err)
		}
		c[label+" table "+name] = renderRows(t, rows)
	}
}

func renderRows(t *testing.T, rows *sql.Rows) string {
	t.Helper()
	defer func() { _ = rows.Close() }()
	columns, err := rows.Columns()
	if err != nil {
		t.Fatal(err)
	}
	var out strings.Builder
	for rows.Next() {
		values := make([]sql.RawBytes, len(columns))
		pointers := make([]any, len(columns))
		for i := range values {
			pointers[i] = &values[i]
		}
		if err := rows.Scan(pointers...); err != nil {
			t.Fatal(err)
		}
		for i, value := range values {
			out.WriteString(columns[i] + "=" + string(value) + "\n")
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out.String()
}

func freeLeakTestAddress(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	return address
}

func waitForLeakTest(t *testing.T, budget time.Duration, what string, done func() bool) {
	t.Helper()
	deadline := time.Now().Add(budget)
	for !done() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// ownRow is the author's row id in the conversation with peer.
func ownRow(t *testing.T, n *leakTestNode, peer domain.PeerIdentity, id string) (service.DirectMessage, bool) {
	t.Helper()
	history, err := n.client.FetchConversation(context.Background(), peer)
	if err != nil {
		return service.DirectMessage{}, false
	}
	for _, message := range history {
		if message.ID == id {
			return message, true
		}
	}
	return service.DirectMessage{}, false
}

func waitLeftQueue(t *testing.T, n *leakTestNode, peer domain.PeerIdentity, id string) service.DirectMessage {
	t.Helper()
	var row service.DirectMessage
	waitForLeakTest(t, 30*time.Second, "the message leaving the queue", func() bool {
		var found bool
		row, found = ownRow(t, n, peer, id)
		return found && row.ReceiptStatus != string(domain.DeliveryStatusAwaitingKey)
	})
	return row
}

// sentID reads the message id from a sendDm answer.
func sentID(t *testing.T, response rpc.CommandResponse) string {
	t.Helper()
	var answer struct {
		ID         string `json:"id"`
		Protection string `json:"protection"`
	}
	if err := json.Unmarshal(response.Data, &answer); err != nil || answer.ID == "" {
		t.Fatalf("sendDm answered %s (%v)", response.Data, err)
	}
	return answer.ID
}

// TestLayeredDMArtifactsCarryNoSecret: see the file comment. Not parallel:
// the package logger and the global level are swapped to capture every
// line at trace level.
func TestLayeredDMArtifactsCarryNoSecret(t *testing.T) {
	var captured lockedBuffer
	restoreLogger, restoreLevel := log.Logger, zerolog.GlobalLevel()
	log.Logger = zerolog.New(&captured).Level(zerolog.TraceLevel)
	zerolog.SetGlobalLevel(zerolog.TraceLevel)
	t.Cleanup(func() {
		log.Logger = restoreLogger
		zerolog.SetGlobalLevel(restoreLevel)
	})

	recipientAddress := freeLeakTestAddress(t)
	recipient := startLeakTestNode(t, recipientAddress)
	author := startLeakTestNode(t, freeLeakTestAddress(t), recipientAddress)
	author.importContact(t, recipient.id)
	recipient.importContact(t, author.id)
	// Two contacts that never come online: one is marked classic until it
	// has keys, the other's message is sent without the layer by choice.
	marked, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	chosen, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	author.importContact(t, marked)
	author.importContact(t, chosen)
	markedID, chosenID := domain.PeerIdentityFromWire(marked.Address), domain.PeerIdentityFromWire(chosen.Address)

	secrets := secretscan.Secrets{}
	author.addSecrets(t, secrets, "author")
	recipient.addSecrets(t, secrets, "recipient")
	seedGen, err := secretscan.MLKEM768LayerSeed(author.id.PrivateKey.Seed(), author.svc.LayerNetwork().String(), 1)
	if err != nil {
		t.Fatal(err)
	}
	if label, found := secrets.Find(fmt.Sprintf("%d", seedGen)); !found || !strings.HasSuffix(label, "/decimal") {
		t.Fatalf("the scanner does not find the decimal rendering of seed_gen (found %q)", label)
	}

	corpus := leakCorpus{}
	waitForLeakTest(t, 30*time.Second, "the layer key channel", func() bool {
		request, err := domain.NewLayerKeyRequest(author.svc.LayerNetwork(), recipient.address(), domain.LayerKindMLKEM768, domain.None[domain.LayerKeyAnnouncement]())
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		result, _ := author.svc.EnsureLayerKey(ctx, request)
		return result.Key.Present()
	})

	// sendDm with its protection answer: the first message to the
	// recipient waits for the resolution, the second goes at once.
	first := sentID(t, corpus.execute(t, author, "sendDm", map[string]interface{}{"to": recipient.address().String(), "body": "first"}))
	requireLayeredRow(t, waitLeftQueue(t, author, recipient.address(), first))
	second := sentID(t, corpus.execute(t, author, "sendDm", map[string]interface{}{"to": recipient.address().String(), "body": "second"}))
	requireLayeredRow(t, waitLeftQueue(t, author, recipient.address(), second))
	waitForLeakTest(t, 30*time.Second, "both messages at the recipient", func() bool {
		history, err := recipient.client.FetchConversation(context.Background(), author.address())
		return err == nil && len(history) == 2
	})

	// A pending pd2. row, the contact's view, then the mark that sends it
	// classic, and the mark taken back.
	held := sentID(t, corpus.execute(t, author, "sendDm", map[string]interface{}{"to": markedID.String(), "body": "held for the mark"}))
	view, err := author.client.ContactProtection(t.Context(), markedID)
	if err != nil {
		t.Fatal(err)
	}
	corpus.render("contact protection while held", view)
	corpus.tables(t, "author while held", author)
	corpus.execute(t, author, "markContactClassicUntilKeys", map[string]interface{}{"identity": markedID.String()})
	waitLeftQueue(t, author, markedID, held)
	corpus.execute(t, author, "clearContactClassicUntilKeys", map[string]interface{}{"identity": markedID.String()})

	// A message sent without the layer by the author's choice.
	echo, err := author.client.SendDirectMessage(t.Context(), chosenID, domain.OutgoingDM{Body: "sent without the layer"})
	if err != nil {
		t.Fatal(err)
	}
	corpus.render("send echo", echo)
	if _, err := author.client.SendWaitingWithoutLayer(t.Context(), chosenID, domain.MessageID(echo.ID)); err != nil {
		t.Fatal(err)
	}
	waitLeftQueue(t, author, chosenID, echo.ID)

	// The release of the recipient's requirement, previewed and confirmed.
	view, err = author.client.ContactProtection(t.Context(), recipient.address())
	if err != nil {
		t.Fatal(err)
	}
	corpus.render("contact protection required", view)
	preview := corpus.execute(t, author, "previewContactLayerRelease", map[string]interface{}{"identity": recipient.address().String()})
	var token struct {
		ConfirmToken string `json:"confirm_token"`
	}
	if err := json.Unmarshal(preview.Data, &token); err != nil || token.ConfirmToken == "" {
		t.Fatalf("preview answered %s (%v)", preview.Data, err)
	}
	corpus.execute(t, author, "confirmContactLayerRelease", map[string]interface{}{"identity": recipient.address().String(), "confirm": token.ConfirmToken})

	for label, n := range map[string]*leakTestNode{"author": author, "recipient": recipient} {
		for _, command := range []string{"fetchChatlog", "fetchConversations", "fetchChatlogPreviews", "fetchDmHeaders"} {
			corpus.execute(t, n, command, nil)
		}
		corpus.execute(t, n, "fetchMessages", map[string]interface{}{"topic": "dm"})
		record, body := n.svc.SelfIdentityRecord()
		corpus[label+" own record body"] = string(record.Body)
		corpus[label+" own record sig"] = string(record.Sig)
		corpus.render(label+" own record", body)
		corpus.tables(t, label, n)
		corpus.files(t, label, n.dataDir)
	}
	corpus["log"] = captured.String()
	corpus.openEnvelopes()

	requireCorpusHolds(t, corpus, "mp1.", "pd2.", "layer_keys", "classic_reason", "send_without_layer", "awaiting_key", "confirm_token",
		"dm_queue_sent_without_layer_by_user")
	for what, rendered := range corpus {
		secrets.AssertAbsent(t, what, rendered)
	}
}

// encodedEnvelope finds what may be a dm-v1 envelope: its JSON travels
// base64url-encoded, so a secret inside it would be encoded twice and no
// rendering the scanner holds would match the outer text.
var encodedEnvelope = regexp.MustCompile(`[A-Za-z0-9_-]{120,}`)

// openEnvelopes adds the decoded JSON of every envelope found in the
// corpus, so the scan reaches the copies, the outer layer and the
// signature inside it.
func (c leakCorpus) openEnvelopes() {
	opened := leakCorpus{}
	for name, rendered := range c {
		for i, candidate := range encodedEnvelope.FindAllString(rendered, -1) {
			decoded, err := base64.RawURLEncoding.DecodeString(candidate)
			if err != nil || !json.Valid(decoded) {
				continue
			}
			opened[fmt.Sprintf("%s envelope %d", name, i)] = string(decoded)
		}
	}
	for name, rendered := range opened {
		c[name] = rendered
	}
}

// requireCorpusHolds fails unless each marker appears somewhere in the
// corpus: a scan of artifacts that never held the new data proves nothing.
func requireCorpusHolds(t *testing.T, corpus leakCorpus, markers ...string) {
	t.Helper()
	for _, marker := range markers {
		found := false
		for _, rendered := range corpus {
			if strings.Contains(rendered, marker) {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("no scanned artifact holds %q", marker)
		}
	}
}

func requireLayeredRow(t *testing.T, row service.DirectMessage) {
	t.Helper()
	if profile, layered := row.Protection.LayerProfile(); !layered || profile != domain.LayerProfile1 {
		t.Fatalf("the message left %s, want profile 1", row.Protection)
	}
}

// lockedBuffer is the log sink: the nodes log from many goroutines.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}
