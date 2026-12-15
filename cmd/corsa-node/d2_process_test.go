package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/protocol"
)

// Build ./cmd/corsa-node and set CORSA_TEST_NODE_BINARY to its path. Every
// daemon has its own data directory. Only R1 in the repair case is unpinned.
func TestStockD2FourProcessLookup(t *testing.T) {
	testStockD2Lookup(t, false, false, "")
}

func TestStockD2RepairAfterRelayLoss(t *testing.T) {
	testStockD2Lookup(t, true, false, "")
}

func TestStockD2ColdStart(t *testing.T) {
	testStockD2Lookup(t, false, true, "")
}

// Pin each position in turn to the released protocol 31 implementation.
// In particular, A cannot infer the proof domain from its first hop alone.
func TestStockD2MixedProtocolLookup(t *testing.T) {
	if os.Getenv("CORSA_TEST_V31") == "" {
		t.Skip("set CORSA_TEST_V31 to the v2.9.75 corsa-node binary")
	}
	for _, legacy := range []string{"A", "R1", "R2", "T"} {
		t.Run(legacy, func(t *testing.T) { testStockD2Lookup(t, false, false, legacy) })
	}
	t.Run("replace_legacy_R2", func(t *testing.T) { testStockD2Lookup(t, true, false, "R2") })
}

func testStockD2Lookup(t *testing.T, repair, cold bool, legacy string) {
	t.Helper()
	binary := os.Getenv("CORSA_TEST_NODE_BINARY")
	if binary == "" {
		t.Skip("set CORSA_TEST_NODE_BINARY to a stock corsa-node build")
	}
	binary, err := filepath.Abs(binary)
	if err != nil {
		t.Fatal(err)
	}
	const (
		a = iota
		r1
		r2
		target
		r3
		witness
	)
	names := []string{"A", "R1", "R2", "T"}
	// T pins itself to listen without making any outbound connection.
	dest := []int{r1, r2, target, target}
	order := []int{target, r2, r1, a}
	if repair || cold {
		names = append(names, "R3", "W")
		dest = []int{r1, witness, r1, r2, target, r3}
		order = []int{r2, target, r3, witness, r1, a}
		if cold {
			// No R2, no prior R1–R3 session and no disconnect trigger.
			order = []int{target, r3, witness, r1, a}
			dest[target] = target
		}
	}
	keys := make([]*identity.Identity, len(names))
	ids := make([]domain.PeerIdentity, len(names))
	peer, control := make([]net.Listener, len(names)), make([]net.Listener, len(names))
	stop := make([]func(), len(names))
	listen := func(address string) net.Listener {
		ln, err := net.Listen("tcp", address)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = ln.Close() })
		return ln
	}
	// From R1, both R2 and R3 occupy the target bucket. W is farther
	// from T than R1 and cannot serve as a forwarding shortcut.
	prefix := [...]byte{a: 0x80, r1: 0x80, r2: 0, target: 0, r3: 0x40, witness: 0xc0}
	for _, i := range []int{target, a, r1, r2, r3, witness}[:len(names)] {
		for {
			keys[i], err = identity.Generate()
			if err != nil {
				t.Fatal(err)
			}
			ids[i] = domain.PeerIdentityFromWire(keys[i].Address)
			if (ids[i][0]^ids[target][0])&0xc0 == prefix[i] {
				break
			}
		}
		address := "127.0.0.1:0"
		if i == r3 {
			// The connection manager admits one automatic candidate per IP.
			address = "[::1]:0"
		}
		peer[i], control[i] = listen(address), listen("127.0.0.1:0")
	}
	password := rand.Text()
	for _, i := range order {
		dir := t.TempDir()
		path := filepath.Join(dir, "identity.json")
		if err := identity.Save(path, keys[i]); err != nil {
			t.Fatal(err)
		}
		next := peer[dest[i]].Addr().String()
		pin := next
		if (repair || cold) && i == r1 {
			pin = ""
		}
		_, peerPort, _ := net.SplitHostPort(peer[i].Addr().String())
		_, rpcPort, _ := net.SplitHostPort(control[i].Addr().String())
		exe := binary
		if names[i] == legacy {
			exe, err = filepath.Abs(os.Getenv("CORSA_TEST_V31"))
			if err != nil {
				t.Fatal(err)
			}
		}
		cmd := exec.CommandContext(t.Context(), exe)
		cmd.Dir = dir
		cmd.Env = []string{
			"CORSA_DATA_DIR=" + dir, "CORSA_IDENTITY_PATH=" + path,
			"CORSA_LISTENER=1", "CORSA_NODE_TYPE=full",
			"CORSA_LISTEN_ADDRESS=" + peer[i].Addr().String(), "CORSA_ADVERTISE_PORT=" + peerPort,
			"CORSA_BOOTSTRAP_PEERS=" + next, "CORSA_CONNECT_ONLY=" + pin,
			"CORSA_RPC_HOST=127.0.0.1", "CORSA_RPC_PORT=" + rpcPort,
			"CORSA_RPC_USERNAME=test", "CORSA_RPC_PASSWORD=" + password,
		}
		// Current full nodes must initiate and relay with no role override.
		if i == target {
			cmd.Env = append(cmd.Env, "CORSA_D1_ROLE=responder")
		} else if names[i] == legacy {
			cmd.Env = append(cmd.Env, "CORSA_D1_ROLE=xor")
		}
		var diagnostic bytes.Buffer
		cmd.Stderr = &diagnostic
		_ = peer[i].Close()
		_ = control[i].Close()
		if err := cmd.Start(); err != nil {
			t.Fatalf("%s: %v", names[i], err)
		}
		stop[i] = sync.OnceFunc(func() {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		})
		t.Cleanup(func() {
			stop[i]()
			if t.Failed() {
				log := diagnostic.Bytes()
				t.Logf("%s process: %s", names[i], log[max(0, len(log)-1800):])
			}
		})
	}

	transport := &http.Transport{}
	t.Cleanup(transport.CloseIdleConnections)
	client := &http.Client{Transport: transport, Timeout: 15 * time.Second}
	call := func(ctx context.Context, i int, command string, args map[string]string, wantStatus int, out any) error {
		payload, err := json.Marshal(map[string]any{"command": command, "args": args})
		if err != nil {
			return err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+control[i].Addr().String()+"/rpc/v1/exec", bytes.NewReader(payload))
		if err != nil {
			return err
		}
		req.SetBasicAuth("test", password)
		req.Header.Set("Content-Type", "application/json")
		resp, err := client.Do(req)
		if err != nil {
			return err
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != wantStatus {
			raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
			return fmt.Errorf("%s: HTTP %d: %s", command, resp.StatusCode, raw)
		}
		if out == nil {
			return nil
		}
		return json.NewDecoder(resp.Body).Decode(out)
	}
	lost := cold
	checkChain := func(ctx context.Context) error {
		for i := range names {
			if lost && i == r2 {
				continue
			}
			var live struct {
				Connections []struct{ Identity, Direction string }
			}
			if err := call(ctx, i, "getActiveConnections", nil, http.StatusOK, &live); err != nil {
				return err
			}
			var want, got []string
			for from, to := range dest {
				if from == to || (lost && (from == r2 || to == r2)) {
					continue
				}
				if from == i {
					want = append(want, keys[to].Address)
				}
				if to == i {
					want = append(want, keys[from].Address)
				}
			}
			if lost && i == r1 {
				want = append(want, keys[r3].Address)
			}
			if lost && i == r3 {
				want = append(want, keys[r1].Address)
			}
			for _, conn := range live.Connections {
				if lost && i == r1 && conn.Identity == keys[r3].Address && conn.Direction != "outbound" {
					return fmt.Errorf("R1 did not dial R3: %s", conn.Direction)
				}
				got = append(got, conn.Identity)
			}
			slices.Sort(want)
			slices.Sort(got)
			if !slices.Equal(got, want) {
				return fmt.Errorf("%s peers %v, want %v", names[i], got, want)
			}
		}
		return nil
	}
	waitForChain := func() {
		t.Helper()
		startup, cancel := context.WithTimeout(t.Context(), 25*time.Second)
		defer cancel()
		for {
			err := checkChain(startup)
			if err == nil {
				break
			}
			select {
			case <-startup.Done():
				t.Fatalf("chain not ready: %v", err)
			case <-time.After(100 * time.Millisecond):
			}
		}
	}
	waitForChain()
	if err := call(t.Context(), a, "findNode", map[string]string{"target": keys[a].Address}, http.StatusBadRequest, nil); err != nil {
		t.Fatalf("initiator accepted its own identity or returned the wrong error: %v", err)
	}
	if err := call(t.Context(), target, "findNode", map[string]string{"target": keys[a].Address}, http.StatusNotFound, nil); err != nil {
		t.Fatalf("ordinary responder lookup RPC: %v", err)
	}
	lookup := func() protocol.FindNodeRequest {
		t.Helper()
		var result struct{ Request, Answer json.RawMessage }
		if err := call(t.Context(), a, "findNode", map[string]string{"target": keys[target].Address}, http.StatusOK, &result); err != nil {
			t.Fatal(err)
		}
		request, err := protocol.ParseFindNodeRequest(result.Request)
		if err != nil || request.Target != ids[target] {
			t.Fatalf("wrong A request target %s: %v", request.Target, err)
		}
		answer, err := protocol.ParseFindNodeAnswer(result.Answer)
		if err != nil {
			t.Fatal(err)
		}
		want := domain.NetworkID(domain.MainnetID)
		if legacy != "" && (!lost || legacy != "R2") {
			want = domain.LegacyMainnetID
		}
		if request.Mainnet != (legacy != "A" && legacy != "R1") || answer.SigningNetwork() != want {
			t.Fatalf("legacy=%q: first hop mainnet=%t, answer network=%s", legacy, request.Mainnet, answer.SigningNetwork())
		}
		if err := protocol.VerifyFindNodeAnswer(answer, request, want); err != nil {
			t.Fatalf("T signature for A's challenge: %v", err)
		}
		if err := checkChain(t.Context()); err != nil {
			t.Fatal(err)
		}
		return request
	}
	first := lookup()
	if legacy == "" && !repair && !cold {
		for _, i := range []int{a, r1, r2, target} {
			var stats domain.DHTStats
			if err := call(t.Context(), i, "getDHTStats", nil, http.StatusOK, &stats); err != nil {
				t.Fatal(err)
			}
			role := "xor"
			if i == target {
				role = "responder"
			}
			if stats.Role != role || stats.XORNeighbors < 1 || stats.BytesSent == 0 || stats.BytesReceived == 0 ||
				stats.LookupFailures != 0 || (i == a && (stats.LookupSuccesses != 1 || stats.AverageLookupMS <= 0)) ||
				(i != a && stats.LookupSuccesses != 0) {
				t.Fatalf("%s after signed lookup: %+v", names[i], stats)
			}
		}
	}
	if cold {
		t.Log("verified T signature over A → R1 → R3 → T without any prior relay loss")
		return
	}
	t.Logf("verified T signature for A over A → R1 → R2 → T (first hop mainnet=%t)", first.Mainnet)
	if !repair {
		return
	}
	var known struct{ Peers []struct{ Address string } }
	if err := call(t.Context(), r1, "listPeers", nil, http.StatusOK, &known); err != nil {
		t.Fatal(err)
	}
	var hasSeed bool
	for _, entry := range known.Peers {
		switch entry.Address {
		case peer[r3].Addr().String():
			t.Fatal("R1 already knew R3 before R2 stopped")
		case peer[witness].Addr().String():
			hasSeed = true
		}
	}
	if !hasSeed {
		t.Fatal("R1 has no bootstrap witness in listPeers")
	}
	stop[r2]()
	lost = true
	waitForChain()
	second := lookup()
	if first.ID == second.ID || first.Challenge == second.Challenge {
		t.Fatal("lookup after relay loss reused the first request")
	}
	t.Log("verified fresh T signature for A over A → R1 → R3 → T after R2 stopped")
}
