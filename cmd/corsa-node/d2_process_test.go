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
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/protocol"
)

// Build ./cmd/corsa-node and set CORSA_TEST_NODE_BINARY to its path. Every
// daemon has its own data directory and can dial only its next loopback hop.
func TestStockD2FourProcessLookup(t *testing.T) {
	binary := os.Getenv("CORSA_TEST_NODE_BINARY")
	if binary == "" {
		t.Skip("set CORSA_TEST_NODE_BINARY to a stock corsa-node build")
	}
	binary, err := filepath.Abs(binary)
	if err != nil {
		t.Fatal(err)
	}
	names := [...]string{"A", "R1", "R2", "T"}
	var keys [4]*identity.Identity
	var ids [4]domain.PeerIdentity
	var peer, control [4]net.Listener
	listen := func() net.Listener {
		ln, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = ln.Close() })
		return ln
	}
	for i := range keys {
		keys[i], err = identity.Generate()
		if err != nil {
			t.Fatal(err)
		}
		ids[i] = domain.PeerIdentityFromWire(keys[i].Address)
		peer[i], control[i] = listen(), listen()
	}
	distance := func(id domain.PeerIdentity) domain.PeerIdentity {
		for i := range id {
			id[i] ^= ids[3][i]
		}
		return id
	}
	if distance(ids[1]).Compare(distance(ids[2])) < 0 {
		keys[1], keys[2] = keys[2], keys[1]
		ids[1], ids[2] = ids[2], ids[1]
	}
	password := rand.Text()
	for i := 3; i >= 0; i-- {
		dir := t.TempDir()
		path := filepath.Join(dir, "identity.json")
		if err := identity.Save(path, keys[i]); err != nil {
			t.Fatal(err)
		}
		// Pin T to its own address to leave it listening without an uplink.
		next := peer[min(i+1, 3)].Addr().String()
		role := "xor"
		if i == 3 {
			role = "responder"
		}
		_, peerPort, _ := net.SplitHostPort(peer[i].Addr().String())
		_, rpcPort, _ := net.SplitHostPort(control[i].Addr().String())
		cmd := exec.CommandContext(t.Context(), binary)
		cmd.Dir = dir
		cmd.Env = []string{
			"CORSA_DATA_DIR=" + dir, "CORSA_IDENTITY_PATH=" + path,
			"CORSA_LISTENER=1", "CORSA_NODE_TYPE=full", "CORSA_D1_ROLE=" + role,
			"CORSA_LISTEN_ADDRESS=" + peer[i].Addr().String(), "CORSA_ADVERTISE_PORT=" + peerPort,
			"CORSA_BOOTSTRAP_PEERS=" + next, "CORSA_CONNECT_ONLY=" + next,
			"CORSA_RPC_HOST=127.0.0.1", "CORSA_RPC_PORT=" + rpcPort,
			"CORSA_RPC_USERNAME=test", "CORSA_RPC_PASSWORD=" + password,
		}
		var diagnostic bytes.Buffer
		cmd.Stderr = &diagnostic
		_ = peer[i].Close()
		_ = control[i].Close()
		if err := cmd.Start(); err != nil {
			t.Fatalf("%s: %v", names[i], err)
		}
		t.Cleanup(func() {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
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
	checkChain := func(ctx context.Context) error {
		for i := range names {
			var live struct {
				Connections []struct{ Identity string }
			}
			if err := call(ctx, i, "getActiveConnections", nil, http.StatusOK, &live); err != nil {
				return err
			}
			var want, got []string
			if i > 0 {
				want = append(want, keys[i-1].Address)
			}
			if i+1 < len(keys) {
				want = append(want, keys[i+1].Address)
			}
			for _, conn := range live.Connections {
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
	var result struct{ Request, Answer json.RawMessage }
	if err := call(t.Context(), 0, "findNode", map[string]string{"target": keys[0].Address}, http.StatusBadRequest, nil); err != nil {
		t.Fatalf("initiator accepted its own identity or returned the wrong error: %v", err)
	}
	if err := call(t.Context(), 3, "findNode", map[string]string{"target": keys[0].Address}, http.StatusNotFound, nil); err != nil {
		t.Fatalf("ordinary responder lookup RPC: %v", err)
	}
	if err := call(t.Context(), 0, "findNode", map[string]string{"target": keys[3].Address}, http.StatusOK, &result); err != nil {
		t.Fatal(err)
	}
	request, err := protocol.ParseFindNodeRequest(result.Request)
	if err != nil || request.Target != ids[3] {
		t.Fatalf("wrong A request target %s: %v", request.Target, err)
	}
	answer, err := protocol.ParseFindNodeAnswer(result.Answer)
	if err != nil {
		t.Fatal(err)
	}
	if err := protocol.VerifyFindNodeAnswer(answer, request, "gazeta-devnet"); err != nil {
		t.Fatalf("T signature for A's challenge: %v", err)
	}
	if err := checkChain(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Log("verified T signature for A's challenge over A → R1 → R2 → T; neighbor identities matched before and after")
}
