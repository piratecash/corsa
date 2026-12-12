package rpc_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/mock"

	"github.com/piratecash/corsa/internal/core/config"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/rpc"
	rpcmocks "github.com/piratecash/corsa/internal/core/rpc/mocks"
)

// contact_layer_commands_test.go pins the transport of the user's mark
// "classic until it has keys" (docs/rpc/message.md): the commands are
// loopback-only with authentication, they take exactly one identity, and
// the refusals of the mark reach the caller as their own kinds.

var contactClassicMarkCommands = []string{"markContactClassicUntilKeys", "clearContactClassicUntilKeys"}

// chatlogWithContactLayerMarks is the client the desktop and the SDK hand
// RegisterAllCommands: its chatlog provider is also the owner of the marks.
type chatlogWithContactLayerMarks struct {
	*rpcmocks.MockChatlogProvider
	*rpcmocks.MockContactLayerMarkProvider
}

func TestContactClassicMarkCommandsAreLoopbackOnly(t *testing.T) {
	t.Parallel()
	for name, chatlog := range map[string]rpc.ChatlogProvider{
		"node without a client": nil,
		"client": chatlogWithContactLayerMarks{
			MockChatlogProvider:          rpcmocks.NewMockChatlogProvider(t),
			MockContactLayerMarkProvider: rpcmocks.NewMockContactLayerMarkProvider(t),
		},
	} {
		table := rpc.NewCommandTable()
		rpc.RegisterAllCommands(table, newDefaultNodeProvider(t), chatlog, nil, nil)
		for _, command := range contactClassicMarkCommands {
			got, found := table.TransportPolicyFor(command)
			if !found || got != rpc.TransportLoopbackOnly {
				t.Errorf("%s, %s: registered=%v policy=%v, want loopback_only", name, command, found, got)
			}
		}
	}
}

func TestContactClassicMarkCommandsWithoutAClientAreUnavailable(t *testing.T) {
	t.Parallel()
	table := rpc.NewCommandTable()
	rpc.RegisterAllCommands(table, newDefaultNodeProvider(t), nil, nil, nil)
	for _, command := range contactClassicMarkCommands {
		response := table.Execute(rpc.CommandRequest{Name: command, Args: map[string]interface{}{"identity": domain.PeerIdentity{9}.String()}, Ctx: context.Background()})
		if response.ErrorKind != rpc.ErrUnavailable {
			t.Fatalf("%s without a client: %+v", command, response)
		}
	}
}

func TestContactClassicMarkCommandsTakeOneIdentity(t *testing.T) {
	t.Parallel()
	provider := rpcmocks.NewMockContactLayerMarkProvider(t)
	table := rpc.NewCommandTable()
	rpc.RegisterContactLayerCommands(table, provider)
	// Letters in the identity make its upper-case form a different text.
	id := domain.PeerIdentity{0xab, 0xcd}
	provider.EXPECT().MarkContactClassicUntilKeys(mock.Anything, id).Return(nil).Once()
	provider.EXPECT().ClearContactClassicUntilKeys(mock.Anything, id).Return(nil).Once()

	for command, wantMark := range map[string]bool{"markContactClassicUntilKeys": true, "clearContactClassicUntilKeys": false} {
		response := table.Execute(rpc.CommandRequest{Name: command, Args: map[string]interface{}{"identity": id.String()}, Ctx: context.Background()})
		if response.Error != nil {
			t.Fatalf("%s: %v", command, response.Error)
		}
		var got rpc.ContactClassicMarkDTO
		if err := json.Unmarshal(response.Data, &got); err != nil {
			t.Fatal(err)
		}
		if got.Identity != id || got.ClassicUntilKeys != wantMark {
			t.Fatalf("%s: %+v", command, got)
		}
		for _, args := range []map[string]interface{}{
			{}, {"identity": ""}, {"identity": strings.Repeat("0", 40)}, {"identity": "all"}, {"identity": []string{id.String()}}, {"identity": strings.ToUpper(id.String())},
		} {
			response := table.Execute(rpc.CommandRequest{Name: command, Args: args, Ctx: context.Background()})
			if response.Error == nil || response.ErrorKind != rpc.ErrValidation {
				t.Fatalf("%s %v reached the provider: %+v", command, args, response)
			}
		}
	}
}

func TestContactClassicMarkCommandsKeepTheRefusalKinds(t *testing.T) {
	t.Parallel()
	id := domain.PeerIdentity{9}
	for refusal, want := range map[error]rpc.ErrorKind{
		domain.ErrContactLayerRequired:           rpc.ErrValidation,
		domain.ErrInvalidContactLayerRequirement: rpc.ErrValidation,
		domain.ErrContactLayerMarkUnavailable:    rpc.ErrUnavailable,
		errors.New("database is locked"):         rpc.ErrInternal,
	} {
		provider := rpcmocks.NewMockContactLayerMarkProvider(t)
		table := rpc.NewCommandTable()
		rpc.RegisterContactLayerCommands(table, provider)
		wrapped := fmt.Errorf("service: %w", refusal)
		provider.EXPECT().MarkContactClassicUntilKeys(mock.Anything, id).Return(wrapped).Once()
		provider.EXPECT().ClearContactClassicUntilKeys(mock.Anything, id).Return(wrapped).Once()
		for _, command := range contactClassicMarkCommands {
			response := table.Execute(rpc.CommandRequest{Name: command, Args: map[string]interface{}{"identity": id.String()}, Ctx: context.Background()})
			if response.ErrorKind != want || !errors.Is(response.Error, refusal) {
				t.Fatalf("%s refused with %v: kind=%v err=%v, want kind %v", command, refusal, response.ErrorKind, response.Error, want)
			}
		}
	}
}

// The gate reads the real socket peer: a forwarded-for header naming
// loopback does not let a request from elsewhere through, with or without
// authentication.
func TestContactClassicMarkCommandsRejectNonLoopbackHTTPBeforeDispatch(t *testing.T) {
	t.Parallel()
	for _, auth := range []bool{false, true} {
		table := rpc.NewCommandTable()
		rpc.RegisterContactLayerCommands(table, rpcmocks.NewMockContactLayerMarkProvider(t))
		cfg := config.RPC{Host: "127.0.0.1", Port: "0"}
		if auth {
			cfg.Username, cfg.Password = "u", "p"
		}
		server, err := rpc.NewServer(cfg, table)
		if err != nil {
			t.Fatal(err)
		}
		for _, command := range contactClassicMarkCommands {
			request := httptest.NewRequest(http.MethodPost, "/rpc/v1/exec", strings.NewReader(fmt.Sprintf(`{"command":%q,"args":{"identity":"0900000000000000000000000000000000000000"}}`, command)))
			request.Header.Set("Content-Type", "application/json")
			request.Header.Set("X-Forwarded-For", "127.0.0.1")
			if auth {
				request.SetBasicAuth("u", "p")
			}
			response, err := server.Test(request)
			if err != nil {
				t.Fatal(err)
			}
			body, err := io.ReadAll(response.Body)
			if err != nil {
				t.Fatal(err)
			}
			if err := response.Body.Close(); err != nil {
				t.Fatal(err)
			}
			if response.StatusCode != http.StatusForbidden {
				t.Fatalf("%s auth=%v: %d %s", command, auth, response.StatusCode, body)
			}
		}
	}
}

// On a real loopback socket the commands need the listener's
// authentication configured and presented.
func TestContactClassicMarkRPCAcceptsOnlyAuthenticatedLoopback(t *testing.T) {
	for _, authenticatedListener := range []bool{false, true} {
		t.Run(fmt.Sprintf("auth_%v", authenticatedListener), func(t *testing.T) {
			provider := rpcmocks.NewMockContactLayerMarkProvider(t)
			table := rpc.NewCommandTable()
			rpc.RegisterContactLayerCommands(table, provider)
			cfg := config.RPC{Host: "127.0.0.1", Port: freeLoopbackPort(t)}
			if authenticatedListener {
				cfg.Username, cfg.Password = "u", "p"
			}
			startServer(t, cfg, table)
			id := domain.PeerIdentity{9}
			if authenticatedListener {
				provider.EXPECT().MarkContactClassicUntilKeys(mock.Anything, id).Return(nil).Once()
				provider.EXPECT().ClearContactClassicUntilKeys(mock.Anything, id).Return(nil).Once()
			}
			for _, credentials := range []bool{false, true} {
				for _, command := range contactClassicMarkCommands {
					body := fmt.Sprintf(`{"command":%q,"args":{"identity":%q}}`, command, id.String())
					request, err := http.NewRequest(http.MethodPost, "http://127.0.0.1:"+cfg.Port+"/rpc/v1/exec", strings.NewReader(body))
					if err != nil {
						t.Fatal(err)
					}
					request.Header.Set("Content-Type", "application/json")
					if credentials {
						request.SetBasicAuth("u", "p")
					}
					response, err := http.DefaultClient.Do(request)
					if err != nil {
						t.Fatal(err)
					}
					if err := response.Body.Close(); err != nil {
						t.Fatal(err)
					}
					want := http.StatusForbidden
					if authenticatedListener {
						want = http.StatusUnauthorized
						if credentials {
							want = http.StatusOK
						}
					}
					if response.StatusCode != want {
						t.Fatalf("%s credentials=%v: status=%d want=%d", command, credentials, response.StatusCode, want)
					}
				}
			}
		})
	}
}
