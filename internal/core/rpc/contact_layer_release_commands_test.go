package rpc_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/mock"

	"github.com/piratecash/corsa/internal/core/config"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/rpc"
	rpcmocks "github.com/piratecash/corsa/internal/core/rpc/mocks"
	"github.com/piratecash/corsa/internal/core/service"
)

// The client the desktop and the SDK hand RegisterAllCommands is the one
// that owns the protection gate; without these the commands would register
// unavailable and the window's dialog would have nothing to call.
var (
	_ rpc.ContactLayerReleaseProvider = (*service.DesktopClient)(nil)
	_ rpc.ContactLayerMarkProvider    = (*service.DesktopClient)(nil)
)

// contact_layer_release_commands_test.go pins the transport of the author's
// release of a contact's post-quantum requirement (docs/rpc/message.md):
// the operator's commands are loopback-only with authentication, the
// window's surface is in-process only, and the confirmation names the one
// preview it confirms.

var contactLayerReleaseCommands = map[string]rpc.TransportPolicy{
	"previewContactLayerRelease":   rpc.TransportLoopbackOnly,
	"confirmContactLayerRelease":   rpc.TransportLoopbackOnly,
	"previewContactLayerReleaseUI": rpc.TransportInProcessOnly,
	"confirmContactLayerReleaseUI": rpc.TransportInProcessOnly,
}

type chatlogWithContactLayerRelease struct {
	*rpcmocks.MockChatlogProvider
	*rpcmocks.MockContactLayerReleaseProvider
}

func TestContactLayerReleaseCommandsKeepTheirTransport(t *testing.T) {
	t.Parallel()
	for name, chatlog := range map[string]rpc.ChatlogProvider{
		"node without a client": nil,
		"client": chatlogWithContactLayerRelease{
			MockChatlogProvider:             rpcmocks.NewMockChatlogProvider(t),
			MockContactLayerReleaseProvider: rpcmocks.NewMockContactLayerReleaseProvider(t),
		},
	} {
		table := rpc.NewCommandTable()
		rpc.RegisterAllCommands(table, newDefaultNodeProvider(t), chatlog, nil, nil)
		for command, want := range contactLayerReleaseCommands {
			got, found := table.TransportPolicyFor(command)
			if !found || got != want {
				t.Errorf("%s, %s: registered=%v policy=%v, want %v", name, command, found, got, want)
			}
		}
	}
}

// The preview answers with the state and its token, which the client
// decodes back; the confirmation passes exactly the token it is given and
// the refusals reach the caller as their own kinds.
func TestContactLayerReleaseCommandsPreviewAndConfirm(t *testing.T) {
	t.Parallel()
	provider := rpcmocks.NewMockContactLayerReleaseProvider(t)
	table := rpc.NewCommandTable()
	rpc.RegisterContactLayerReleaseCommands(table, provider)
	id := domain.PeerIdentity{9}
	token := domain.LayerReleaseToken(strings.Repeat("ab", 32))
	provider.EXPECT().PreviewContactLayerRelease(mock.Anything, id).Return(domain.LayerReleasePreview{
		Peer: id, RequiredSince: 7, KeyVerified: true, KeyConflicts: 2, Token: token,
	}, nil).Once()
	response := table.Execute(rpc.CommandRequest{Name: "previewContactLayerReleaseUI", Args: map[string]interface{}{"identity": id.String()}, Ctx: context.Background()})
	if response.Error != nil {
		t.Fatalf("preview: %v", response.Error)
	}
	var preview rpc.ContactLayerReleasePreviewDTO
	if err := json.Unmarshal(response.Data, &preview); err != nil {
		t.Fatalf("the preview does not decode: %v (%s)", err, response.Data)
	}
	if preview.Identity != id || preview.RequiredSince != 7 || !preview.KeyVerified || preview.KeyConflicts != 2 || preview.ConfirmToken != token {
		t.Fatalf("preview = %+v", preview)
	}

	provider.EXPECT().ConfirmContactLayerRelease(mock.Anything, id, token).Return(nil).Once()
	response = table.Execute(rpc.CommandRequest{Name: "confirmContactLayerReleaseUI", Args: map[string]interface{}{"identity": id.String(), "confirm": token.String()}, Ctx: context.Background()})
	if response.Error != nil {
		t.Fatalf("confirm: %v", response.Error)
	}

	for refusal, want := range map[error]rpc.ErrorKind{
		domain.ErrLayerReleasePreviewStale:    rpc.ErrValidation,
		domain.ErrContactLayerNotRequired:     rpc.ErrValidation,
		domain.ErrContactLayerMarkUnavailable: rpc.ErrUnavailable,
	} {
		provider.EXPECT().ConfirmContactLayerRelease(mock.Anything, id, token).Return(fmt.Errorf("service: %w", refusal)).Once()
		response = table.Execute(rpc.CommandRequest{Name: "confirmContactLayerRelease", Args: map[string]interface{}{"identity": id.String(), "confirm": token.String()}, Ctx: context.Background()})
		if response.ErrorKind != want || !errors.Is(response.Error, refusal) {
			t.Fatalf("%v: kind=%v err=%v, want %v", refusal, response.ErrorKind, response.Error, want)
		}
	}
	for name, args := range map[string]map[string]interface{}{
		"no token":  {"identity": id.String()},
		"bad token": {"identity": id.String(), "confirm": "nope"},
		"no peer":   {"confirm": token.String()},
	} {
		response = table.Execute(rpc.CommandRequest{Name: "confirmContactLayerRelease", Args: args, Ctx: context.Background()})
		if response.ErrorKind != rpc.ErrValidation {
			t.Fatalf("%s: kind=%v err=%v, want validation", name, response.ErrorKind, response.Error)
		}
	}
}

// Over HTTP: the window's surface is refused even to an authenticated
// loopback caller, and the operator's needs the listener's authentication.
func TestContactLayerReleaseRPCAcceptsOnlyAuthenticatedLoopback(t *testing.T) {
	for _, authenticatedListener := range []bool{false, true} {
		t.Run(fmt.Sprintf("auth_%v", authenticatedListener), func(t *testing.T) {
			provider := rpcmocks.NewMockContactLayerReleaseProvider(t)
			table := rpc.NewCommandTable()
			rpc.RegisterContactLayerReleaseCommands(table, provider)
			cfg := config.RPC{Host: "127.0.0.1", Port: freeLoopbackPort(t)}
			if authenticatedListener {
				cfg.Username, cfg.Password = "u", "p"
			}
			startServer(t, cfg, table)
			id := domain.PeerIdentity{9}
			if authenticatedListener {
				provider.EXPECT().PreviewContactLayerRelease(mock.Anything, id).Return(domain.LayerReleasePreview{Peer: id, RequiredSince: 1, Token: domain.LayerReleaseToken(strings.Repeat("cd", 32))}, nil).Once()
			}
			for _, credentials := range []bool{false, true} {
				for command := range contactLayerReleaseCommands {
					if strings.HasPrefix(command, "confirm") {
						continue
					}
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
					switch {
					case authenticatedListener && !credentials:
						want = http.StatusUnauthorized
					case authenticatedListener && !strings.HasSuffix(command, "UI"):
						want = http.StatusOK
					}
					if response.StatusCode != want {
						t.Fatalf("%s credentials=%v: status=%d want=%d", command, credentials, response.StatusCode, want)
					}
				}
			}
		})
	}
}
