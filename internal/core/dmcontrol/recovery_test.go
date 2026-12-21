package dmcontrol

import (
	"strings"
	"testing"

	"github.com/piratecash/corsa/internal/core/domain"
)

func TestRecoveryDatagramCodec(t *testing.T) {
	const id = "cb000000-1111-4222-8333-444444444444"
	failed, err := domain.MarshalDecryptFailedPayload(domain.DecryptFailedPayload{MessageID: id, LayerOutcome: domain.LayerOpenNotLayered})
	if err != nil {
		t.Fatal(err)
	}
	rejected, err := domain.MarshalLayerRejectedPayload(domain.LayerRejectedPayload{MessageID: id, Fingerprint: domain.EnvelopeFingerprint{1}})
	if err != nil {
		t.Fatal(err)
	}
	for cmd, body := range map[domain.DMCommand]string{domain.DMCommandDecryptFailed: failed, domain.DMCommandLayerRejected: rejected} {
		p := Payload{Version: domain.DMControlSchemaVersion, Command: domain.DMControlCommand(cmd), Conversation: domain.ConversationDirect, Data: []byte(body)}
		raw, err := Encode(p)
		if err != nil || len(raw) != PayloadBucketBytes {
			t.Fatalf("%s encode: size=%d err=%v", cmd, len(raw), err)
		}
		got, err := Decode(raw)
		if err != nil || got.Command != p.Command || string(got.Data) != body {
			t.Fatalf("%s decode: %+v err=%v", cmd, got, err)
		}
		for _, invalid := range []string{
			`{"message_id":"` + id + `"}`,
			strings.Replace(body, "{", `{"message_id":"`+id+`",`, 1),
			strings.Replace(body, "{", `{"unknown":0,`, 1),
		} {
			if _, err := Decode([]byte(strings.Replace(string(raw), body, invalid, 1))); err == nil {
				t.Fatalf("%s decoded %s", cmd, invalid)
			}
			p.Data = []byte(invalid)
			if _, err := Encode(p); err == nil {
				t.Fatalf("%s accepted %s", cmd, invalid)
			}
		}
	}
}
