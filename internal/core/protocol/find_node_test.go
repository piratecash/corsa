package protocol

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
)

const findNodeRequestVector = `{"type":"find_node","v":2,"id":1,"target":"56475aa75463474c0285df5dbf2bcab73da65135","challenge":"MDEyMzQ1Njc4OTo7PD0-P0BBQkNERUZHSElKS0xNTk8"}`
const findNodeAnswerVector = `{"type":"find_node_answer","v":2,"id":1,"target":"56475aa75463474c0285df5dbf2bcab73da65135","pubkey":"A6EHv/POEL4dcN0Y50vAmWfk1jCbpQ1fHdyGZBJVMbg=","sig":"Usr49xONI3zizhwye7sLFcSYVHW1O7rCqEULnvwKtKXW7dz7g9EpxEApZ2lUXjyIfLbezyekncZVRCsu0EX7CA"}`

func TestFindNodePublishedVectors(t *testing.T) {
	request, err := ParseFindNodeRequest([]byte(findNodeRequestVector))
	if err != nil {
		t.Fatal(err)
	}
	answer, err := ParseFindNodeAnswer([]byte(findNodeAnswerVector))
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range []struct {
		encoded  []byte
		expected string
	}{
		{mustFindNodeRequest(t, request), findNodeRequestVector},
		{mustFindNodeAnswer(t, answer), findNodeAnswerVector},
	} {
		if string(item.encoded) != item.expected {
			t.Fatalf("wire mismatch: %s", item.encoded)
		}
	}
	transcript, err := BuildFindNodeAnswerTranscript(domain.NetworkID(domain.MainnetID), request.Target, request.Challenge)
	if err != nil {
		t.Fatal(err)
	}
	if len(transcript) != 93 {
		t.Fatalf("transcript length: %d", len(transcript))
	}
	hash := sha256.Sum256(transcript)
	if hex.EncodeToString(hash[:]) != "076c943f3a4931bc6e89401b82b1c849d7e3dd6e3cb000935a89bb81c69836af" {
		t.Fatalf("transcript hash: %x", hash)
	}
	if err := VerifyFindNodeAnswer(answer, request, domain.NetworkID(domain.MainnetID)); err != nil {
		t.Fatal(err)
	}
}

func TestFindNodeStrictParsing(t *testing.T) {
	for name, raw := range map[string]string{
		"duplicate":           strings.Replace(findNodeRequestVector, `"id":1`, `"id":1,"id":2`, 1),
		"duplicate escaped":   strings.Replace(findNodeRequestVector, `"id":1`, `"id":1,"\u0069d":2`, 1),
		"ambiguous type":      strings.Replace(findNodeRequestVector, `"type":"find_node"`, `"type":"find_node","type":"find_node_answer"`, 1),
		"uppercase":           strings.Replace(findNodeRequestVector, `"type"`, `"TYPE"`, 1),
		"unknown":             strings.TrimSuffix(findNodeRequestVector, "}") + `,"unknown":{}}`,
		"null id":             strings.Replace(findNodeRequestVector, `"id":1`, `"id":null`, 1),
		"missing id":          strings.Replace(findNodeRequestVector, `"id":1,`, ``, 1),
		"overflow":            strings.Replace(findNodeRequestVector, `"id":1`, `"id":18446744073709551616`, 1),
		"negative":            strings.Replace(findNodeRequestVector, `"id":1`, `"id":-1`, 1),
		"fraction":            strings.Replace(findNodeRequestVector, `"id":1`, `"id":1.0`, 1),
		"string id":           strings.Replace(findNodeRequestVector, `"id":1`, `"id":"1"`, 1),
		"null target":         strings.Replace(findNodeRequestVector, `"target":"56475aa75463474c0285df5dbf2bcab73da65135"`, `"target":null`, 1),
		"empty challenge":     strings.Replace(findNodeRequestVector, `MDEyMzQ1Njc4OTo7PD0-P0BBQkNERUZHSElKS0xNTk8`, ``, 1),
		"noncanonical base64": strings.Replace(findNodeRequestVector, `NTk8`, `NTk9`, 1),
		"trailing":            findNodeRequestVector + `{}`,
		"size":                findNodeRequestVector + strings.Repeat(" ", 1024),
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := ParseFindNodeRequest([]byte(raw)); !errors.Is(err, ErrFindNodeMalformed) {
				t.Fatalf("error: %v", err)
			}
		})
	}
	for _, raw := range []string{
		strings.TrimSuffix(findNodeAnswerVector, "}") + `,"issued_at":1}`,
		strings.Replace(findNodeAnswerVector, `"sig":`, `"SIG":`, 1),
		strings.Replace(findNodeAnswerVector, `A6EHv/POEL4dcN0Y50vAmWfk1jCbpQ1fHdyGZBJVMbg=`, `AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=`, 1),
		strings.Replace(findNodeAnswerVector, `"id":1`, `"id":null`, 1),
	} {
		if _, err := ParseFindNodeAnswer([]byte(raw)); err == nil {
			t.Fatalf("invalid answer accepted: %s", raw)
		}
	}
	if _, err := ParseFindNodeRequest([]byte(strings.Replace(findNodeRequestVector, `"v":2`, `"v":3`, 1))); !errors.Is(err, ErrFindNodeVersionUnsupported) {
		t.Fatalf("version error: %v", err)
	}
	for _, id := range []string{"0", "18446744073709551615"} {
		if _, err := ParseFindNodeRequest([]byte(strings.Replace(findNodeRequestVector, `"id":1`, `"id":`+id, 1))); err != nil {
			t.Fatalf("valid id %s: %v", id, err)
		}
	}
}

func TestFindNodeAnswerBindings(t *testing.T) {
	request, err := ParseFindNodeRequest([]byte(findNodeRequestVector))
	if err != nil {
		t.Fatal(err)
	}
	answer, err := ParseFindNodeAnswer([]byte(findNodeAnswerVector))
	if err != nil {
		t.Fatal(err)
	}
	type bindingCase struct {
		name    string
		request FindNodeRequest
		answer  FindNodeAnswer
		network domain.NetworkID
	}
	tests := []bindingCase{
		{"network", request, answer, "other"},
		{"empty network", request, answer, ""},
		{"long network", request, answer, domain.NetworkID(strings.Repeat("a", 65536))},
	}
	changed := request
	changed.Challenge[0]++
	tests = append(tests, bindingCase{"challenge", changed, answer, domain.MainnetID})
	changed = request
	changed.ID++
	tests = append(tests, bindingCase{"id", changed, answer, domain.MainnetID})
	changed = request
	changed.Target[0]++
	tests = append(tests, bindingCase{"target", changed, answer, domain.MainnetID})
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if err := VerifyFindNodeAnswer(test.answer, test.request, test.network); err == nil {
				t.Fatal("altered binding accepted")
			}
		})
	}
}

func TestFindNodeZeroKeyCannotBeMarshaledAsItsEmptyHash(t *testing.T) {
	var key identity.PublicKey
	target, err := domain.ParsePeerIdentity(key.Fingerprint())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := MarshalFindNodeAnswer(FindNodeAnswer{Target: target, PublicKey: key}); !errors.Is(err, ErrFindNodeKey) {
		t.Fatalf("zero key marshal: %v", err)
	}
}

func TestFindNodeJSONMethodsKeepStrictCodec(t *testing.T) {
	var request FindNodeRequest
	if err := json.Unmarshal([]byte(findNodeRequestVector), &request); err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(request)
	if err != nil || string(raw) != findNodeRequestVector {
		t.Fatalf("request JSON: %s %v", raw, err)
	}
	if err := json.Unmarshal([]byte(strings.Replace(findNodeRequestVector, `"id":1`, `"id":null`, 1)), &request); err == nil {
		t.Fatal("JSON bypass accepted null")
	}
	if string(mustFindNodeRequest(t, request)) != findNodeRequestVector {
		t.Fatal("failed parse mutated receiver")
	}
	var answer FindNodeAnswer
	if err := json.Unmarshal([]byte(findNodeAnswerVector), &answer); err != nil {
		t.Fatal(err)
	}
	raw, err = json.Marshal(answer)
	if err != nil || string(raw) != findNodeAnswerVector {
		t.Fatalf("answer JSON: %s %v", raw, err)
	}
}

func TestFindNodeRejectsSmallOrderAnswerKeys(t *testing.T) {
	// Neutral keys and aliases cannot become proofs for their own fingerprint.
	for _, encoded := range []string{
		"0100000000000000000000000000000000000000000000000000000000000000",
		"0000000000000000000000000000000000000000000000000000000000000000",
		"edffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f",
	} {
		key, err := hex.DecodeString(encoded)
		if err != nil {
			t.Fatal(err)
		}
		raw := strings.Replace(findNodeAnswerVector, "56475aa75463474c0285df5dbf2bcab73da65135", identity.Fingerprint(key), 1)
		raw = strings.Replace(raw, "A6EHv/POEL4dcN0Y50vAmWfk1jCbpQ1fHdyGZBJVMbg=", base64.StdEncoding.EncodeToString(key), 1)
		if _, err := ParseFindNodeAnswer([]byte(raw)); !errors.Is(err, ErrFindNodeKey) {
			t.Fatalf("key %s: %v", encoded, err)
		}
	}
}

func mustFindNodeRequest(t *testing.T, request FindNodeRequest) []byte {
	t.Helper()
	raw, err := MarshalFindNodeRequest(request)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}
func mustFindNodeAnswer(t *testing.T, answer FindNodeAnswer) []byte {
	t.Helper()
	raw, err := MarshalFindNodeAnswer(answer)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestFindNodeMainnetWireAndTranscript(t *testing.T) {
	req, err := ParseFindNodeRequest([]byte(findNodeRequestVector))
	if err != nil || !req.Mainnet {
		t.Fatalf("v2 request: %v", err)
	}
	answer, err := ParseFindNodeAnswer([]byte(findNodeAnswerVector))
	if err != nil || !answer.Mainnet {
		t.Fatalf("v2 answer: %v", err)
	}
	if err := VerifyFindNodeAnswer(answer, req, "other-network"); !errors.Is(err, ErrFindNodeAnswerBinding) {
		t.Fatalf("wrong network accepted: %v", err)
	}
	req.Mainnet = false
	if err := VerifyFindNodeAnswer(answer, req, domain.MainnetID); !errors.Is(err, ErrFindNodeAnswerBinding) {
		t.Fatalf("v2 answer to v1 request: %v", err)
	}
}
