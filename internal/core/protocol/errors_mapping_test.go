package protocol

import (
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"strings"
	"testing"
)

// unpairedErrorCodes are the codes that deliberately have no pair in
// ErrorCode / ErrorFromCode, each with the reason.
var unpairedErrorCodes = map[string]string{
	// Answered only by the local cancel command as a frame code and
	// checked by callers through the returned sentinel, never decoded
	// back from a frame. Predates this test; giving it a pair changes
	// what ErrorFromCode returns for it, which is its owner's decision.
	ErrCodeInvalidCancelDelivery: "local cancel reply, never decoded from a frame",
}

// errorCodesInSource reads errors.go and returns every ErrCode* constant
// with its value, and the sentinel built from each (Err* =
// errors.New(ErrCode*)). Reading the source rather than a hand-written list
// is the point: a code added later is in the table without anybody
// remembering to add it.
func errorCodesInSource(t *testing.T) (values, sentinelOf map[string]string) {
	t.Helper()
	file, err := parser.ParseFile(token.NewFileSet(), "errors.go", nil, parser.SkipObjectResolution)
	if err != nil {
		t.Fatal(err)
	}
	values, sentinelOf = map[string]string{}, map[string]string{}
	ast.Inspect(file, func(n ast.Node) bool {
		value, ok := n.(*ast.ValueSpec)
		if !ok || len(value.Names) != 1 || len(value.Values) != 1 {
			return true
		}
		name := value.Names[0].Name
		switch v := value.Values[0].(type) {
		case *ast.BasicLit:
			if strings.HasPrefix(name, "ErrCode") && v.Kind == token.STRING {
				values[name] = strings.Trim(v.Value, `"`)
			}
		case *ast.CallExpr:
			if arg, ok := v.Args[0].(*ast.Ident); ok && len(v.Args) == 1 && strings.HasPrefix(arg.Name, "ErrCode") {
				sentinelOf[arg.Name] = name
			}
		}
		return true
	})
	if len(values) == 0 {
		t.Fatal("no error codes found: the table would pass for nothing")
	}
	return values, sentinelOf
}

// knownSentinels are the package's code sentinels by their text, which is
// their code. A sentinel missing here fails the test below by name.
var knownSentinels = func() map[string]error {
	out := map[string]error{}
	for _, sentinel := range []error{
		ErrProtocol, ErrInvalidJSON, ErrEncodeFailed, ErrUnknownCommand, ErrInvalidSendMessage, ErrInvalidImportMessage,
		ErrInvalidFetchMessages, ErrInvalidFetchMessageIDs, ErrInvalidFetchMessage, ErrInvalidFetchInbox,
		ErrInvalidSendDeliveryReceipt, ErrInvalidFetchReceipts, ErrInvalidPublishNotice, ErrUnknownSenderKey,
		ErrUnknownMessageID, ErrInvalidDirectMessageSig, ErrMessageTimestampOutOfRange, ErrIncompatibleProtocol,
		ErrRead, ErrAuthRequired, ErrInvalidAuthSignature, ErrBlacklisted, ErrInvalidAckDelete, ErrInvalidCancelDelivery,
		ErrStoreDeferred, ErrStoreFailed, ErrStoreDiscarded, ErrLayeredEnvelopeRefused, ErrFrameTooLarge, ErrDuplicateConnection,
		ErrRateLimited, ErrHelloAfterAuth, ErrSenderIdentityNotVerified, ErrPeerBanned, ErrSelfIdentity,
	} {
		out[sentinel.Error()] = sentinel
	}
	return out
}()

// TestEveryErrorCodeRoundTrips: a code a node writes into a frame must come
// back as its own sentinel and map to itself again, or a client cannot
// tell it apart from a generic protocol error.
func TestEveryErrorCodeRoundTrips(t *testing.T) {
	t.Parallel()
	values, sentinelOf := errorCodesInSource(t)
	for constName, code := range values {
		sentinelName, built := sentinelOf[constName]
		if !built {
			t.Errorf("%s has no sentinel built from it", constName)
			continue
		}
		sentinel, known := knownSentinels[code]
		if !known {
			t.Errorf("%s is missing from knownSentinels", sentinelName)
			continue
		}
		if _, unpaired := unpairedErrorCodes[code]; unpaired {
			continue
		}
		decoded := ErrorFromCode(code)
		if !errors.Is(decoded, sentinel) {
			t.Errorf("ErrorFromCode(%q) = %v, want %s", code, decoded, sentinelName)
		}
		if got := ErrorCode(decoded); got != code {
			t.Errorf("ErrorCode(ErrorFromCode(%q)) = %q", code, got)
		}
	}
}
