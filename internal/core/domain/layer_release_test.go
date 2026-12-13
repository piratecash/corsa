package domain

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

// The release token names the state the author was shown; it is read back
// exactly as written, and nothing else is a token.
func TestLayerReleaseTokenParses(t *testing.T) {
	valid := strings.Repeat("a1", 32)
	token, err := ParseLayerReleaseToken(valid)
	if err != nil || token.String() != valid {
		t.Fatalf("parse %q = %q, %v", valid, token, err)
	}
	for _, bad := range []string{"", strings.Repeat("A1", 32), strings.Repeat("a1", 31), strings.Repeat("zz", 32), valid + "00"} {
		if _, err := ParseLayerReleaseToken(bad); !errors.Is(err, ErrInvalidLayerReleaseToken) {
			t.Errorf("parse %q: err = %v, want ErrInvalidLayerReleaseToken", bad, err)
		}
	}
	data, err := json.Marshal(struct {
		Token LayerReleaseToken `json:"token"`
	}{token})
	if err != nil {
		t.Fatal(err)
	}
	var back struct {
		Token LayerReleaseToken `json:"token"`
	}
	if err := json.Unmarshal(data, &back); err != nil || back.Token != token {
		t.Fatalf("round trip = %q, %v", back.Token, err)
	}
	if err := json.Unmarshal([]byte(`{"token":"nope"}`), &back); !errors.Is(err, ErrInvalidLayerReleaseToken) {
		t.Fatalf("decode of a bad token: %v", err)
	}
}
