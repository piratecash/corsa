package secretscan

import (
	"bytes"
	"fmt"
	"testing"
)

// leakingFormatter redacts its Stringer and GoStringer but renders the
// secret itself under every verb, the way fmt would render a bare []byte.
// It is what a type that forgot one formatting path looks like.
type leakingFormatter struct{ secret []byte }

func (leakingFormatter) String() string   { return "[redacted]" }
func (leakingFormatter) GoString() string { return "[redacted]" }

func (l leakingFormatter) Format(f fmt.State, verb rune) {
	format := "%"
	for _, flag := range "#+ -0" {
		if f.Flag(int(flag)) {
			format += string(flag)
		}
	}
	_, _ = fmt.Fprintf(f, format+string(verb), l.secret)
}

// leakingGoStringer redacts String and leaks through GoString, the one
// method %#v consults.
type leakingGoStringer struct{ secret []byte }

func (leakingGoStringer) String() string     { return "[redacted]" }
func (l leakingGoStringer) GoString() string { return fmt.Sprintf("%#v", l.secret) }

// leakingArray is a value secret behind a redacting Stringer that %d and
// %#v reach by reflection.
type leakingArray [32]byte

func (leakingArray) String() string { return "[redacted]" }

func testSecret() []byte {
	// Bytes below 0x10 have no leading zero under %#v; non-printable
	// bytes are escaped under %q. Both are what the renderings must match.
	secret := make([]byte, 32)
	for i := range secret {
		secret[i] = byte(i*37 + 1)
	}
	secret[3] = 0x01
	secret[4] = 0x0a
	return secret
}

// TestScannerFindsEveryVerbOfALeak proves the scanner is not inert for any
// verb an artifact is rendered under: a silent scan means absence only if a
// leak under the same verb would have been found.
func TestScannerFindsEveryVerbOfALeak(t *testing.T) {
	secret := testSecret()
	secrets := Secrets{}
	secrets.Add("secret", secret)
	for _, verb := range Verbs {
		t.Run(verb, func(t *testing.T) {
			for name, value := range map[string]any{
				"formatter":      leakingFormatter{secret: secret},
				"field of value": struct{ Inner leakingFormatter }{leakingFormatter{secret: secret}},
			} {
				rendered := fmt.Sprintf(verb, value)
				if _, found := secrets.Find(rendered); !found {
					t.Fatalf("%s rendered under %s escaped the scanner: %q", name, verb, rendered)
				}
			}
		})
	}
}

func TestScannerFindsGoStringerLeak(t *testing.T) {
	secret := testSecret()
	secrets := Secrets{}
	secrets.Add("secret", secret)
	rendered := fmt.Sprintf("%#v", leakingGoStringer{secret: secret})
	if _, found := secrets.Find(rendered); !found {
		t.Fatalf("GoString leak escaped the scanner: %q", rendered)
	}
}

// TestScannerFindsReflectiveArrayLeak covers the two verbs that bypass a
// Stringer on a value secret: %d and %#v render the array by reflection.
func TestScannerFindsReflectiveArrayLeak(t *testing.T) {
	secret := testSecret()
	var array leakingArray
	copy(array[:], secret)
	secrets := Secrets{}
	secrets.Add("secret", secret)
	owner := struct{ Key leakingArray }{array}
	for _, verb := range []string{"%d", "%#v"} {
		rendered := fmt.Sprintf(verb, owner)
		if _, found := secrets.Find(rendered); !found {
			t.Fatalf("array under %s escaped the scanner: %q", verb, rendered)
		}
	}
}

// TestScannerFindsSecretInsideLongerValue: a secret is often a prefix or a
// slice of a longer value (a seed inside a private key), so a rendering of
// the longer value must still be found.
func TestScannerFindsSecretInsideLongerValue(t *testing.T) {
	secret := testSecret()
	longer := append(bytes.Clone(secret), 0xff, 0x00, 0x7f)
	secrets := Secrets{}
	secrets.Add("secret", secret)
	for _, verb := range []string{"%#v", "%x", "%X", "%d", "%s"} {
		rendered := fmt.Sprintf(verb, longer)
		if _, found := secrets.Find(rendered); !found {
			t.Fatalf("secret inside a longer value under %s escaped the scanner: %q", verb, rendered)
		}
	}
}
