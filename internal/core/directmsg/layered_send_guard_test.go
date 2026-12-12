package directmsg

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// layeredSealPath is the only chain that may build a layered envelope,
// each link named with the one function allowed to call it, and none of it
// may be reached from production. Sending under two layers is not enabled:
// no build publishes layer keys yet, and nothing checks that a recipient's
// layer key is authentic. EncryptLayeredForMessage stays exported only
// because tests of other packages build layered envelopes with it.
var layeredSealPath = map[string]string{
	"EncryptLayeredForMessage": "",
	"sealLayeredEnvelope":      "EncryptLayeredForMessage",
	"sealLayeredCopy":          "sealLayeredEnvelope",
	"layered.Seal":             "sealLayeredCopy",
}

const layeredPackagePath = "github.com/piratecash/corsa/internal/crypto/layered"

// layeredSealReferences lists every reference to a link of layeredSealPath
// outside the one function allowed to make it. Names are matched as plain
// identifiers — a selector's name, a call inside this package and a
// dot-imported name alike — so an unrelated identifier of the same name
// fails too, which is the safe side. The outer layer's Seal is matched
// through the file's import of the layered package, under any alias.
func layeredSealReferences(sources map[string][]byte, ownDir string) ([]string, error) {
	var refs []string
	for path, source := range sources {
		file, err := parser.ParseFile(token.NewFileSet(), path, source, parser.SkipObjectResolution)
		if err != nil {
			return nil, err
		}
		alias := ""
		for _, spec := range file.Imports {
			if importPath, _ := strconv.Unquote(spec.Path.Value); importPath == layeredPackagePath {
				alias = "layered"
				if spec.Name != nil {
					alias = spec.Name.Name
				}
			}
		}
		inOwnPackage := filepath.Dir(path) == ownDir
		for _, decl := range file.Decls {
			caller := "<package>"
			var declared *ast.Ident
			if fn, ok := decl.(*ast.FuncDecl); ok && fn.Recv == nil {
				caller, declared = fn.Name.Name, fn.Name
			} else if ok {
				caller = fn.Name.Name
			}
			note := func(link string) {
				if !inOwnPackage || layeredSealPath[link] != caller || layeredSealPath[link] == "" {
					refs = append(refs, path+": "+caller+" -> "+link)
				}
			}
			ast.Inspect(decl, func(n ast.Node) bool {
				switch n := n.(type) {
				case *ast.SelectorExpr:
					if x, ok := n.X.(*ast.Ident); ok && alias != "" && x.Name == alias && n.Sel.Name == "Seal" {
						note("layered.Seal")
						return false
					}
				case *ast.Ident:
					if n == declared {
						return true
					}
					if _, tracked := layeredSealPath[n.Name]; tracked {
						note(n.Name)
					}
					if alias == "." && n.Name == "Seal" {
						note("layered.Seal")
					}
				}
				return true
			})
		}
	}
	return refs, nil
}

// productionSources reads every non-test Go file of the module's own trees.
func productionSources(t *testing.T, root string) map[string][]byte {
	t.Helper()
	sources := map[string][]byte{}
	for _, tree := range []string{"internal", "sdk", "cmd", "examples"} {
		err := filepath.WalkDir(filepath.Join(root, tree), func(path string, entry os.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if entry.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return nil
			}
			// The outer layer's own package defines Seal; it is the
			// primitive, not a caller of it.
			if filepath.Dir(path) == filepath.Join(root, "internal", "crypto", "layered") {
				return nil
			}
			source, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			sources[path] = source
			return nil
		})
		if err != nil {
			t.Fatalf("walk %s: %v", tree, err)
		}
	}
	if len(sources) == 0 {
		t.Fatal("no production sources found: the guard would pass for nothing")
	}
	return sources
}

// TestLayeredSendHasNoProductionCaller: see layeredSealPath.
func TestLayeredSendHasNoProductionCaller(t *testing.T) {
	t.Parallel()
	root, err := filepath.Abs(filepath.Join("..", "..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	ownDir, err := filepath.Abs(".")
	if err != nil {
		t.Fatal(err)
	}
	refs, err := layeredSealReferences(productionSources(t, root), ownDir)
	if err != nil {
		t.Fatal(err)
	}
	if len(refs) != 0 {
		t.Fatalf("the layered seal path is reached outside its chain: %v", refs)
	}
}

// TestLayeredSendGuardSeesEveryCaller: the guard is not inert for any way
// a caller can name the chain.
func TestLayeredSendGuardSeesEveryCaller(t *testing.T) {
	t.Parallel()
	probes := map[string]string{
		"exported, from another package": `package probe
import "github.com/piratecash/corsa/internal/core/directmsg"
var _ = directmsg.EncryptLayeredForMessage`,
		"dot import": `package probe
import . "github.com/piratecash/corsa/internal/core/directmsg"
var _ = EncryptLayeredForMessage`,
		"a new wrapper inside the package": `package directmsg
func sealAgain() { _, _ = sealLayeredEnvelope(nil, domain.DMRecipient{}, nil, LayeredMessageOpts{}) }`,
		"the outer layer under an alias": `package probe
import outer "github.com/piratecash/corsa/internal/crypto/layered"
func send() { _, _ = outer.Seal(outer.Binding{}, domain.LayerPublicKey{}, nil) }`,
		"the outer layer from another function of the package": `package directmsg
import "github.com/piratecash/corsa/internal/crypto/layered"
func sealOuter() { _, _ = layered.Seal(layered.Binding{}, domain.LayerPublicKey{}, nil) }`,
	}
	for name, probe := range probes {
		dir := "/probe"
		if strings.HasPrefix(probe, "package directmsg") {
			dir = "/own"
		}
		refs, err := layeredSealReferences(map[string][]byte{dir + "/probe.go": []byte(probe)}, "/own")
		if err != nil || len(refs) == 0 {
			t.Errorf("%s: refs = %v, %v; want the probe", name, refs, err)
		}
	}
}
