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

// sealCaller is the one function allowed to name a link of the chain: the
// directory of its package, relative to the module root, and its name (a
// method's name without its receiver).
type sealCaller struct {
	dir  string
	name string
}

// layeredSealPath is the only chain that may build a layered envelope,
// each link named with the one function allowed to call it. Its head has
// exactly one production caller: the seal of the service's protection gate,
// which checks SHA-256(ek) against the pin of the recipient's stored
// requirement right before it. A second caller would be a way to two
// layers around that check, or a classic message where the requirement
// says two layers.
var layeredSealPath = map[string]sealCaller{
	"history.Seal":             {dir: "internal/core/directmsg", name: "SealLocalHistory"},
	"EncryptLayeredForMessage": {dir: "internal/core/service", name: "sealLayeredDM"},
	"sealLayeredEnvelope":      {dir: "internal/core/directmsg", name: "EncryptLayeredForMessage"},
	"sealLayeredCopy":          {dir: "internal/core/directmsg", name: "sealLayeredEnvelope"},
	"layered.Seal":             {dir: "internal/core/directmsg", name: "sealLayeredCopy"},
}

const layeredPackagePath = "github.com/piratecash/corsa/internal/crypto/layered"

// layeredSealReport is what the guard found: the references made by the
// allowed caller of each link, and every other one.
type layeredSealReport struct {
	allowed   map[string]int
	forbidden []string
}

// layeredSealReferences sorts every reference to a link of layeredSealPath
// in sources, keyed by their path relative to root, into the allowed and
// the forbidden. Names are matched as plain identifiers — a selector's
// name, a call inside the package and a dot-imported name alike — so an
// unrelated identifier of the same name fails too, which is the safe side.
// The outer layer's Seal is matched through the file's import of the
// layered package, under any alias.
func layeredSealReferences(sources map[string][]byte) (layeredSealReport, error) {
	report := layeredSealReport{allowed: map[string]int{}}
	for path, source := range sources {
		file, err := parser.ParseFile(token.NewFileSet(), path, source, parser.SkipObjectResolution)
		if err != nil {
			return layeredSealReport{}, err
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
		dir := filepath.ToSlash(filepath.Dir(path))
		for _, decl := range file.Decls {
			caller := "<package>"
			var declared *ast.Ident
			if fn, ok := decl.(*ast.FuncDecl); ok {
				caller = fn.Name.Name
				if fn.Recv == nil {
					declared = fn.Name
				}
			}
			note := func(link string) {
				if link == "layered.Seal" && caller == "SealLocalHistory" {
					link = "history.Seal"
				}
				if allowed := layeredSealPath[link]; allowed.dir == dir && allowed.name == caller {
					report.allowed[link]++
					return
				}
				report.forbidden = append(report.forbidden, path+": "+caller+" -> "+link)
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
	return report, nil
}

// requireOneCallerPerLink fails unless every link is named by its allowed
// caller and by nothing else. The allowed caller must exist: a chain whose
// head nobody calls would leave the guard watching a path that is not the
// one production uses.
func requireOneCallerPerLink(t *testing.T, report layeredSealReport) {
	t.Helper()
	if len(report.forbidden) != 0 {
		t.Fatalf("the layered seal path is reached outside its chain: %v", report.forbidden)
	}
	for link, caller := range layeredSealPath {
		if report.allowed[link] == 0 {
			t.Fatalf("%s is not named by its one caller %s/%s", link, caller.dir, caller.name)
		}
	}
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
			relative, err := filepath.Rel(root, path)
			if err != nil {
				return err
			}
			sources[filepath.ToSlash(relative)] = source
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

// TestLayeredSendHasOneProductionCaller: see layeredSealPath.
func TestLayeredSendHasOneProductionCaller(t *testing.T) {
	t.Parallel()
	root, err := filepath.Abs(filepath.Join("..", "..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	report, err := layeredSealReferences(productionSources(t, root))
	if err != nil {
		t.Fatal(err)
	}
	requireOneCallerPerLink(t, report)
}

// TestLayeredSendGuardSeesEveryCaller: the guard is not inert for any way
// a caller can name the chain.
func TestLayeredSendGuardSeesEveryCaller(t *testing.T) {
	t.Parallel()
	probes := map[string]string{
		"a second caller in the service": `package service
import "github.com/piratecash/corsa/internal/core/directmsg"
func (p *DMProtection) sealAround() { _, _ = directmsg.EncryptLayeredForMessage(nil, domain.DMRecipient{}, domain.OutgoingDM{}, directmsg.LayeredMessageOpts{}) }`,
		"the allowed name in another package": `package probe
import "github.com/piratecash/corsa/internal/core/directmsg"
func sealLayeredDM() { _, _ = directmsg.EncryptLayeredForMessage(nil, domain.DMRecipient{}, domain.OutgoingDM{}, directmsg.LayeredMessageOpts{}) }`,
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
		dir := "internal/probe"
		if strings.HasPrefix(probe, "package service") {
			dir = "internal/core/service"
		}
		if strings.HasPrefix(probe, "package directmsg") {
			dir = "internal/core/directmsg"
		}
		report, err := layeredSealReferences(map[string][]byte{dir + "/probe.go": []byte(probe)})
		if err != nil || len(report.forbidden) == 0 {
			t.Errorf("%s: forbidden = %v, %v; want the probe", name, report.forbidden, err)
		}
	}
}
