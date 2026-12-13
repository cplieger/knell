package obs

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// TestEveryLabelConstantIsDeclared enforces each closed vocabulary's sync
// rule: a constant missing from its list panics on its first record, since
// measure refuses a value outside a label's declared list. The source is
// parsed because constants do not exist at runtime: production files one by
// one (parser.ParseDir is deprecated), _test.go files excluded, and a scan
// that finds nothing fails.
func TestEveryLabelConstantIsDeclared(t *testing.T) {
	t.Parallel()

	files := parseProductionFiles(t)
	for _, vocabulary := range []struct {
		typeName, list string
		values         []string
	}{
		{"Kind", "notificationKinds", labelValues(notificationKinds)},
		{"Refusal", "refusalReasons", labelValues(refusalReasons)},
		{"AuthReason", "authReasons", labelValues(authReasons)},
	} {
		declared := declaredLabelConstants(t, files, vocabulary.typeName)
		if len(declared) == 0 {
			t.Fatalf("found no %s constants in the package source: the scan is broken, so it would pass for any missing value", vocabulary.typeName)
		}
		for name, value := range declared {
			if !slices.Contains(vocabulary.values, value) {
				t.Errorf("%s constant %s (%q) is not in %s: recording it panics, because measure refuses a value outside the declared list", vocabulary.typeName, name, value, vocabulary.list)
			}
		}
		if len(vocabulary.values) != len(declared) {
			t.Errorf("%s has %d entries for %d declared %s constants %v: the declared list and the advertised HELP list must cover exactly the declared set", vocabulary.list, len(vocabulary.values), len(declared), vocabulary.typeName, declared)
		}
	}
}

// parseProductionFiles parses every non-test .go file of the package, which is
// the scope of the declared lists: a Kind declared only in a _test.go fixture
// is not an advertised notification kind.
func parseProductionFiles(t *testing.T) []*ast.File {
	t.Helper()
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("listing the package source: %v", err)
	}
	fset := token.NewFileSet()
	files := make([]*ast.File, 0, len(entries))
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, parseErr := parser.ParseFile(fset, name, nil, 0)
		if parseErr != nil {
			t.Fatalf("parsing the package source %s: %v", name, parseErr)
		}
		files = append(files, file)
	}
	return files
}

// declaredLabelConstants maps every declared constant of the named label type
// (Kind, Refusal, AuthReason) to its value. The type name is a parameter so
// the string-kinded label vocabularies share one scan: a second copy of it
// would be the weaker one, and the shape it missed would be missed silently.
func declaredLabelConstants(t *testing.T, files []*ast.File, typeName string) map[string]string {
	t.Helper()
	declared := map[string]string{}
	for _, file := range files {
		collectLabelDecls(t, declared, file.Decls, typeName)
	}
	return declared
}

// collectLabelDecls narrows a file's declarations to its const blocks.
func collectLabelDecls(t *testing.T, declared map[string]string, decls []ast.Decl, typeName string) {
	t.Helper()
	for _, decl := range decls {
		gen, ok := decl.(*ast.GenDecl)
		if ok && gen.Tok == token.CONST {
			collectLabelSpecs(t, declared, gen.Specs, typeName)
		}
	}
}

// collectLabelSpecs narrows a const block's specs to those declaring the named
// label type, in either shape Go allows: an explicitly typed `Name Kind = "x"`,
// or an untyped `Name = Kind("x")` conversion. Both mint a constant this
// contract covers, so recognizing only the typed shape would let one declared
// the other way pass unnoticed, out of its declared list.
func collectLabelSpecs(t *testing.T, declared map[string]string, specs []ast.Spec, typeName string) {
	t.Helper()
	for _, spec := range specs {
		value, ok := spec.(*ast.ValueSpec)
		if !ok {
			continue
		}
		if ident, typed := value.Type.(*ast.Ident); typed && ident.Name == typeName {
			collectLabelValues(t, declared, value, typeName)
			continue
		}
		collectLabelConversions(t, declared, value, typeName)
	}
}

// collectLabelValues decodes one spec's string literals, failing the test for
// any declaration shape this contract cannot verify.
func collectLabelValues(t *testing.T, declared map[string]string, value *ast.ValueSpec, typeName string) {
	t.Helper()
	for i, name := range value.Names {
		if i >= len(value.Values) {
			t.Errorf("%s constant %s has no explicit value, so this test cannot verify it is declared", typeName, name.Name)
			continue
		}
		if unquoted, ok := labelLiteralValue(t, typeName, name.Name, value.Values[i]); ok {
			declared[name.Name] = unquoted
		}
	}
}

// labelLiteralValue decodes a constant's string-literal value, failing the test
// for any value shape this contract cannot verify.
func labelLiteralValue(t *testing.T, typeName, name string, expr ast.Expr) (string, bool) {
	t.Helper()
	lit, ok := expr.(*ast.BasicLit)
	if !ok || lit.Kind != token.STRING {
		t.Errorf("%s constant %s is not a string literal, so this test cannot verify it is declared", typeName, name)
		return "", false
	}
	unquoted, err := strconv.Unquote(lit.Value)
	if err != nil {
		t.Errorf("%s constant %s value %s: %v", typeName, name, lit.Value, err)
		return "", false
	}
	return unquoted, true
}

// collectLabelConversions decodes the other legal shape of a declaration: an
// untyped const whose value is a Kind("...") / Refusal("...") conversion.
// Without it such a constant is invisible to this contract, so it can fall
// out of its declared list while the test written to catch that passes.
func collectLabelConversions(t *testing.T, declared map[string]string, value *ast.ValueSpec, typeName string) {
	t.Helper()
	for i, name := range value.Names {
		if i >= len(value.Values) {
			continue
		}
		inner, ok := labelConversionArg(value.Values[i], typeName)
		if !ok {
			continue
		}
		if unquoted, ok := labelLiteralValue(t, typeName, name.Name, inner); ok {
			declared[name.Name] = unquoted
		}
	}
}

// labelConversionArg returns the argument of a Kind("...") / Refusal("...")
// conversion.
func labelConversionArg(expr ast.Expr, typeName string) (ast.Expr, bool) {
	call, ok := expr.(*ast.CallExpr)
	if !ok || len(call.Args) != 1 {
		return nil, false
	}
	fn, ok := call.Fun.(*ast.Ident)
	if !ok || fn.Name != typeName {
		return nil, false
	}
	return call.Args[0], true
}
