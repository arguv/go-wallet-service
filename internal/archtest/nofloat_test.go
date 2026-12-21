package archtest

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// TestNoFloatsInDomainAndApp enforces R-M-4: no float32/float64, no
// math.Float*, no strconv.ParseFloat/FormatFloat and no float literals in
// non-test files of internal/domain and internal/app.
func TestNoFloatsInDomainAndApp(t *testing.T) {
	_, file, _, _ := runtime.Caller(0)
	internal := filepath.Join(filepath.Dir(file), "..")
	checked := 0
	for _, dir := range []string{"domain", "app"} {
		root := filepath.Join(internal, dir)
		err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return err
			}
			checked++
			fset := token.NewFileSet()
			f, err := parser.ParseFile(fset, path, nil, 0)
			if err != nil {
				return err
			}
			ast.Inspect(f, func(n ast.Node) bool {
				switch x := n.(type) {
				case *ast.Ident:
					if x.Name == "float32" || x.Name == "float64" {
						t.Errorf("%s: float type %s", fset.Position(x.Pos()), x.Name)
					}
				case *ast.BasicLit:
					if x.Kind == token.FLOAT {
						t.Errorf("%s: float literal %s", fset.Position(x.Pos()), x.Value)
					}
				case *ast.SelectorExpr:
					if p, ok := x.X.(*ast.Ident); ok {
						if (p.Name == "math" && strings.HasPrefix(x.Sel.Name, "Float")) ||
							(p.Name == "strconv" && (x.Sel.Name == "ParseFloat" || x.Sel.Name == "FormatFloat")) {
							t.Errorf("%s: forbidden %s.%s", fset.Position(x.Pos()), p.Name, x.Sel.Name)
						}
					}
				}
				return true
			})
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if checked < 10 {
		t.Fatalf("only %d files checked; wrong root?", checked)
	}
}
