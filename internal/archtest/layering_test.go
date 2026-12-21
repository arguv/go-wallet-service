package archtest

import (
	"os/exec"
	"strings"
	"testing"
)

// TestAppDoesNotImportAdapters backs depguard: app/domain dependency graphs
// contain no store, transport, pgx, go-redis, grpc or net/http.
func TestAppDoesNotImportAdapters(t *testing.T) {
	gobin, err := exec.LookPath("go")
	if err != nil {
		t.Skip("go not on PATH (source scripts/env.sh)")
	}
	for _, pkg := range []string{"github.com/arguv/go-wallet-service/internal/domain", "github.com/arguv/go-wallet-service/internal/app", "github.com/arguv/go-wallet-service/internal/app/ports"} {
		out, err := exec.CommandContext(t.Context(), gobin, "list", "-deps", pkg).Output() // #nosec G204 -- fixed arguments
		if err != nil {
			t.Fatal(err)
		}
		for _, dep := range strings.Fields(string(out)) {
			for _, bad := range []string{"internal/store", "internal/transport", "jackc/pgx", "go-redis", "google.golang.org/grpc", "net/http"} {
				if strings.Contains(dep, bad) {
					t.Errorf("%s depends on %s", pkg, dep)
				}
			}
		}
	}
}
