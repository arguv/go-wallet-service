package main

import (
	"bytes"
	"os/exec"
	"strings"
	"testing"
)

// TestProductionDependencyGuard enforces ENV-PG-8 / R-T-8: the production
// binary's dependency graph contains no test or dev infrastructure.
func TestProductionDependencyGuard(t *testing.T) {
	goBin, err := exec.LookPath("go")
	if err != nil {
		t.Fatalf("go toolchain not on PATH (source scripts/env.sh): %v", err)
	}
	cmd := exec.CommandContext(t.Context(), goBin, "list", "-deps", ".") // #nosec G204 -- fixed toolchain binary and args
	var out, errb bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errb
	if err := cmd.Run(); err != nil {
		t.Fatalf("go list -deps: %v\n%s", err, errb.String())
	}
	forbidden := []string{"embedded-postgres", "miniredis", "gopher-lua", "kin-openapi", "github.com/arguv/go-wallet-service/internal/testsupport"}
	for _, line := range strings.Split(out.String(), "\n") {
		for _, f := range forbidden {
			if strings.Contains(line, f) {
				t.Errorf("production dependency graph contains %q (via %s)", f, line)
			}
		}
	}
}
