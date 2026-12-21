// Package workroot locates the module root (the work/ directory holding go.mod)
// so test and dev tooling can place caches under .cache/ and runtime files
// under .tmp/ regardless of the current package directory. Test/dev only.
package workroot

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// ModulePath is the module this package expects to find in go.mod.
const ModulePath = "github.com/arguv/go-wallet-service"

// Find walks up from the current working directory to the directory whose
// go.mod declares ModulePath. WALLET_WORK_ROOT overrides the search.
func Find() (string, error) {
	if v := os.Getenv("WALLET_WORK_ROOT"); v != "" {
		return filepath.Abs(v)
	}
	dir, err := os.Getwd()
	if err != nil {
		return "", err
	}
	for {
		ok, err := isRoot(dir)
		if err != nil {
			return "", err
		}
		if ok {
			return dir, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", errors.New("workroot: go.mod for " + ModulePath + " not found above the working directory")
		}
		dir = parent
	}
}

// MustFind is Find that panics on error (for TestMain and dev commands).
func MustFind() string {
	d, err := Find()
	if err != nil {
		panic(err)
	}
	return d
}

// CacheDir returns <root>/.cache/<sub> and creates it.
func CacheDir(root, sub string) (string, error) { return ensure(filepath.Join(root, ".cache", sub)) }

// TmpDir returns <root>/.tmp/<sub> and creates it.
func TmpDir(root, sub string) (string, error) { return ensure(filepath.Join(root, ".tmp", sub)) }

func ensure(p string) (string, error) {
	if err := os.MkdirAll(p, 0o750); err != nil {
		return "", fmt.Errorf("workroot: create %s: %w", p, err)
	}
	return p, nil
}

func isRoot(dir string) (bool, error) {
	f, err := os.Open(filepath.Join(dir, "go.mod")) // #nosec G304 -- fixed file name in a walked ancestor directory
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer func() { _ = f.Close() }()
	s := bufio.NewScanner(f)
	for s.Scan() {
		line := strings.TrimSpace(s.Text())
		if strings.HasPrefix(line, "module ") {
			return strings.TrimSpace(strings.TrimPrefix(line, "module ")) == ModulePath, nil
		}
	}
	return false, s.Err()
}
