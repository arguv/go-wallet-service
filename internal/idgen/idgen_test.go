package idgen_test

import (
	"sync"
	"testing"

	"github.com/arguv/go-wallet-service/internal/domain"
	"github.com/arguv/go-wallet-service/internal/idgen"
)

func TestUniqueCanonical(t *testing.T) {
	g := idgen.New()
	seen := sync.Map{}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 1000 {
				id := g.NewID()
				if v, ok := domain.ParseID(id); !ok || v != id {
					t.Errorf("non-canonical id %q", id)
				}
				if _, dup := seen.LoadOrStore(id, true); dup {
					t.Errorf("duplicate %q", id)
				}
			}
		})
	}
	wg.Wait()
}
