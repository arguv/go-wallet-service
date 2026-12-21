// Package idgen generates canonical upper-case ULIDs (crypto/rand entropy,
// monotonic within a millisecond, safe for concurrent use).
package idgen

import (
	"crypto/rand"
	"sync"
	"time"

	"github.com/oklog/ulid/v2"
)

// ULID implements ports.IDGenerator.
type ULID struct {
	mu      sync.Mutex
	entropy *ulid.MonotonicEntropy
}

// New returns a generator.
func New() *ULID { return &ULID{entropy: ulid.Monotonic(rand.Reader, 0)} }

// NewID returns a new 26-character Crockford ULID.
func (g *ULID) NewID() string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return ulid.MustNew(ulid.Timestamp(time.Now()), g.entropy).String()
}
