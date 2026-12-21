package rest_test

import (
	"context"
	"testing"
	"time"

	"github.com/arguv/go-wallet-service/internal/config"
	"github.com/arguv/go-wallet-service/internal/transport/rest"
)

// REV-2: the largest command deadline config accepts, plus the detached 5 s
// COMMIT budget, must finish before the HTTP write timeout cuts the response.
func TestWriteTimeoutCoversMaxCommandDeadline(t *testing.T) {
	const commitBudget = 5 * time.Second
	if rest.WriteTimeout <= config.MaxCommandDeadline+commitBudget {
		t.Fatalf("WriteTimeout %s must exceed MaxCommandDeadline %s + commit %s", rest.WriteTimeout, config.MaxCommandDeadline, commitBudget)
	}
	if srv := rest.NewHTTPServer(nil, context.Background(), nil); srv.WriteTimeout != rest.WriteTimeout {
		t.Fatalf("http.Server.WriteTimeout = %s, want %s", srv.WriteTimeout, rest.WriteTimeout)
	}
}
