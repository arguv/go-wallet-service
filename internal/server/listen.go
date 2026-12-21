package server

import (
	"context"
	"errors"
	"fmt"
	"net"

	"github.com/arguv/go-wallet-service/internal/config"
)

// Listen opens a TCP listener. With requireLoopback (development identity) it
// applies config.CheckLoopback before listening and re-checks the bound
// address afterwards (architecture §12), closing the listener on refusal.
func Listen(ctx context.Context, addr string, requireLoopback bool) (net.Listener, error) {
	if requireLoopback {
		if err := config.CheckLoopback(addr); err != nil {
			return nil, fmt.Errorf("listen %s: %w", addr, err)
		}
	}
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("listen %s: %w", addr, err)
	}
	if requireLoopback {
		if err := checkBound(ln.Addr()); err != nil {
			_ = ln.Close()
			return nil, fmt.Errorf("listen %s: %w", addr, err)
		}
	}
	return ln, nil
}

// errNotLoopback is returned when a listener is bound to a non-loopback address.
var errNotLoopback = errors.New("bound address is not loopback while development identity is active")

func checkBound(a net.Addr) error {
	t, ok := a.(*net.TCPAddr)
	if !ok || t.IP == nil || !t.IP.IsLoopback() {
		return errNotLoopback
	}
	return nil
}
