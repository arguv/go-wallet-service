package config

import (
	"errors"
	"net"
	"net/netip"
	"strconv"
	"strings"
)

// CheckLoopback enforces the development-identity listener rule (R-ID-5):
// only 127.0.0.0/8, ::1 or "localhost" with an explicit port 0–65535.
// Wildcards ("", 0.0.0.0, ::), zones, other IPs and other host names are refused.
func CheckLoopback(addr string) error {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return errors.New("invalid host:port")
	}
	if p, err := strconv.Atoi(port); err != nil || p < 0 || p > 65535 {
		return errors.New("invalid port")
	}
	if host == "" {
		return errors.New("wildcard listen address is not allowed while development identity is active")
	}
	if strings.EqualFold(host, "localhost") {
		return nil
	}
	if strings.Contains(host, "%") {
		return errors.New("zoned addresses are not allowed")
	}
	ip, err := netip.ParseAddr(host)
	if err != nil {
		return errors.New("only loopback addresses are allowed while development identity is active")
	}
	ip = ip.Unmap()
	if ip.IsUnspecified() {
		return errors.New("wildcard listen address is not allowed while development identity is active")
	}
	if ip.IsLoopback() {
		return nil
	}
	return errors.New("only loopback addresses are allowed while development identity is active")
}
