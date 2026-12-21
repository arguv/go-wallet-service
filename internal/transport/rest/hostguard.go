package rest

import (
	"net/netip"
	"strings"
)

// loopbackHost reports whether a request Host (authority) names the loopback
// interface: "localhost", a 127.0.0.0/8 literal or [::1] (also an IPv4-mapped
// loopback), with an optional numeric port that is ignored. Matching is
// case-insensitive. Everything else is refused: an empty Host, other names
// (including "127.0.0.1.attacker.example" and "localhost."), unbracketed IPv6,
// zoned addresses and malformed ports.
//
// This is the DNS-rebinding guard of the development identity mode (SEC-1):
// a page in the developer's browser that rebinds its own name to 127.0.0.1
// still sends its own name as Host, so it can no longer reach the API.
func loopbackHost(hostport string) bool {
	host := hostport
	if strings.HasPrefix(hostport, "[") {
		end := strings.IndexByte(hostport, ']')
		if end < 0 || !validPort(hostport[end+1:]) {
			return false
		}
		host = hostport[1:end]
		if !strings.Contains(host, ":") { // brackets only for IPv6 literals
			return false
		}
	} else {
		if i := strings.IndexByte(hostport, ':'); i >= 0 {
			if !validPort(hostport[i:]) { // also refuses unbracketed IPv6
				return false
			}
			host = hostport[:i]
		}
	}
	if host == "" {
		return false
	}
	if strings.EqualFold(host, "localhost") {
		return true
	}
	if strings.ContainsAny(host, "%") {
		return false
	}
	ip, err := netip.ParseAddr(host)
	if err != nil {
		return false
	}
	return ip.Unmap().IsLoopback()
}

// validPort accepts "" or ":" followed by 1–5 ASCII digits.
func validPort(s string) bool {
	if s == "" {
		return true
	}
	if s[0] != ':' || len(s) < 2 || len(s) > 6 {
		return false
	}
	for i := 1; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}
