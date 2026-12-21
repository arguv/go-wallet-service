package rest

import "testing"

// SEC-1: the loopback Host predicate of the DNS-rebinding guard.
func TestLoopbackHost(t *testing.T) {
	cases := []struct {
		host string
		want bool
	}{
		{"localhost", true}, {"localhost:8080", true}, {"LocalHost:8080", true}, {"LOCALHOST", true},
		{"127.0.0.1", true}, {"127.0.0.1:8080", true}, {"127.1.2.3:1", true}, {"127.255.255.254:65535", true},
		{"[::1]", true}, {"[::1]:8080", true}, {"[0:0:0:0:0:0:0:1]:8080", true}, {"[::ffff:127.0.0.1]:8080", true},

		{"", false}, {":8080", false}, {"attacker.example", false}, {"attacker.example:8080", false},
		{"127.0.0.1.attacker.example", false}, {"127.0.0.1.attacker.example:8080", false},
		{"localhost.attacker.example", false}, {"localhost.", false}, {"localhost.:8080", false},
		{"localhost:8080:1", false}, {"localhost:http", false}, {"localhost:", false}, {"localhost:1234567", false},
		{"127.0.0.1:80x", false}, {"0.0.0.0:8080", false}, {"10.0.0.1:8080", false}, {"192.168.1.10", false},
		{"[::]:8080", false}, {"[::2]:8080", false}, {"[fe80::1%25lo0]:8080", false}, {"[::1%lo0]", false},
		{"::1", false}, {"::1:8080", false}, {"[::1]8080", false}, {"[::1", false}, {"[127.0.0.1]:8080", false},
		{"[localhost]:8080", false}, {"127.1", false}, {"0177.0.0.1", false}, {"2130706433", false},
		{"0x7f.0.0.1", false}, {" localhost", false}, {"localhost ", false},
	}
	for _, c := range cases {
		if got := loopbackHost(c.host); got != c.want {
			t.Errorf("loopbackHost(%q) = %v, want %v", c.host, got, c.want)
		}
	}
}
