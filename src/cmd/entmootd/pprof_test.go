package main

import "testing"

// Profiles expose a key-holding node's stacks and heap, so the endpoint must
// stay on the machine: every form that would listen beyond loopback, or could
// resolve there, is refused.
func TestPprofAddrAcceptsOnlyLoopbackIPs(t *testing.T) {
	for _, addr := range []string{"127.0.0.1:6060", "[::1]:6060", "127.0.0.2:6060"} {
		if err := validatePprofAddr(addr); err != nil {
			t.Errorf("%s refused: %v", addr, err)
		}
	}
	for _, addr := range []string{":6060", "0.0.0.0:6060", "[::]:6060", "37.27.59.89:6060", "localhost:6060", "127.0.0.1", "127.0.0.1:"} {
		if err := validatePprofAddr(addr); err == nil {
			t.Errorf("%s accepted", addr)
		}
	}
}
