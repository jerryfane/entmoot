package main

import (
	"context"
	"net"
	"net/http"
	"testing"
)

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

// A browser page that rebinds its own name to 127.0.0.1 reaches the listener
// with that name as Host; only loopback names may read profiles (#283).
func TestPprofRefusesNonLoopbackHosts(t *testing.T) {
	probe, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := probe.Addr().String()
	_ = probe.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stop, err := startPprof(ctx, addr)
	if err != nil {
		t.Fatal(err)
	}
	defer stop()

	status := func(host string) int {
		t.Helper()
		req, err := http.NewRequest(http.MethodGet, "http://"+addr+"/debug/pprof/cmdline", nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Host = host
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		return resp.StatusCode
	}
	for _, host := range []string{addr, "localhost", "localhost:6062", "LocalHost", "[::1]:6062", "[::1]", "127.0.0.1"} {
		if got := status(host); got != http.StatusOK {
			t.Errorf("Host %q: status %d, want 200", host, got)
		}
	}
	for _, host := range []string{"rebind.example", "rebind.example:6062", "10.0.0.1:6062", "localhost.rebind.example"} {
		if got := status(host); got != http.StatusForbidden {
			t.Errorf("Host %q: status %d, want 403", host, got)
		}
	}
}
