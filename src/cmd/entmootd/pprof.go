package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/pprof"
	"runtime"
	"strings"
	"time"
)

// validatePprofAddr accepts only a literal loopback IP and a port. The
// profiles expose stacks, heap contents and timing of a node that holds group
// keys, so they must never listen beyond the machine; a host name could
// resolve elsewhere, and an empty host means every interface.
func validatePprofAddr(addr string) error {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return err
	}
	if port == "" {
		return errors.New("missing port")
	}
	if ip := net.ParseIP(host); ip == nil || !ip.IsLoopback() {
		return fmt.Errorf("%q is not a loopback IP address", host)
	}
	return nil
}

// loopbackHostOnly refuses requests whose Host is not a loopback name or IP.
// The listener is already loopback only, but a page in a browser on this
// machine could reach it under its own name through DNS rebinding and then
// read profiles as same-origin (#283).
func loopbackHostOnly(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		host := r.Host
		if h, _, err := net.SplitHostPort(host); err == nil {
			host = h
		} else {
			// A Host without a port, e.g. "[::1]" for port 80.
			host = strings.TrimSuffix(strings.TrimPrefix(host, "["), "]")
		}
		ip := net.ParseIP(host)
		if !strings.EqualFold(host, "localhost") && (ip == nil || !ip.IsLoopback()) {
			http.Error(w, "forbidden host", http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// startPprof serves net/http/pprof on addr until ctx ends. Mutex and block
// profiling are switched on at a low sampling rate only when it is enabled.
func startPprof(ctx context.Context, addr string) (func(), error) {
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	runtime.SetMutexProfileFraction(100)
	runtime.SetBlockProfileRate(int(time.Millisecond))
	mux := http.NewServeMux()
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	server := &http.Server{Handler: loopbackHostOnly(mux), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Warn("pprof: serve", slog.String("err", err.Error()))
		}
	}()
	go func() {
		<-ctx.Done()
		_ = server.Close()
	}()
	slog.Info("pprof: serving", slog.String("addr", listener.Addr().String()))
	return func() { _ = server.Close() }, nil
}
