package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestESPServeConfigRequiresToken(t *testing.T) {
	t.Setenv("ENTMOOT_ESP_TOKEN", "")
	cfg, code, ok := parseESPServeConfig(nil)
	if !ok || code != exitOK {
		t.Fatalf("parseESPServeConfig ok/code = %v/%d, want true/%d", ok, code, exitOK)
	}
	if err := validateESPServeConfig(cfg); err == nil {
		t.Fatal("validateESPServeConfig succeeded without token")
	}
}

func TestESPServeConfigDeviceModeDoesNotRequireToken(t *testing.T) {
	t.Setenv("ENTMOOT_ESP_TOKEN", "")
	cfg, code, ok := parseESPServeConfig([]string{"-auth-mode", "device"})
	if !ok || code != exitOK {
		t.Fatalf("parseESPServeConfig ok/code = %v/%d, want true/%d", ok, code, exitOK)
	}
	if cfg.authMode != "device" {
		t.Fatalf("authMode = %q, want device", cfg.authMode)
	}
	if err := validateESPServeConfig(cfg); err != nil {
		t.Fatalf("validateESPServeConfig: %v", err)
	}
}

func TestESPServeConfigDualModeRequiresToken(t *testing.T) {
	t.Setenv("ENTMOOT_ESP_TOKEN", "")
	cfg, code, ok := parseESPServeConfig([]string{"-auth-mode", "dual"})
	if !ok || code != exitOK {
		t.Fatalf("parseESPServeConfig ok/code = %v/%d, want true/%d", ok, code, exitOK)
	}
	if err := validateESPServeConfig(cfg); err == nil {
		t.Fatal("validateESPServeConfig succeeded for dual mode without token")
	}
}

func TestESPServeConfigUsesEnvToken(t *testing.T) {
	t.Setenv("ENTMOOT_ESP_TOKEN", "env-secret")
	cfg, code, ok := parseESPServeConfig(nil)
	if !ok || code != exitOK {
		t.Fatalf("parseESPServeConfig ok/code = %v/%d, want true/%d", ok, code, exitOK)
	}
	if cfg.token != "env-secret" {
		t.Fatalf("token = %q, want env-secret", cfg.token)
	}
	if err := validateESPServeConfig(cfg); err != nil {
		t.Fatalf("validateESPServeConfig: %v", err)
	}
}

func TestESPServeConfigLoadsAPNsEnv(t *testing.T) {
	t.Setenv("ENTMOOT_ESP_TOKEN", "secret")
	t.Setenv("ENTMOOT_APNS_TEAM_ID", "TEAM")
	t.Setenv("ENTMOOT_APNS_KEY_ID", "KEY")
	t.Setenv("ENTMOOT_APNS_TOPIC", "app.bundle")
	t.Setenv("ENTMOOT_APNS_KEY", "~/AuthKey_TEST.p8")
	t.Setenv("ENTMOOT_APNS_SANDBOX", "true")
	cfg, code, ok := parseESPServeConfig(nil)
	if !ok || code != exitOK {
		t.Fatalf("parseESPServeConfig ok/code = %v/%d, want true/%d", ok, code, exitOK)
	}
	if cfg.apnsTeamID != "TEAM" || cfg.apnsKeyID != "KEY" || cfg.apnsTopic != "app.bundle" ||
		cfg.apnsKeyPath != "~/AuthKey_TEST.p8" || !cfg.apnsSandbox {
		t.Fatalf("APNs cfg = %+v", cfg)
	}
	if err := validateESPServeConfig(cfg); err != nil {
		t.Fatalf("validateESPServeConfig: %v", err)
	}
}

func TestESPServeConfigRejectsPartialAPNs(t *testing.T) {
	t.Setenv("ENTMOOT_ESP_TOKEN", "secret")
	cfg, code, ok := parseESPServeConfig([]string{"-apns-team-id", "TEAM"})
	if !ok || code != exitOK {
		t.Fatalf("parseESPServeConfig ok/code = %v/%d, want true/%d", ok, code, exitOK)
	}
	if err := validateESPServeConfig(cfg); err == nil {
		t.Fatal("validateESPServeConfig succeeded for partial APNs config")
	}
}

func TestESPServeConfigRejectsNonLoopbackByDefault(t *testing.T) {
	t.Setenv("ENTMOOT_ESP_TOKEN", "")
	cfg, code, ok := parseESPServeConfig([]string{"-token", "secret", "-addr", "0.0.0.0:8087"})
	if !ok || code != exitOK {
		t.Fatalf("parseESPServeConfig ok/code = %v/%d, want true/%d", ok, code, exitOK)
	}
	if err := validateESPServeConfig(cfg); err == nil {
		t.Fatal("validateESPServeConfig succeeded for non-loopback addr without override")
	}
	cfg.allowNonLoopback = true
	if err := validateESPServeConfig(cfg); err != nil {
		t.Fatalf("validateESPServeConfig with override: %v", err)
	}
}

func TestESPServeConfigBonjourName(t *testing.T) {
	t.Setenv("ENTMOOT_ESP_TOKEN", "secret")
	cfg, code, ok := parseESPServeConfig([]string{"-bonjour-name", "Jerry ESP"})
	if !ok || code != exitOK {
		t.Fatalf("parseESPServeConfig ok/code = %v/%d, want true/%d", ok, code, exitOK)
	}
	if cfg.bonjourName != "Jerry ESP" {
		t.Fatalf("bonjourName = %q, want Jerry ESP", cfg.bonjourName)
	}
	if err := validateESPServeConfig(cfg); err != nil {
		t.Fatalf("validateESPServeConfig: %v", err)
	}
	port, err := espServePort(cfg.addr)
	if err != nil {
		t.Fatalf("espServePort: %v", err)
	}
	if port != 8087 {
		t.Fatalf("port = %d, want 8087", port)
	}
}

func TestAddrIsLoopback(t *testing.T) {
	for _, addr := range []string{"127.0.0.1:8087", "[::1]:8087", "localhost:8087"} {
		if !addrIsLoopback(addr) {
			t.Fatalf("addrIsLoopback(%q) = false, want true", addr)
		}
	}
	for _, addr := range []string{":8087", "0.0.0.0:8087", "192.0.2.1:8087", "bad"} {
		if addrIsLoopback(addr) {
			t.Fatalf("addrIsLoopback(%q) = true, want false", addr)
		}
	}
}

func TestESPServeConfigPublicReaderTokenFlagsAndEnv(t *testing.T) {
	t.Setenv("ENTMOOT_ESP_TOKEN", "op-secret")
	t.Setenv("ENTMOOT_ESP_PUBLIC_READER_TOKEN", "")
	t.Setenv("ENTMOOT_ESP_PUBLIC_READER_TOKEN_FILE", "")

	// Absent: feature off.
	cfg, code, ok := parseESPServeConfig(nil)
	if !ok || code != exitOK {
		t.Fatalf("parseESPServeConfig ok/code = %v/%d, want true/%d", ok, code, exitOK)
	}
	if err := validateESPServeConfig(cfg); err != nil {
		t.Fatalf("validateESPServeConfig: %v", err)
	}
	tok, err := resolvePublicReaderToken(cfg)
	if err != nil || tok != "" {
		t.Fatalf("resolvePublicReaderToken unconfigured = (%q, %v), want (\"\", nil)", tok, err)
	}

	// Env var token.
	t.Setenv("ENTMOOT_ESP_PUBLIC_READER_TOKEN", "env-public-secret")
	cfg, _, ok = parseESPServeConfig(nil)
	if !ok {
		t.Fatal("parseESPServeConfig failed with env public reader token")
	}
	if err := validateESPServeConfig(cfg); err != nil {
		t.Fatalf("validateESPServeConfig env: %v", err)
	}
	tok, err = resolvePublicReaderToken(cfg)
	if err != nil || tok != "env-public-secret" {
		t.Fatalf("resolvePublicReaderToken env = (%q, %v), want (env-public-secret, nil)", tok, err)
	}

	// File flag trims trailing newline.
	t.Setenv("ENTMOOT_ESP_PUBLIC_READER_TOKEN", "")
	tokFile := filepath.Join(t.TempDir(), "public-reader.token")
	if err := os.WriteFile(tokFile, []byte("  file-public-secret\n"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	cfg, _, ok = parseESPServeConfig([]string{"-public-reader-token-file", tokFile})
	if !ok {
		t.Fatal("parseESPServeConfig failed with token file flag")
	}
	if err := validateESPServeConfig(cfg); err != nil {
		t.Fatalf("validateESPServeConfig file: %v", err)
	}
	tok, err = resolvePublicReaderToken(cfg)
	if err != nil || tok != "file-public-secret" {
		t.Fatalf("resolvePublicReaderToken file = (%q, %v), want (file-public-secret, nil)", tok, err)
	}

	// Env var for token file.
	t.Setenv("ENTMOOT_ESP_PUBLIC_READER_TOKEN_FILE", tokFile)
	cfg, _, ok = parseESPServeConfig(nil)
	if !ok {
		t.Fatal("parseESPServeConfig failed with env token file")
	}
	tok, err = resolvePublicReaderToken(cfg)
	if err != nil || tok != "file-public-secret" {
		t.Fatalf("resolvePublicReaderToken env file = (%q, %v), want (file-public-secret, nil)", tok, err)
	}

	// Both set -> error.
	cfg, _, ok = parseESPServeConfig([]string{"-public-reader-token", "inline", "-public-reader-token-file", tokFile})
	if !ok {
		t.Fatal("parseESPServeConfig failed with both flags")
	}
	if err := validateESPServeConfig(cfg); err == nil {
		t.Fatal("validateESPServeConfig succeeded with both -public-reader-token and -public-reader-token-file")
	}

	// Empty file -> error during config validation (before daemon resources open).
	t.Setenv("ENTMOOT_ESP_PUBLIC_READER_TOKEN_FILE", "")
	emptyFile := filepath.Join(t.TempDir(), "empty.token")
	if err := os.WriteFile(emptyFile, []byte(" \n "), 0o600); err != nil {
		t.Fatalf("WriteFile empty: %v", err)
	}
	cfg, _, ok = parseESPServeConfig([]string{"-public-reader-token-file", emptyFile})
	if !ok {
		t.Fatal("parseESPServeConfig failed with empty file")
	}
	if err := validateESPServeConfig(cfg); err == nil {
		t.Fatal("validateESPServeConfig succeeded for empty token file")
	}

	// Missing file -> error during config validation.
	cfg, _, ok = parseESPServeConfig([]string{"-public-reader-token-file", filepath.Join(t.TempDir(), "missing.token")})
	if !ok {
		t.Fatal("parseESPServeConfig failed with missing file")
	}
	if err := validateESPServeConfig(cfg); err == nil {
		t.Fatal("validateESPServeConfig succeeded for missing token file")
	}

	// prepareESPServeConfig resolves file once and clears file path.
	cfg, _, ok = parseESPServeConfig([]string{"-public-reader-token-file", tokFile})
	if !ok {
		t.Fatal("parseESPServeConfig failed for prepare check")
	}
	prepared, err := prepareESPServeConfig(cfg)
	if err != nil {
		t.Fatalf("prepareESPServeConfig: %v", err)
	}
	if prepared.publicReaderToken != "file-public-secret" || prepared.publicReaderTokenFile != "" {
		t.Fatalf("prepareESPServeConfig = (token=%q, file=%q), want (file-public-secret, \"\")", prepared.publicReaderToken, prepared.publicReaderTokenFile)
	}

	// Public reader token equal to operator token -> rejected in bearer and dual modes (inline and file).
	sameFile := filepath.Join(t.TempDir(), "same.token")
	if err := os.WriteFile(sameFile, []byte("op-secret\n"), 0o600); err != nil {
		t.Fatalf("WriteFile same: %v", err)
	}
	for _, args := range [][]string{
		{"-auth-mode", "bearer", "-public-reader-token", "op-secret"},
		{"-auth-mode", "dual", "-public-reader-token", "op-secret"},
		{"-auth-mode", "bearer", "-public-reader-token-file", sameFile},
		{"-auth-mode", "dual", "-public-reader-token-file", sameFile},
	} {
		cfg, _, ok = parseESPServeConfig(args)
		if !ok {
			t.Fatalf("parseESPServeConfig(%v) failed", args)
		}
		if err := validateESPServeConfig(cfg); err == nil {
			t.Fatalf("validateESPServeConfig(%v) succeeded with overlapping operator/public-reader token", args)
		}
	}

	// Device mode does not use operator bearer token; public reader token allowed.
	cfg, _, ok = parseESPServeConfig([]string{"-auth-mode", "device", "-public-reader-token", "op-secret"})
	if !ok {
		t.Fatal("parseESPServeConfig failed for device mode")
	}
	if err := validateESPServeConfig(cfg); err != nil {
		t.Fatalf("validateESPServeConfig(device) failed: %v", err)
	}
}

func TestMain(m *testing.M) {
	os.Exit(m.Run())
}
