package main

import (
	"os"
	"path/filepath"
	"testing"

	"entmoot/pkg/entmoot/esphttp"
)

func TestESPServeConfigRequiresToken(t *testing.T) {
	t.Setenv("ENTMOOT_ESP_TOKEN", "")
	cfg, code, ok := parseESPServeConfig(nil)
	if !ok || code != exitOK {
		t.Fatalf("parseESPServeConfig ok/code = %v/%d, want true/%d", ok, code, exitOK)
	}
	if _, err := prepareESPServeConfig(cfg); err == nil {
		t.Fatal("prepareESPServeConfig succeeded without token")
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
	prepared, err := prepareESPServeConfig(cfg)
	if err != nil {
		t.Fatalf("prepareESPServeConfig: %v", err)
	}
	if prepared.authMode != "device" {
		t.Fatalf("prepared authMode = %q, want device", prepared.authMode)
	}
}

func TestESPServeConfigDualModeRequiresToken(t *testing.T) {
	t.Setenv("ENTMOOT_ESP_TOKEN", "")
	cfg, code, ok := parseESPServeConfig([]string{"-auth-mode", "dual"})
	if !ok || code != exitOK {
		t.Fatalf("parseESPServeConfig ok/code = %v/%d, want true/%d", ok, code, exitOK)
	}
	if _, err := prepareESPServeConfig(cfg); err == nil {
		t.Fatal("prepareESPServeConfig succeeded for dual mode without token")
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
	prepared, err := prepareESPServeConfig(cfg)
	if err != nil {
		t.Fatalf("prepareESPServeConfig: %v", err)
	}
	if prepared.token != "env-secret" || prepared.authMode != string(esphttp.AuthModeBearer) {
		t.Fatalf("prepared (token, authMode) = (%q, %q), want (env-secret, bearer)", prepared.token, prepared.authMode)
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
	if _, err := prepareESPServeConfig(cfg); err != nil {
		t.Fatalf("prepareESPServeConfig: %v", err)
	}
}

func TestESPServeConfigRejectsPartialAPNs(t *testing.T) {
	t.Setenv("ENTMOOT_ESP_TOKEN", "secret")
	cfg, code, ok := parseESPServeConfig([]string{"-apns-team-id", "TEAM"})
	if !ok || code != exitOK {
		t.Fatalf("parseESPServeConfig ok/code = %v/%d, want true/%d", ok, code, exitOK)
	}
	if _, err := prepareESPServeConfig(cfg); err == nil {
		t.Fatal("prepareESPServeConfig succeeded for partial APNs config")
	}
}

func TestESPServeConfigRejectsNonLoopbackByDefault(t *testing.T) {
	t.Setenv("ENTMOOT_ESP_TOKEN", "")
	cfg, code, ok := parseESPServeConfig([]string{"-token", "secret", "-addr", "0.0.0.0:8087"})
	if !ok || code != exitOK {
		t.Fatalf("parseESPServeConfig ok/code = %v/%d, want true/%d", ok, code, exitOK)
	}
	if _, err := prepareESPServeConfig(cfg); err == nil {
		t.Fatal("prepareESPServeConfig succeeded for non-loopback addr without override")
	}
	cfg.allowNonLoopback = true
	if _, err := prepareESPServeConfig(cfg); err != nil {
		t.Fatalf("prepareESPServeConfig with override: %v", err)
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
	if _, err := prepareESPServeConfig(cfg); err != nil {
		t.Fatalf("prepareESPServeConfig: %v", err)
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
	prepared, err := prepareESPServeConfig(cfg)
	if err != nil || prepared.publicReaderToken != "" {
		t.Fatalf("prepareESPServeConfig unconfigured = (token=%q, %v), want (\"\", nil)", prepared.publicReaderToken, err)
	}

	// Env var token.
	t.Setenv("ENTMOOT_ESP_PUBLIC_READER_TOKEN", "env-public-secret")
	cfg, _, ok = parseESPServeConfig(nil)
	if !ok {
		t.Fatal("parseESPServeConfig failed with env public reader token")
	}
	prepared, err = prepareESPServeConfig(cfg)
	if err != nil || prepared.publicReaderToken != "env-public-secret" {
		t.Fatalf("prepareESPServeConfig env = (token=%q, %v), want (env-public-secret, nil)", prepared.publicReaderToken, err)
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
	prepared, err = prepareESPServeConfig(cfg)
	if err != nil || prepared.publicReaderToken != "file-public-secret" || prepared.publicReaderTokenFile != "" {
		t.Fatalf("prepareESPServeConfig file = (token=%q, file=%q, %v), want (file-public-secret, \"\", nil)", prepared.publicReaderToken, prepared.publicReaderTokenFile, err)
	}

	// Env var for token file.
	t.Setenv("ENTMOOT_ESP_PUBLIC_READER_TOKEN_FILE", tokFile)
	cfg, _, ok = parseESPServeConfig(nil)
	if !ok {
		t.Fatal("parseESPServeConfig failed with env token file")
	}
	prepared, err = prepareESPServeConfig(cfg)
	if err != nil || prepared.publicReaderToken != "file-public-secret" {
		t.Fatalf("prepareESPServeConfig env file = (token=%q, %v), want (file-public-secret, nil)", prepared.publicReaderToken, err)
	}

	// Both set -> error.
	cfg, _, ok = parseESPServeConfig([]string{"-public-reader-token", "inline", "-public-reader-token-file", tokFile})
	if !ok {
		t.Fatal("parseESPServeConfig failed with both flags")
	}
	if _, err := prepareESPServeConfig(cfg); err == nil {
		t.Fatal("prepareESPServeConfig succeeded with both -public-reader-token and -public-reader-token-file")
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
	if _, err := prepareESPServeConfig(cfg); err == nil {
		t.Fatal("prepareESPServeConfig succeeded for empty token file")
	}

	// Missing file -> error during config validation.
	cfg, _, ok = parseESPServeConfig([]string{"-public-reader-token-file", filepath.Join(t.TempDir(), "missing.token")})
	if !ok {
		t.Fatal("parseESPServeConfig failed with missing file")
	}
	if _, err := prepareESPServeConfig(cfg); err == nil {
		t.Fatal("prepareESPServeConfig succeeded for missing token file")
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
		if _, err := prepareESPServeConfig(cfg); err == nil {
			t.Fatalf("prepareESPServeConfig(%v) succeeded with overlapping operator/public-reader token", args)
		}
	}

	// Device mode does not use operator bearer token; public reader token allowed.
	cfg, _, ok = parseESPServeConfig([]string{"-auth-mode", "device", "-public-reader-token", "op-secret"})
	if !ok {
		t.Fatal("parseESPServeConfig failed for device mode")
	}
	prepared, err = prepareESPServeConfig(cfg)
	if err != nil || prepared.publicReaderToken != "op-secret" {
		t.Fatalf("prepareESPServeConfig(device) = (token=%q, %v), want (op-secret, nil)", prepared.publicReaderToken, err)
	}
}

func TestMain(m *testing.M) {
	os.Exit(m.Run())
}
