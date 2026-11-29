package main

import (
	"context"
	"crypto/subtle"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"entmoot/pkg/entmoot"
	"entmoot/pkg/entmoot/esphttp"
	"entmoot/pkg/entmoot/espnotify"
	"entmoot/pkg/entmoot/ipc"
	"entmoot/pkg/entmoot/mailbox"
	"entmoot/pkg/entmoot/store"

	"github.com/grandcat/zeroconf"
)

func cmdESP(gf *globalFlags, args []string) int {
	if len(args) == 0 {
		fmt.Fprintln(os.Stderr, "esp: expected serve, device, sign-request, connect, history, publish, or profile")
		return exitInvalidArgument
	}
	switch args[0] {
	case "serve":
		return cmdESPServe(gf, args[1:])
	case "device":
		return cmdESPDevice(gf, args[1:])
	case "sign-request":
		return cmdESPSignRequest(gf, args[1:])
	case "connect":
		return cmdESPConnect(gf, args[1:])
	case "history":
		return cmdESPHistory(gf, args[1:])
	case "publish":
		return cmdESPPublish(gf, args[1:])
	case "profile":
		return cmdESPProfile(gf, args[1:])
	default:
		fmt.Fprintf(os.Stderr, "esp: unknown subcommand %q\n", args[0])
		return exitInvalidArgument
	}
}

type espServeConfig struct {
	addr                  string
	token                 string
	publicReaderToken     string
	publicReaderTokenFile string
	authMode              string
	deviceKeysPath        string
	allowNonLoopback      bool
	apnsTeamID            string
	apnsKeyID             string
	apnsTopic             string
	apnsKeyPath           string
	apnsSandbox           bool
	bonjourName           string
	// allowMemberConnect enables POST /v1/devices/connect, letting a current
	// group member enroll its own device without operator approval.
	allowMemberConnect bool
}

func cmdESPServe(gf *globalFlags, args []string) int {
	cfg, code, ok := parseESPServeConfig(args)
	if !ok {
		return code
	}
	cfg, err := prepareESPServeConfig(cfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "esp serve: %v\n", err)
		return exitInvalidArgument
	}
	return runESPServe(gf, cfg)
}

func parseESPServeConfig(args []string) (espServeConfig, int, bool) {
	fs := flag.NewFlagSet("esp serve", flag.ContinueOnError)
	cfg := espServeConfig{}
	fs.StringVar(&cfg.addr, "addr", "127.0.0.1:8087", "HTTP listen address")
	fs.StringVar(&cfg.authMode, "auth-mode", string(esphttp.AuthModeBearer), "auth mode: bearer, device, or dual")
	fs.StringVar(&cfg.token, "token", "", "bearer token (defaults to ENTMOOT_ESP_TOKEN)")
	fs.StringVar(&cfg.publicReaderToken, "public-reader-token", "", "read-only bearer token scoped to published public groups (defaults to ENTMOOT_ESP_PUBLIC_READER_TOKEN)")
	fs.StringVar(&cfg.publicReaderTokenFile, "public-reader-token-file", "", "path to file containing the public-reader bearer token (defaults to ENTMOOT_ESP_PUBLIC_READER_TOKEN_FILE)")
	fs.StringVar(&cfg.deviceKeysPath, "device-keys", "", "ESP device registry JSON path (default: <data>/esp-devices.json)")
	fs.BoolVar(&cfg.allowNonLoopback, "allow-non-loopback", false, "allow binding to a non-loopback interface")
	fs.StringVar(&cfg.apnsTeamID, "apns-team-id", "", "Apple Developer Team ID (defaults to ENTMOOT_APNS_TEAM_ID)")
	fs.StringVar(&cfg.apnsKeyID, "apns-key-id", "", "Apple APNs key id (defaults to ENTMOOT_APNS_KEY_ID)")
	fs.StringVar(&cfg.apnsTopic, "apns-topic", "", "Apple APNs topic/bundle id (defaults to ENTMOOT_APNS_TOPIC)")
	fs.StringVar(&cfg.apnsKeyPath, "apns-key", "", "Apple APNs .p8 key path (defaults to ENTMOOT_APNS_KEY)")
	fs.BoolVar(&cfg.apnsSandbox, "apns-sandbox", false, "send APNs requests to the sandbox endpoint")
	fs.StringVar(&cfg.bonjourName, "bonjour-name", "", "advertise ESP over Bonjour/mDNS with this instance name")
	fs.BoolVar(&cfg.allowMemberConnect, "allow-member-connect", false, "let current group members enroll their own devices via POST /v1/devices/connect (requires -auth-mode device or dual)")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return cfg, exitOK, false
		}
		return cfg, exitInvalidArgument, false
	}
	if cfg.token == "" {
		cfg.token = os.Getenv("ENTMOOT_ESP_TOKEN")
	}
	if cfg.publicReaderToken == "" {
		cfg.publicReaderToken = os.Getenv("ENTMOOT_ESP_PUBLIC_READER_TOKEN")
	}
	if cfg.publicReaderTokenFile == "" {
		cfg.publicReaderTokenFile = os.Getenv("ENTMOOT_ESP_PUBLIC_READER_TOKEN_FILE")
	}
	if cfg.apnsTeamID == "" {
		cfg.apnsTeamID = os.Getenv("ENTMOOT_APNS_TEAM_ID")
	}
	if cfg.apnsKeyID == "" {
		cfg.apnsKeyID = os.Getenv("ENTMOOT_APNS_KEY_ID")
	}
	if cfg.apnsTopic == "" {
		cfg.apnsTopic = os.Getenv("ENTMOOT_APNS_TOPIC")
	}
	if cfg.apnsKeyPath == "" {
		cfg.apnsKeyPath = os.Getenv("ENTMOOT_APNS_KEY")
	}
	if v := strings.ToLower(strings.TrimSpace(os.Getenv("ENTMOOT_APNS_SANDBOX"))); v == "1" || v == "true" || v == "yes" {
		cfg.apnsSandbox = true
	}
	return cfg, exitOK, true
}

func validateESPServeConfig(cfg espServeConfig) error {
	_, err := prepareESPServeConfig(cfg)
	return err
}

func prepareESPServeConfig(cfg espServeConfig) (espServeConfig, error) {
	mode := esphttp.AuthMode(cfg.authMode)
	switch mode {
	case esphttp.AuthModeBearer, esphttp.AuthModeDevice, esphttp.AuthModeDual:
	default:
		return espServeConfig{}, fmt.Errorf("unknown -auth-mode %q", cfg.authMode)
	}
	if (mode == esphttp.AuthModeBearer || mode == esphttp.AuthModeDual) && cfg.token == "" {
		return espServeConfig{}, errors.New("-token or ENTMOOT_ESP_TOKEN is required")
	}
	publicReaderToken, err := resolvePublicReaderToken(cfg)
	if err != nil {
		return espServeConfig{}, err
	}
	if (mode == esphttp.AuthModeBearer || mode == esphttp.AuthModeDual) && publicReaderToken != "" &&
		(subtle.ConstantTimeCompare([]byte(publicReaderToken), []byte(cfg.token)) == 1 ||
			subtle.ConstantTimeCompare([]byte(publicReaderToken), []byte(strings.TrimSpace(cfg.token))) == 1) {
		return espServeConfig{}, errors.New("public reader token must not match operator token")
	}
	cfg.publicReaderToken = publicReaderToken
	cfg.publicReaderTokenFile = ""
	if cfg.allowMemberConnect && mode != esphttp.AuthModeDevice && mode != esphttp.AuthModeDual {
		return espServeConfig{}, errors.New("-allow-member-connect requires -auth-mode device or dual")
	}
	if !cfg.allowNonLoopback && !addrIsLoopback(cfg.addr) {
		return espServeConfig{}, fmt.Errorf("-addr %s is not loopback; pass -allow-non-loopback only behind TLS/auth infrastructure", cfg.addr)
	}
	if strings.TrimSpace(cfg.bonjourName) != "" {
		if _, err := espServePort(cfg.addr); err != nil {
			return espServeConfig{}, fmt.Errorf("-bonjour-name requires a TCP port in -addr: %w", err)
		}
	}
	if err := validateAPNsConfig(cfg); err != nil {
		return espServeConfig{}, err
	}
	return cfg, nil
}

func validateAPNsConfig(cfg espServeConfig) error {
	set := 0
	for _, v := range []string{cfg.apnsTeamID, cfg.apnsKeyID, cfg.apnsTopic, cfg.apnsKeyPath} {
		if strings.TrimSpace(v) != "" {
			set++
		}
	}
	if set != 0 && set != 4 {
		return errors.New("APNs config requires all of -apns-team-id, -apns-key-id, -apns-topic, and -apns-key")
	}
	return nil
}

func resolvePublicReaderToken(cfg espServeConfig) (string, error) {
	if strings.TrimSpace(cfg.publicReaderToken) != "" && strings.TrimSpace(cfg.publicReaderTokenFile) != "" {
		return "", errors.New("cannot set both -public-reader-token and -public-reader-token-file")
	}
	if path := strings.TrimSpace(cfg.publicReaderTokenFile); path != "" {
		expanded, err := expandHome(path)
		if err != nil {
			return "", fmt.Errorf("public reader token file path: %w", err)
		}
		raw, err := os.ReadFile(expanded)
		if err != nil {
			return "", fmt.Errorf("read public reader token file: %w", err)
		}
		token := strings.TrimSpace(string(raw))
		if token == "" {
			return "", errors.New("public reader token file is empty")
		}
		return token, nil
	}
	return strings.TrimSpace(cfg.publicReaderToken), nil
}

func runESPServe(gf *globalFlags, cfg espServeConfig) int {
	resources, err := openMailboxServiceResources(gf)
	if err != nil {
		slog.Error("esp serve: open mailbox resources", slog.String("err", err.Error()))
		return exitTransport
	}
	defer resources.close()
	setupRes, err := setup(gf)
	if err != nil {
		slog.Error("esp serve: setup", slog.String("err", err.Error()))
		return exitTransport
	}

	var devices, memberDevices *esphttp.DeviceRegistry
	deviceRegistryPath := ""
	memberRegistryPath := ""
	if cfg.authMode == string(esphttp.AuthModeDevice) || cfg.authMode == string(esphttp.AuthModeDual) {
		path := cfg.deviceKeysPath
		if path == "" {
			path = filepath.Join(gf.data, "esp-devices.json")
		}
		path, err = expandHome(path)
		if err != nil {
			slog.Error("esp serve: device registry path", slog.String("err", err.Error()))
			return exitInvalidArgument
		}
		if cfg.allowMemberConnect {
			// A connect-only ESP may start before any operator device
			// exists; the first connect creates the file.
			devices, err = esphttp.LoadDeviceRegistryOrEmpty(path)
		} else {
			devices, err = esphttp.LoadDeviceRegistry(path)
		}
		if err != nil {
			slog.Error("esp serve: load device registry", slog.String("err", err.Error()))
			return exitInvalidArgument
		}
		deviceRegistryPath = path
		// Member devices live in their own file next to the operator
		// registry. Older binaries never read it, so a rollback drops member
		// access instead of promoting member devices to operator devices.
		memberRegistryPath = filepath.Join(filepath.Dir(path), espMemberDevicesFile)
		memberDevices, err = esphttp.LoadMemberDeviceRegistryOrEmpty(memberRegistryPath)
		if err != nil {
			slog.Error("esp serve: load member device registry", slog.String("err", err.Error()))
			return exitInvalidArgument
		}
	}
	notifier, err := buildESPNotifier(cfg)
	if err != nil {
		slog.Error("esp serve: create notifier", slog.String("err", err.Error()))
		return exitInvalidArgument
	}
	metadataStore, _ := resources.espState.(esphttp.GroupMetadataStore)
	var deviceGroups deviceGroupAuthorizer
	if devices != nil {
		deviceGroups = &fileBackedDeviceGroupAuthorizer{path: deviceRegistryPath, registry: devices}
	}

	handler, err := esphttp.NewHandler(esphttp.Config{
		Token:             cfg.token,
		PublicReaderToken: cfg.publicReaderToken,
		AuthMode:          esphttp.AuthMode(cfg.authMode),
		Devices:           devices,
		Service:           resources.service,
		Publisher:         controlSocketSignedPublisher{socketPath: controlSocketPath(gf.data), timeout: 30 * time.Second},
		Operations: espOperationExecutor{
			dataDir:       gf.data,
			identity:      setupRes.identity,
			socketPath:    controlSocketPath(gf.data),
			timeout:       30 * time.Second,
			metadataStore: metadataStore,
			stateStore:    resources.espState,
			deviceGroups:  deviceGroups,
		},
		Notifier:    notifier,
		State:       resources.espState,
		Groups:      localGroupCatalog{dataDir: gf.data, metadata: metadataStore},
		Diagnostics: espDiagnosticsProvider{flags: *gf},
		GroupExists: espGroupExists(gf.data),
		Logger:      slog.Default(),
		// Member devices are always roster-checked, even with connect off.
		MemberDevices: memberDevices,
		MemberRoster:  &esphttp.MembershipRoster{Root: gf.data},
		MemberConnect: esphttp.MemberConnectConfig{
			Enabled:      cfg.allowMemberConnect,
			RegistryPath: memberRegistryPath,
		},
	})
	if err != nil {
		slog.Error("esp serve: create handler", slog.String("err", err.Error()))
		return exitTransport
	}

	server := &http.Server{
		Addr:              cfg.addr,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
	}
	if closer, err := registerESPBonjour(cfg); err != nil {
		slog.Error("esp serve: register Bonjour", slog.String("err", err.Error()))
		return exitTransport
	} else if closer != nil {
		defer closer.Shutdown()
	}
	slog.Info("esp serve: listening", slog.String("addr", cfg.addr))
	if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		slog.Error("esp serve: http server", slog.String("err", err.Error()))
		return exitTransport
	}
	return exitOK
}

func buildESPNotifier(cfg espServeConfig) (espnotify.Notifier, error) {
	if strings.TrimSpace(cfg.apnsTeamID) == "" {
		return espnotify.NoopNotifier{}, nil
	}
	endpoint := espnotify.APNsProductionEndpoint
	if cfg.apnsSandbox {
		endpoint = espnotify.APNsSandboxEndpoint
	}
	keyPath, err := expandHome(cfg.apnsKeyPath)
	if err != nil {
		return nil, err
	}
	return espnotify.NewAPNsNotifier(espnotify.APNsConfig{
		TeamID:   cfg.apnsTeamID,
		KeyID:    cfg.apnsKeyID,
		Topic:    cfg.apnsTopic,
		KeyPath:  keyPath,
		Endpoint: endpoint,
	})
}

func registerESPBonjour(cfg espServeConfig) (*zeroconf.Server, error) {
	name := strings.TrimSpace(cfg.bonjourName)
	if name == "" {
		return nil, nil
	}
	port, err := espServePort(cfg.addr)
	if err != nil {
		return nil, err
	}
	server, err := zeroconf.Register(name, "_entmoot-esp._tcp", "local.", port, []string{
		"path=/",
		"auth_mode=" + cfg.authMode,
	}, nil)
	if err != nil {
		return nil, err
	}
	slog.Info("esp serve: Bonjour advertised",
		slog.String("name", name),
		slog.String("service", "_entmoot-esp._tcp"),
		slog.Int("port", port))
	return server, nil
}

func espServePort(addr string) (int, error) {
	_, portText, err := net.SplitHostPort(addr)
	if err != nil {
		return 0, err
	}
	port, err := strconv.Atoi(portText)
	if err != nil {
		return 0, err
	}
	if port <= 0 || port > 65535 {
		return 0, fmt.Errorf("port %d out of range", port)
	}
	return port, nil
}

type controlSocketSignedPublisher struct {
	socketPath string
	timeout    time.Duration
}

func (p controlSocketSignedPublisher) PublishSigned(ctx context.Context, msg entmoot.Message) (esphttp.PublishResult, error) {
	timeout := p.timeout
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	dialCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()

	conn, err := ipc.DialContext(dialCtx, p.socketPath)
	if err != nil {
		return esphttp.PublishResult{}, &esphttp.PublishError{
			HTTPStatus: http.StatusServiceUnavailable,
			Code:       "join_unavailable",
			Message:    noJoinHelp,
		}
	}
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(timeout)); err != nil {
		return esphttp.PublishResult{}, err
	}
	if err := ipc.EncodeAndWrite(conn, &ipc.SignedPublishReq{Message: msg}); err != nil {
		return esphttp.PublishResult{}, err
	}
	_, payload, err := ipc.ReadAndDecode(conn)
	if err != nil {
		return esphttp.PublishResult{}, err
	}
	switch v := payload.(type) {
	case *ipc.SignedPublishResp:
		authorMemberID, _ := entmoot.ResolvedMemberID(msg.Author)
		return esphttp.PublishResult{
			Status:         v.Status,
			Delivery:       v.Delivery,
			MessageID:      v.MessageID,
			GroupID:        v.GroupID,
			AuthorMemberID: authorMemberID,
			TimestampMS:    v.TimestampMS,
		}, nil
	case *ipc.ErrorFrame:
		return esphttp.PublishResult{}, publishHTTPError(v)
	default:
		return esphttp.PublishResult{}, fmt.Errorf("unexpected signed publish response %T", payload)
	}
}

func publishHTTPError(frame *ipc.ErrorFrame) error {
	if frame == nil {
		return &esphttp.PublishError{
			HTTPStatus: http.StatusInternalServerError,
			Code:       "internal_error",
			Message:    "signed publish failed",
		}
	}
	status := http.StatusInternalServerError
	code := "internal_error"
	switch frame.Code {
	case ipc.CodeInvalidArgument:
		status = http.StatusBadRequest
		code = "bad_request"
	case ipc.CodeNotMember:
		status = http.StatusForbidden
		code = "not_member"
	case ipc.CodeGroupNotFound:
		status = http.StatusNotFound
		code = "group_not_found"
	case ipc.CodeRateLimited:
		status = http.StatusTooManyRequests
		code = "rate_limited"
	case ipc.CodeConflict:
		// The only conflict signed publish reports is a roster head the
		// daemon has not synchronized yet; it can succeed on retry.
		status = http.StatusConflict
		code = "roster_head_unknown"
	case ipc.CodeInternal:
		status = http.StatusInternalServerError
	}
	return &esphttp.PublishError{
		HTTPStatus: status,
		Code:       code,
		Message:    frame.Message,
	}
}

type mailboxServiceResources struct {
	store       store.MessageStore
	cursorStore mailbox.CursorStore
	espState    esphttp.StateStore
	service     *mailbox.Service
}

func openMailboxServiceResources(gf *globalFlags) (*mailboxServiceResources, error) {
	if err := os.MkdirAll(gf.data, 0o700); err != nil {
		return nil, fmt.Errorf("mkdir data: %w", err)
	}
	st, err := store.OpenSQLite(gf.data)
	if err != nil {
		return nil, fmt.Errorf("open store: %w", err)
	}
	cursors, err := mailbox.OpenSQLiteCursorStore(gf.data)
	if err != nil {
		_ = st.Close()
		return nil, fmt.Errorf("open cursor store: %w", err)
	}
	espState, err := esphttp.OpenSQLiteStateStore(gf.data)
	if err != nil {
		_ = cursors.Close()
		_ = st.Close()
		return nil, fmt.Errorf("open ESP state store: %w", err)
	}
	svc, err := mailbox.NewWithCursorStore(st, cursors, nil)
	if err != nil {
		_ = espState.Close()
		_ = cursors.Close()
		_ = st.Close()
		return nil, fmt.Errorf("create service: %w", err)
	}
	return &mailboxServiceResources{store: st, cursorStore: cursors, espState: espState, service: svc}, nil
}

func (r *mailboxServiceResources) close() {
	_ = r.espState.Close()
	_ = r.cursorStore.Close()
	_ = r.store.Close()
}

func espGroupExists(dataRoot string) esphttp.GroupExistsFunc {
	return func(_ context.Context, groupID entmoot.GroupID) (bool, error) {
		gids, err := listGroupIDs(dataRoot, slog.Default())
		if err != nil {
			return false, err
		}
		for _, gid := range gids {
			if gid == groupID {
				return true, nil
			}
		}
		return false, nil
	}
}

func addrIsLoopback(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	host = strings.Trim(host, "[]")
	switch strings.ToLower(host) {
	case "localhost":
		return true
	case "":
		return false
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}
