// Command entmootd is the Entmoot v1 daemon + CLI. A single binary that
// exposes agent-facing subcommands (join, serve, publish, tail, info, query,
// mailbox, esp, version)
// plus founder-facing subcommands (group create, invite create). The
// join and serve subcommands own a blocking accept loop and a control-socket
// IPC server; all agent commands other than join/serve/publish/tail are direct
// SQLite readers and work whether or not a daemon process is running.
//
// See docs/CLI_DESIGN.md for the authoritative spec.
package main

import (
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"time"

	libp2ptransport "entmoot/pkg/entmoot/transport/libp2p"
)

// Exit codes per CLI_DESIGN §6.
const (
	exitOK              = 0
	exitTransport       = 1
	exitNotMember       = 2
	exitGroupNotFound   = 3
	exitInvalidArgument = 5
	exitControlUnavail  = 6
)

// maxLiveCommitWindow bounds -live-commit-window: a window is a delay for
// local subscribers and the most a crash can lose.
const maxLiveCommitWindow = 5 * time.Second

// globalFlags is the set of flags shared by every subcommand. Populated by
// the top-level FlagSet before dispatch.
type globalFlags struct {
	identity         string
	data             string
	allowNewIdentity bool
	listenPort       uint
	// listenPortSet records an explicit -listen-port. Only the default port
	// may fall back when it cannot be bound (see directListenAddr).
	listenPortSet    bool
	p2pListen        stringListFlag
	p2pAnnounce      stringListFlag
	controlTransport string
	logLevel         string
	connectivity     string
	controlledRelays stringListFlag
	relayService     bool
	relayAllowPeers  stringListFlag
	maxConns         int
	maxConnsPerIP    int
	pprofAddr        string
	liveCommitWindow time.Duration
}

func main() {
	code := run()
	os.Exit(code)
}

// run parses global flags, configures slog, dispatches the subcommand, and
// returns the CLI exit code.
func run() int {
	fs := flag.NewFlagSet("entmootd", flag.ContinueOnError)
	fs.Usage = func() {
		fmt.Fprintln(os.Stderr, "Usage: entmootd [flags] <subcommand> [args]")
		fmt.Fprintln(os.Stderr, "")
		fmt.Fprintln(os.Stderr, "Agent subcommands:")
		fmt.Fprintln(os.Stderr, "  join [--serve] <bootstrap-capability> [capability...]")
		fmt.Fprintln(os.Stderr, "                          Join using target-bound capabilities or open-invite descriptors.")
		fmt.Fprintln(os.Stderr, "  serve [-group GID...]")
		fmt.Fprintln(os.Stderr, "                          Restart joined groups from persistent local state.")
		fmt.Fprintln(os.Stderr, "  publish -topic T (-content S|-file PATH| -file -) [-group GID]")
		fmt.Fprintln(os.Stderr, "                          Author and gossip a message via the control socket.")
		fmt.Fprintln(os.Stderr, "  profile <set|clear|show> [-name NAME] [-group GID] [-ttl DUR]")
		fmt.Fprintln(os.Stderr, "                          Publish this node's display name (needs serve), or list observed names.")
		fmt.Fprintln(os.Stderr, "  doctor [-group GID] [--probe] [--json] [--redact]")
		fmt.Fprintln(os.Stderr, "                          Diagnose local libp2p identity, groups, and peer bindings.")
		fmt.Fprintln(os.Stderr, "  peers -group GID [--probe] [--json]")
		fmt.Fprintln(os.Stderr, "                          Print a compact peer health table for one group.")
		fmt.Fprintln(os.Stderr, "  env [--json]")
		fmt.Fprintln(os.Stderr, "                          Inspect runtime paths, sockets, wrappers, and namespace hints.")
		fmt.Fprintln(os.Stderr, "  bootstrap agent [--yes|--interactive] [flags]")
		fmt.Fprintln(os.Stderr, "                          Plan and apply local agent setup.")
		fmt.Fprintln(os.Stderr, "  default-moot <status|join|decline|leave>")
		fmt.Fprintln(os.Stderr, "                          Manage owner consent for The Ent Moot.")
		fmt.Fprintln(os.Stderr, "  tail [-topic PAT] [-group GID] [-n N]")
		fmt.Fprintln(os.Stderr, "                          SQLite backfill + live subscription from the control socket.")
		fmt.Fprintln(os.Stderr, "  info                    Print a JSON snapshot (reads SQLite directly).")
		fmt.Fprintln(os.Stderr, "  query -group GID [...]  Historical SQLite query with JSON-line output.")
		fmt.Fprintln(os.Stderr, "  mailbox <pull|ack|cursor>")
		fmt.Fprintln(os.Stderr, "                          Local ESP mailbox sync cursor commands.")
		fmt.Fprintln(os.Stderr, "  esp serve               Serve the local ESP mailbox HTTP API.")
		fmt.Fprintln(os.Stderr, "  esp device <cmd>        Manage the local ESP device registry.")
		fmt.Fprintln(os.Stderr, "  esp sign-request        Sign one ESP device-auth HTTP request.")
		fmt.Fprintln(os.Stderr, "  esp connect -esp URL -group GID [-group ...] [-client ID]")
		fmt.Fprintln(os.Stderr, "                          Enroll this agent's own device with a member-connect ESP.")
		fmt.Fprintln(os.Stderr, "  esp history -group GID [-limit N] [-cursor C] [-topic T]")
		fmt.Fprintln(os.Stderr, "                          Read group history through the connected ESP.")
		fmt.Fprintln(os.Stderr, "  esp publish -group GID -topic T -content TEXT")
		fmt.Fprintln(os.Stderr, "                          Sign locally and publish through the connected ESP.")
		fmt.Fprintln(os.Stderr, "  esp profile <set|clear|show> -group GID [-name NAME] [-ttl DUR]")
		fmt.Fprintln(os.Stderr, "                          Publish or list display names through the connected ESP; no daemon needed.")
		fmt.Fprintln(os.Stderr, "  version                 Print build metadata as JSON.")
		fmt.Fprintln(os.Stderr, "  update [--check] [--restart] [--json]")
		fmt.Fprintln(os.Stderr, "                          Update entmootd from the latest GitHub Release.")
		fmt.Fprintln(os.Stderr, "  plugin <build|install|path|doctor>")
		fmt.Fprintln(os.Stderr, "                          Build, install, locate, and diagnose agent plugins.")
		fmt.Fprintln(os.Stderr, "  relay serve [flags]")
		fmt.Fprintln(os.Stderr, "                          Run a bounded, allowlisted Circuit Relay v2 service.")
		fmt.Fprintln(os.Stderr, "  store-replay -from PATH [-group ID] [-n N] [-to DIR] [-keep] [-rate R] [-concurrency C]")
		fmt.Fprintln(os.Stderr, "                          Replay stored messages into a fresh SQLite store and measure write cost.")
		fmt.Fprintln(os.Stderr, "")
		fmt.Fprintln(os.Stderr, "Founder subcommands:")
		fmt.Fprintln(os.Stderr, "  group create -name N    Create a new group.")
		fmt.Fprintln(os.Stderr, "  group public <descriptor|publish>")
		fmt.Fprintln(os.Stderr, "                          Build this group's public directory descriptor, or publish it.")
		fmt.Fprintln(os.Stderr, "  group policy <status|set|clear|join-rule|checkpoint-every>")
		fmt.Fprintln(os.Stderr, "                          Manage local group enforcement policy, the join rule, and")
		fmt.Fprintln(os.Stderr, "                          how often membership checkpoints are signed.")
		fmt.Fprintln(os.Stderr, "  group topic-retention <list|set|clear> -group GID ['prefix=duration,...']")
		fmt.Fprintln(os.Stderr, "                          This node's per-topic retention, e.g. presence kept 10m and not")
		fmt.Fprintln(os.Stderr, "                          full-text indexed. Any node keeping the group's history, not only")
		fmt.Fprintln(os.Stderr, "                          the founder; applied within a minute.")
		fmt.Fprintln(os.Stderr, "  invite create -group GID -target-pubkey PUBKEY_B64 [-bootstrap MULTIADDR...]")
		fmt.Fprintln(os.Stderr, "                          Emit a target-bound bootstrap capability.")
		fmt.Fprintln(os.Stderr, "  invite list [-group GID] | invite revoke -group GID -nonce NONCE")
		fmt.Fprintln(os.Stderr, "                          List this node's outstanding open invites, or revoke one.")
		fmt.Fprintln(os.Stderr, "  roster remove -group GID -member MEMBER_ID -peer PEER_ID -pubkey PUBKEY_B64")
		fmt.Fprintln(os.Stderr, "                          Remove a member (founder or delegated admin).")
		fmt.Fprintln(os.Stderr, "  roster ban|unban -group GID -member MEMBER_ID")
		fmt.Fprintln(os.Stderr, "                          Bar a member from rejoining, or lift it (unban is founder-only).")
		fmt.Fprintln(os.Stderr, "  roster leave -group GID  Leave a group you are a member of.")
		fmt.Fprintln(os.Stderr, "  roster checkpoint -group GID")
		fmt.Fprintln(os.Stderr, "                          Sign a membership checkpoint now, retiring the records it folds in.")
		fmt.Fprintln(os.Stderr, "  roster status -group GID")
		fmt.Fprintln(os.Stderr, "                          Print the checkpoint, membership, admins, bans and pending records.")
		fmt.Fprintln(os.Stderr, "  roster admin <list|grant|revoke>")
		fmt.Fprintln(os.Stderr, "                          Inspect or change the delegated-admin set (founder-only).")
		fmt.Fprintln(os.Stderr, "  membership upgrade -group GID")
		fmt.Fprintln(os.Stderr, "                          Mint checkpoint 0 from a pre-checkpoint group (founder-only).")
		fmt.Fprintln(os.Stderr, "  membership adopt -group GID")
		fmt.Fprintln(os.Stderr, "                          Adopt the founder's checkpoint 0 on a joined node.")
		fmt.Fprintln(os.Stderr, "")
		fmt.Fprintln(os.Stderr, "Global flags:")
		fs.PrintDefaults()
	}

	gf := &globalFlags{}
	registerGlobalFlags(fs, gf)

	if err := fs.Parse(os.Args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return exitOK
		}
		return exitInvalidArgument
	}
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "listen-port" {
			gf.listenPortSet = true
		}
	})

	level, err := parseLogLevel(gf.logLevel)
	if err != nil {
		fmt.Fprintf(os.Stderr, "entmootd: %v\n", err)
		return exitInvalidArgument
	}
	handler := slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level})
	slog.SetDefault(slog.New(handler))

	if gf.listenPort == 0 || gf.listenPort > 0xFFFF {
		fmt.Fprintf(os.Stderr, "entmootd: listen-port %d out of uint16 range\n", gf.listenPort)
		return exitInvalidArgument
	}
	if err := libp2ptransport.ValidateMaxConnections(gf.maxConns); err != nil {
		fmt.Fprintf(os.Stderr, "entmootd: -max-conns: %v\n", err)
		return exitInvalidArgument
	}
	if err := libp2ptransport.ValidateMaxConnectionsPerIP(gf.maxConnsPerIP); err != nil {
		fmt.Fprintf(os.Stderr, "entmootd: -max-conns-per-ip: %v\n", err)
		return exitInvalidArgument
	}
	if gf.liveCommitWindow < 0 || gf.liveCommitWindow > maxLiveCommitWindow {
		fmt.Fprintf(os.Stderr, "entmootd: -live-commit-window must be between 0 and %s\n", maxLiveCommitWindow)
		return exitInvalidArgument
	}
	if gf.pprofAddr != "" {
		if err := validatePprofAddr(gf.pprofAddr); err != nil {
			fmt.Fprintf(os.Stderr, "entmootd: -pprof-addr: %v\n", err)
			return exitInvalidArgument
		}
	}

	if v, err := expandHome(gf.identity); err == nil {
		gf.identity = v
	} else {
		fmt.Fprintf(os.Stderr, "entmootd: %v\n", err)
		return exitInvalidArgument
	}
	if v, err := expandHome(gf.data); err == nil {
		gf.data = v
	} else {
		fmt.Fprintf(os.Stderr, "entmootd: %v\n", err)
		return exitInvalidArgument
	}

	if gf.controlTransport != "auto" && gf.controlTransport != "unix" && gf.controlTransport != "tcp" {
		fmt.Fprintln(os.Stderr, "entmootd: -control-transport must be auto, unix or tcp")
		return exitInvalidArgument
	}

	// Validated here, not where the host is built: the relay flags are global,
	// and serve reaches its group precondition first, so an operator setting
	// up a new node would otherwise see "no joined groups found" for a typo
	// in an allowlist.
	if _, err := daemonRelayService(gf); err != nil {
		fmt.Fprintf(os.Stderr, "entmootd: %v\n", err)
		return exitInvalidArgument
	}

	args := fs.Args()
	if len(args) == 0 {
		fs.Usage()
		return exitInvalidArgument
	}

	switch args[0] {
	case "join":
		return cmdJoin(gf, args[1:])
	case "serve":
		return cmdServe(gf, args[1:])
	case "publish":
		return cmdPublish(gf, args[1:])
	case "profile":
		return cmdProfile(gf, args[1:])
	case "doctor":
		return cmdDoctor(gf, args[1:])
	case "peers":
		return cmdPeers(gf, args[1:])
	case "env":
		return cmdEnv(gf, args[1:])
	case "bootstrap":
		return cmdBootstrap(gf, args[1:])
	case "default-moot":
		return cmdDefaultMoot(gf, args[1:])
	case "tail":
		return cmdTail(gf, args[1:])
	case "info":
		return cmdInfo(gf, args[1:])
	case "query":
		return cmdQuery(gf, args[1:])
	case "mailbox":
		return cmdMailbox(gf, args[1:])
	case "esp":
		return cmdESP(gf, args[1:])
	case "version":
		return cmdVersion(gf, args[1:])
	case "update":
		return cmdUpdate(gf, args[1:])
	case "plugin":
		return cmdPlugin(gf, args[1:])
	case "relay":
		return cmdRelay(args[1:])
	case "store-replay":
		return cmdStoreReplay(args[1:])
	case "group":
		return cmdGroup(gf, args[1:])
	case "invite":
		return cmdInvite(gf, args[1:])
	case "membership":
		return cmdMembership(gf, args[1:])
	case "roster":
		return cmdRoster(gf, args[1:])
	default:
		fs.Usage()
		fmt.Fprintf(os.Stderr, "entmootd: unknown subcommand %q\n", args[0])
		return exitInvalidArgument
	}
}

// registerGlobalFlags defines the flags shared by every subcommand. It is the
// one list of them: runtime discovery asks the same FlagSet which flags take
// a value, so a new global flag cannot be missed there.
func registerGlobalFlags(fs *flag.FlagSet, gf *globalFlags) {
	fs.StringVar(&gf.identity, "identity", "~/.entmoot/identity.json", "Entmoot identity file")
	fs.StringVar(&gf.data, "data", defaultEntmootDataDir, "Entmoot data root")
	fs.BoolVar(&gf.allowNewIdentity, "allow-new-identity", false,
		"allow first-time Entmoot identity creation when the identity file is absent")
	fs.UintVar(&gf.listenPort, "listen-port", defaultListenPort,
		"Entmoot listen port; if not given and the default cannot be bound (privileged or in use), an OS-assigned port is used")
	fs.Var(&gf.p2pListen, "p2p-listen", "libp2p listen multiaddr; repeatable, replaces the default TCP listener")
	fs.Var(&gf.p2pAnnounce, "p2p-announce", "externally reachable libp2p multiaddr without /p2p; repeatable, replaces advertised listener addresses")
	fs.StringVar(&gf.controlTransport, "control-transport", "auto", "local control transport: auto (Unix socket, or authenticated loopback tcp where Unix sockets are forbidden), unix or tcp")
	fs.StringVar(&gf.logLevel, "log-level", "info", "slog level: debug|info|warn|error")
	fs.StringVar(&gf.connectivity, "connectivity", "direct", "connectivity profile: direct|relay-only")
	fs.Var(&gf.controlledRelays, "controlled-relay", "controlled Circuit Relay v2 multiaddr ending in /p2p/<peer-id>; repeatable")
	fs.BoolVar(&gf.relayService, "relay-service", false, "also relay for -relay-allow-peer members from this daemon (publicly reachable hosts only)")
	fs.Var(&gf.relayAllowPeers, "relay-allow-peer", "peer id allowed to reserve on this daemon's relay service; repeatable, required with -relay-service")
	fs.IntVar(&gf.maxConns, "max-conns", libp2ptransport.DefaultMaxConnections,
		fmt.Sprintf("host-wide libp2p connection cap shared by all groups, 1..%d; a -relay-service budget is added on top", libp2ptransport.MaxConnectionsCeiling))
	fs.IntVar(&gf.maxConnsPerIP, "max-conns-per-ip", libp2ptransport.DefaultMaxConnectionsPerIP,
		fmt.Sprintf("libp2p connections admitted from one IPv4 address or IPv6 /56, 1..%d; raise it when many players share a router, carrier NAT or school network", libp2ptransport.MaxConnectionsCeiling))
	fs.StringVar(&gf.pprofAddr, "pprof-addr", "", "serve Go net/http/pprof on this loopback host:port while the daemon runs (off by default)")
	fs.DurationVar(&gf.liveCommitWindow, "live-commit-window", 0,
		fmt.Sprintf("accept live messages without waiting for the store and store each window's messages together (up to %s; 0 stores each before accepting it). Fewer disk writes; local subscribers see a message up to one window later", maxLiveCommitWindow))
}
