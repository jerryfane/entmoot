package libp2ptransport

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"slices"
	"sync"
	"time"

	libp2p "github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/control"
	"github.com/libp2p/go-libp2p/core/event"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/peerstore"
	"github.com/libp2p/go-libp2p/p2p/host/eventbus"
	rcmgr "github.com/libp2p/go-libp2p/p2p/host/resource-manager"
	connmgr "github.com/libp2p/go-libp2p/p2p/net/connmgr"
	relayclient "github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/client"
	"github.com/libp2p/go-libp2p/x/rate"
	multiaddr "github.com/multiformats/go-multiaddr"

	"entmoot/pkg/entmoot"
	"entmoot/pkg/entmoot/keystore"
	"entmoot/pkg/entmoot/membership"
)

type ConnectivityMode string

const (
	DirectConnectivity    ConnectivityMode = "direct"
	RelayOnlyConnectivity ConnectivityMode = "relay_only"
)

const (
	// DefaultMaxConnections is the host-wide connection cap when the operator
	// sets none. It is shared by every group the host serves; a relay
	// service's budget is added on top (relayConnectionBudget).
	DefaultMaxConnections = 64
	// MaxConnectionsCeiling bounds an operator-set cap, so a typo cannot
	// remove the admission limit.
	MaxConnectionsCeiling = 1024
	// DefaultMaxConnectionsPerIP is go-libp2p's own per-address limit: eight
	// connections per IPv4 address or IPv6 /56.
	DefaultMaxConnectionsPerIP = 8
	maxPeerConnections         = 8
	maxPeerStreams             = 64
	// webrtcConnReservation is the memory go-libp2p's webrtc-direct listener
	// reserves for each connection - its SCTP receive buffer, 10 x 257 KiB -
	// at medium priority (p2p/transport/webrtc/listener.go).
	webrtcConnReservation = 10 * (256<<10 + 1<<10)
)

// ValidateMaxConnectionsPerIP reports whether n is an acceptable
// operator-set per-address connection cap.
func ValidateMaxConnectionsPerIP(n int) error {
	if n < 1 || n > MaxConnectionsCeiling {
		return fmt.Errorf("libp2p: max connections per IP %d out of range 1..%d", n, MaxConnectionsCeiling)
	}
	return nil
}

// perIPLimits returns resource manager options that admit perIP connections
// from one IPv4 address or IPv6 /56 (eight times that from an IPv6 /48), and
// scale go-libp2p's per-address connection rate limit by the same factor.
// Players behind one home router, carrier NAT or school network share an
// address, so go-libp2p's default of eight turns the ninth away. Loopback
// stays unlimited, as in go-libp2p.
func perIPLimits(perIP int) []rcmgr.Option {
	scale := float64(perIP) / DefaultMaxConnectionsPerIP
	return []rcmgr.Option{
		rcmgr.WithLimitPerSubnet(
			[]rcmgr.ConnLimitPerSubnet{{PrefixLength: 32, ConnCount: perIP}},
			[]rcmgr.ConnLimitPerSubnet{{PrefixLength: 56, ConnCount: perIP}, {PrefixLength: 48, ConnCount: 8 * perIP}},
		),
		rcmgr.WithConnRateLimiters(&rate.Limiter{
			NetworkPrefixLimits: []rate.PrefixLimit{
				{Prefix: netip.MustParsePrefix("127.0.0.0/8"), Limit: rate.Limit{}},
				{Prefix: netip.MustParsePrefix("::1/128"), Limit: rate.Limit{}},
			},
			SubnetRateLimiter: rate.SubnetLimiter{
				IPv4SubnetLimits: []rate.SubnetLimit{{PrefixLength: 32, Limit: rate.Limit{RPS: 0.2 * scale, Burst: 2 * perIP}}},
				IPv6SubnetLimits: []rate.SubnetLimit{
					{PrefixLength: 56, Limit: rate.Limit{RPS: 0.2 * scale, Burst: 2 * perIP}},
					{PrefixLength: 48, Limit: rate.Limit{RPS: 0.5 * scale, Burst: 10 * perIP}},
				},
				GracePeriod: time.Minute,
			},
		}),
	}
}

// ValidateMaxConnections reports whether n is an acceptable operator-set
// host connection cap.
func ValidateMaxConnections(n int) error {
	if n < 1 || n > MaxConnectionsCeiling {
		return fmt.Errorf("libp2p: max connections %d out of range 1..%d", n, MaxConnectionsCeiling)
	}
	return nil
}

// hostResourceLimits sizes the resource manager for hostConns connections on
// top of the machine-scaled defaults. System memory is raised when the scaled
// default is too small for hostConns webrtc-direct browsers to each get their
// medium-priority reservation; otherwise a small host's RAM, not the
// operator's cap, would decide how many browsers get in. The transient scope
// gets the same room: the listener reserves before the handshake and attaches
// the peer only after it, so in a reconnect storm every capped connection may
// hold its reservation there at once (#282).
func hostResourceLimits(hostConns int, scaled rcmgr.ConcreteLimitConfig) rcmgr.ConcreteLimitConfig {
	conns := rcmgr.ResourceLimits{
		Conns: rcmgr.LimitVal(hostConns), ConnsInbound: rcmgr.LimitVal(hostConns), ConnsOutbound: rcmgr.LimitVal(hostConns),
	}
	limits := rcmgr.PartialLimitConfig{
		System:    conns,
		Transient: conns,
		PeerDefault: rcmgr.ResourceLimits{
			Conns: maxPeerConnections, ConnsInbound: maxPeerConnections, ConnsOutbound: maxPeerConnections,
			Streams: maxPeerStreams, StreamsInbound: maxPeerStreams, StreamsOutbound: maxPeerStreams,
		},
	}
	built := limits.Build(scaled)
	// A medium-priority reservation succeeds only while usage stays within
	// (1+priority)/256 of the limit; round up so the last one fits too.
	share := 1 + int64(network.ReservationPriorityMedium)
	need := (int64(hostConns)*webrtcConnReservation*256 + share - 1) / share
	current := built.ToPartialLimitConfig()
	raised := false
	if memory := current.System.Memory; memory > 0 && int64(memory) < need {
		limits.System.Memory = rcmgr.LimitVal64(need)
		raised = true
	}
	if memory := current.Transient.Memory; memory > 0 && int64(memory) < need {
		limits.Transient.Memory = rcmgr.LimitVal64(need)
		raised = true
	}
	if raised {
		built = limits.Build(scaled)
	}
	return built
}

// relayConnectionBudget is how many connections a relay service can add to
// its host. Each allowlisted peer holds at most one reservation
// (MaxReservationsPerPeer is 1) and libp2p keeps one connection per peer, so
// the allowlist bounds relay clients; the reservation cap bounds them further
// when it is lower, but non-reserving circuit sources are only bounded by the
// ACL, so the allowlist is the number that has to be covered.
//
// Distinct peers, because that is what the ACL enforces: a repeated
// -relay-allow-peer must not buy the relay extra inbound connections.
func relayConnectionBudget(cfg RelayServerConfig) int {
	distinct := make(map[peer.ID]struct{}, len(cfg.AllowedPeers))
	for _, id := range cfg.AllowedPeers {
		distinct[id] = struct{}{}
	}
	return len(distinct)
}

type HostConfig struct {
	Mode        ConnectivityMode
	ListenAddrs []string
	// AnnounceAddrs replaces local listener addresses for a peer behind a
	// reverse proxy. Controlled circuit addresses are still included.
	AnnounceAddrs    []string
	ControlledRelays []peer.AddrInfo
	// RelayService, when set, also makes this host a bounded allowlisted
	// Circuit Relay v2 service for the peers it names - one process that both
	// talks to a group and relays for its members.
	//
	// It is refused in relay-only mode. A relay-only host has no public
	// listener to relay through, and it is the one profile where sharing the
	// identity matters: relay-only exists so a peer's address stays private,
	// while a relay has to publish one.
	RelayService *RelayServerConfig
	// MaxConnections caps the host's connections across all its groups; zero
	// means DefaultMaxConnections, so HostConfig literals that do not care
	// keep the default. The resource manager refuses connections past it, so
	// the connection manager (low water 3/4, high water the cap) never has
	// to trim.
	MaxConnections int
	// MaxConnectionsPerIP caps connections from one address (see
	// perIPLimits); zero means DefaultMaxConnectionsPerIP.
	MaxConnectionsPerIP int
}

// NewConfiguredHost applies the selected address/privacy profile. Relay-only
// never enables mDNS, public discovery, hole punching, AutoNAT service, or a
// direct application listener.
func NewConfiguredHost(ctx context.Context, identity *keystore.Identity, cfg HostConfig) (host.Host, Binding, error) {
	if cfg.Mode != "" && cfg.Mode != DirectConnectivity && cfg.Mode != RelayOnlyConnectivity {
		return nil, Binding{}, fmt.Errorf("libp2p: unsupported connectivity mode %q", cfg.Mode)
	}
	if cfg.Mode == RelayOnlyConnectivity && len(cfg.ControlledRelays) == 0 {
		return nil, Binding{}, errors.New("libp2p: relay-only mode requires a controlled relay")
	}
	if cfg.Mode == RelayOnlyConnectivity && cfg.RelayService != nil {
		return nil, Binding{}, errors.New("libp2p: relay-only mode cannot also run a relay service")
	}
	if cfg.Mode == RelayOnlyConnectivity && len(cfg.AnnounceAddrs) != 0 {
		return nil, Binding{}, errors.New("libp2p: relay-only mode cannot announce direct addresses")
	}
	announced := make([]multiaddr.Multiaddr, 0, len(cfg.AnnounceAddrs))
	for _, raw := range cfg.AnnounceAddrs {
		addr, err := multiaddr.NewMultiaddr(raw)
		if err != nil {
			return nil, Binding{}, fmt.Errorf("libp2p: invalid announce address: %w", err)
		}
		if _, err := addr.ValueForProtocol(multiaddr.P_P2P); err == nil {
			return nil, Binding{}, errors.New("libp2p: announce address must omit /p2p; the host supplies its own peer id")
		}
		announced = append(announced, addr)
	}
	// Validate the relay service before anything needs closing, and size the
	// host budget around it. A relay client holds a connection for as long as
	// its reservation or circuit lives, and the ACL is what bounds how many
	// there can be: at most one per allowlisted peer. Taking that out of the
	// group's budget would let relay load crowd out this daemon's own group
	// peers - which are not Protect()ed - so the relay's share is added on
	// top instead, and the advertised reservation cap stays reachable.
	var serviceOptions []libp2p.Option
	var err error
	hostConns := DefaultMaxConnections
	if cfg.MaxConnections != 0 {
		if err := ValidateMaxConnections(cfg.MaxConnections); err != nil {
			return nil, Binding{}, err
		}
		hostConns = cfg.MaxConnections
	}
	if cfg.RelayService != nil {
		serviceOptions, err = RelayServiceOptions(*cfg.RelayService)
		if err != nil {
			return nil, Binding{}, err
		}
		hostConns += relayConnectionBudget(*cfg.RelayService)
	}
	perIP := DefaultMaxConnectionsPerIP
	if cfg.MaxConnectionsPerIP != 0 {
		if err := ValidateMaxConnectionsPerIP(cfg.MaxConnectionsPerIP); err != nil {
			return nil, Binding{}, err
		}
		perIP = cfg.MaxConnectionsPerIP
	}
	manager, err := connmgr.NewConnManager(hostConns*3/4, hostConns)
	if err != nil {
		return nil, Binding{}, err
	}
	resources, err := rcmgr.NewResourceManager(rcmgr.NewFixedLimiter(hostResourceLimits(hostConns, rcmgr.DefaultLimits.AutoScale())), perIPLimits(perIP)...)
	if err != nil {
		_ = manager.Close()
		return nil, Binding{}, err
	}
	options := []libp2p.Option{libp2p.ConnectionManager(manager), libp2p.ResourceManager(resources)}
	var privateAddresses *relayOnlyPeerstore
	var relayAddrs *advertisedRelayAddrs
	switch cfg.Mode {
	case "", DirectConnectivity:
		if len(cfg.ListenAddrs) > 0 {
			options = append(options, libp2p.ListenAddrStrings(cfg.ListenAddrs...))
		}
		// DCUtR upgrades a relayed connection to a direct one. Both ends must
		// speak it: a publicly reachable peer is the punch target for a NATed
		// peer, so the protocol is enabled even without local relays. Relay
		// rendezvous itself stays opt-in through ControlledRelays.
		options = append(options, libp2p.EnableRelay(), libp2p.EnableHolePunching())
		options = append(options, serviceOptions...)
		if len(cfg.ControlledRelays) > 0 {
			// libp2p only folds relay addresses into Addrs() once AutoNAT
			// reports no reachable address. Members must be able to publish a
			// circuit address as soon as the reservation exists, so mirror the
			// reservation manager's addresses unconditionally.
			relayAddrs = &advertisedRelayAddrs{}
		}
		if len(announced) > 0 || relayAddrs != nil {
			options = append(options, libp2p.AddrsFactory(func(addresses []multiaddr.Multiaddr) []multiaddr.Multiaddr {
				if len(announced) > 0 {
					addresses = announced
				}
				if relayAddrs != nil {
					return multiaddr.Unique(append(slices.Clone(addresses), relayAddrs.snapshot()...))
				}
				return slices.Clone(addresses)
			}))
		}
	case RelayOnlyConnectivity:
		gater := newRelayOnlyGater(cfg.ControlledRelays)
		privateAddresses, err = newRelayOnlyPeerstore(gater.relays)
		if err != nil {
			_ = manager.Close()
			_ = resources.Close()
			return nil, Binding{}, err
		}
		options = append(options,
			libp2p.NoListenAddrs,
			libp2p.DisableIdentifyAddressDiscovery(),
			libp2p.ForceReachabilityPrivate(),
			libp2p.EnableRelay(),
			libp2p.ConnectionGater(gater),
			libp2p.Peerstore(privateAddresses),
			libp2p.AddrsFactory(func(addresses []multiaddr.Multiaddr) []multiaddr.Multiaddr {
				return filterControlledCircuitAddresses(addresses, gater.relays)
			}),
		)
	}
	hostCtx := ctx
	var privateHost *relayOnlyHost
	if privateAddresses != nil {
		privateHost = &relayOnlyHost{addresses: privateAddresses}
		hostCtx, privateHost.cancel = context.WithCancel(ctx)
	}
	h, binding, err := newHost(identity, options...)
	if err != nil {
		if privateHost != nil {
			privateHost.cancel()
		}
		_ = manager.Close()
		_ = resources.Close()
		if privateAddresses != nil {
			_ = privateAddresses.Close()
		}
		return nil, Binding{}, err
	}
	if privateHost != nil {
		privateHost.Host = h
		h = privateHost
	}
	if h, err = trackIdentify(ctx, h); err != nil {
		return nil, Binding{}, err
	}
	if relayAddrs != nil {
		if err := relayAddrs.watch(hostCtx, h.EventBus()); err != nil {
			_ = h.Close()
			return nil, Binding{}, err
		}
	}
	if len(cfg.ControlledRelays) > 0 {
		reservations := &RelayReservationManager{Host: h, Relays: cfg.ControlledRelays}
		if err := reservations.Run(hostCtx); err != nil {
			_ = h.Close()
			return nil, Binding{}, err
		}
	}
	return h, binding, err
}

// InstallVerifiedPeer accepts invite/static/identify hints only after the
// roster key binds both full-width identifiers. Stale hints expire in 30 min.
func InstallVerifiedPeer(h host.Host, r *membership.Group, member entmoot.NodeInfo, peerID peer.ID, addresses []multiaddr.Multiaddr, ttl time.Duration, mode ConnectivityMode, controlledRelays []peer.AddrInfo) error {
	if h == nil || r == nil || member.MemberID == nil || !r.IsMemberID(*member.MemberID) {
		return errors.New("libp2p: address hint is not for a current member")
	}
	if err := VerifyBinding(member.EntmootPubKey, *member.MemberID, peerID); err != nil {
		return err
	}
	if ttl <= 0 || ttl > maxPeerAddressAge {
		ttl = maxPeerAddressAge
	}
	addresses = profileAddresses(peerID, addresses, mode, controlledRelays)
	if len(addresses) == 0 {
		return errors.New("libp2p: no address survives the connectivity profile")
	}
	h.Peerstore().AddAddrs(peerID, addresses, ttl)
	return nil
}

// profileAddresses returns the addresses a connectivity profile permits for a
// peer. It never mutates its input: callers hold address sets that must stay
// intact when nothing survives.
func profileAddresses(peerID peer.ID, addresses []multiaddr.Multiaddr, mode ConnectivityMode, controlledRelays []peer.AddrInfo) []multiaddr.Multiaddr {
	if mode != RelayOnlyConnectivity {
		return slices.Clone(addresses)
	}
	allowed := make(map[peer.ID]struct{}, len(controlledRelays))
	for _, relay := range controlledRelays {
		allowed[relay.ID] = struct{}{}
	}
	filtered := make([]multiaddr.Multiaddr, 0, len(addresses))
	for _, address := range addresses {
		if peerIDIsControlledRelay(peerID, allowed) || circuitUsesControlledRelay(address, allowed) {
			filtered = append(filtered, address)
		}
	}
	return filtered
}

// VisiblePeerAddresses reports the peerstore addresses a caller may show for
// a peer, hiding direct addresses in relay-only mode so a privacy setting is
// not defeated by a listing.
func VisiblePeerAddresses(h host.Host, peerID peer.ID, mode ConnectivityMode, controlledRelays []peer.AddrInfo) []multiaddr.Multiaddr {
	if h == nil {
		return nil
	}
	addresses := h.Peerstore().Addrs(peerID)
	if mode != RelayOnlyConnectivity {
		return addresses
	}
	allowed := make(map[peer.ID]struct{}, len(controlledRelays))
	for _, relay := range controlledRelays {
		allowed[relay.ID] = struct{}{}
	}
	if peerIDIsControlledRelay(peerID, allowed) {
		return addresses
	}
	return filterControlledCircuitAddresses(addresses, allowed)
}

// advertisedRelayAddrs mirrors the reservation manager's circuit addresses so a
// direct-profile host advertises them without waiting for AutoNAT to report
// private reachability.
type advertisedRelayAddrs struct {
	mu    sync.RWMutex
	addrs []multiaddr.Multiaddr
}

func (a *advertisedRelayAddrs) snapshot() []multiaddr.Multiaddr {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return slices.Clone(a.addrs)
}

func (a *advertisedRelayAddrs) watch(ctx context.Context, bus event.Bus) error {
	subscription, err := bus.Subscribe(new(event.EvtAutoRelayAddrsUpdated))
	if err != nil {
		return err
	}
	go func() {
		defer subscription.Close()
		for {
			select {
			case <-ctx.Done():
				return
			case raw, ok := <-subscription.Out():
				if !ok {
					return
				}
				update, isUpdate := raw.(event.EvtAutoRelayAddrsUpdated)
				if !isUpdate {
					continue
				}
				a.mu.Lock()
				a.addrs = slices.Clone(update.RelayAddrs)
				a.mu.Unlock()
			}
		}
	}()
	return nil
}

type relayOnlyGater struct {
	relays map[peer.ID]struct{}
}

func newRelayOnlyGater(relays []peer.AddrInfo) *relayOnlyGater {
	allowed := make(map[peer.ID]struct{}, len(relays))
	for _, relay := range relays {
		allowed[relay.ID] = struct{}{}
	}
	return &relayOnlyGater{relays: allowed}
}

func (*relayOnlyGater) InterceptPeerDial(peer.ID) bool { return true }

func (g *relayOnlyGater) InterceptAddrDial(peerID peer.ID, address multiaddr.Multiaddr) bool {
	return peerIDIsControlledRelay(peerID, g.relays) || circuitUsesControlledRelay(address, g.relays)
}

func (g *relayOnlyGater) InterceptAccept(addresses network.ConnMultiaddrs) bool {
	return connectionUsesControlledRelay(addresses, g.relays)
}

func (g *relayOnlyGater) InterceptSecured(_ network.Direction, peerID peer.ID, addresses network.ConnMultiaddrs) bool {
	return peerIDIsControlledRelay(peerID, g.relays) || connectionUsesControlledRelay(addresses, g.relays)
}

func (g *relayOnlyGater) InterceptUpgraded(connection network.Conn) (bool, control.DisconnectReason) {
	allowed := peerIDIsControlledRelay(connection.RemotePeer(), g.relays) ||
		connectionUsesControlledRelay(connection, g.relays)
	return allowed, 0
}

func peerIDIsControlledRelay(peerID peer.ID, relays map[peer.ID]struct{}) bool {
	_, ok := relays[peerID]
	return ok
}

func isCircuitAddress(address multiaddr.Multiaddr) bool {
	found := false
	if address != nil {
		multiaddr.ForEach(address, func(component multiaddr.Component) bool {
			found = component.Protocol().Code == multiaddr.P_CIRCUIT
			return !found
		})
	}
	return found
}

func circuitUsesControlledRelay(address multiaddr.Multiaddr, relays map[peer.ID]struct{}) bool {
	var precedingPeer peer.ID
	allowed := false
	if address == nil {
		return false
	}
	multiaddr.ForEach(address, func(component multiaddr.Component) bool {
		switch component.Protocol().Code {
		case multiaddr.P_P2P:
			decoded, err := peer.Decode(component.Value())
			if err != nil {
				precedingPeer = ""
			} else {
				precedingPeer = decoded
			}
		case multiaddr.P_CIRCUIT:
			allowed = peerIDIsControlledRelay(precedingPeer, relays)
			return false
		}
		return true
	})
	return allowed
}

func connectionUsesControlledRelay(addresses network.ConnMultiaddrs, relays map[peer.ID]struct{}) bool {
	return addresses != nil &&
		(circuitUsesControlledRelay(addresses.LocalMultiaddr(), relays) ||
			circuitUsesControlledRelay(addresses.RemoteMultiaddr(), relays))
}

func filterControlledCircuitAddresses(addresses []multiaddr.Multiaddr, relays map[peer.ID]struct{}) []multiaddr.Multiaddr {
	filtered := make([]multiaddr.Multiaddr, 0, len(addresses))
	for _, address := range addresses {
		if circuitUsesControlledRelay(address, relays) {
			filtered = append(filtered, address)
		}
	}
	return filtered
}

// RelayReservationManager renews controlled-relay reservations at half-life.
type RelayReservationManager struct {
	Host    host.Host
	Relays  []peer.AddrInfo
	OnError func(peer.ID, error)
}

type relayReservationUpdate struct {
	peer      peer.ID
	expires   time.Time
	addresses []multiaddr.Multiaddr
	remove    bool
}

func (m *RelayReservationManager) Run(ctx context.Context) error {
	if m == nil || m.Host == nil || len(m.Relays) == 0 {
		return errors.New("libp2p: relay reservation manager is not configured")
	}
	emitter, err := m.Host.EventBus().Emitter(new(event.EvtAutoRelayAddrsUpdated), eventbus.Stateful)
	if err != nil {
		return err
	}
	relays := make(map[peer.ID]peer.AddrInfo, len(m.Relays))
	order := make([]peer.ID, 0, len(m.Relays))
	wake := make(map[peer.ID]chan struct{}, len(m.Relays))
	for _, relay := range m.Relays {
		current, exists := relays[relay.ID]
		if !exists {
			order = append(order, relay.ID)
			wake[relay.ID] = make(chan struct{}, 1)
		}
		current.ID = relay.ID
		current.Addrs = append(current.Addrs, relay.Addrs...)
		relays[relay.ID] = current
	}
	updates := make(chan relayReservationUpdate, len(order))
	notifiee := &network.NotifyBundle{DisconnectedF: func(_ network.Network, connection network.Conn) {
		if signal, ok := wake[connection.RemotePeer()]; ok {
			select {
			case signal <- struct{}{}:
			default:
			}
		}
	}}
	m.Host.Network().Notify(notifiee)
	go func() {
		defer emitter.Close()
		defer m.Host.Network().StopNotify(notifiee)
		defer func() {
			for _, id := range order {
				m.Host.ConnManager().Unprotect(id, "entmoot-relay")
			}
		}()
		active := make(map[peer.ID]relayReservationUpdate, len(order))
		for {
			var update relayReservationUpdate
			select {
			case <-ctx.Done():
				return
			case update = <-updates:
			}
			previous, exists := active[update.peer]
			if update.remove {
				// An old expiry timer must not retire a refreshed reservation.
				if !exists || (!update.expires.IsZero() && !previous.expires.Equal(update.expires)) {
					continue
				}
				delete(active, update.peer)
				m.Host.ConnManager().Unprotect(update.peer, "entmoot-relay")
			} else {
				if m.Host.Network().Connectedness(update.peer) != network.Connected {
					continue
				}
				active[update.peer] = update
				m.Host.ConnManager().Protect(update.peer, "entmoot-relay")
				if exists && slices.EqualFunc(previous.addresses, update.addresses, multiaddr.Multiaddr.Equal) {
					continue
				}
			}
			addresses := make([]multiaddr.Multiaddr, 0, len(active))
			for _, id := range order {
				addresses = append(addresses, active[id].addresses...)
			}
			_ = emitter.Emit(event.EvtAutoRelayAddrsUpdated{RelayAddrs: addresses})
		}
	}()
	for _, id := range order {
		relay := relays[id]
		m.Host.Peerstore().AddAddrs(id, relay.Addrs, peerstore.PermanentAddrTTL)
		go m.renew(ctx, relay, wake[id], updates)
	}
	return nil
}

func sendRelayUpdate(ctx context.Context, updates chan<- relayReservationUpdate, update relayReservationUpdate) bool {
	select {
	case <-ctx.Done():
		return false
	case updates <- update:
		return true
	}
}

func (m *RelayReservationManager) renew(ctx context.Context, relay peer.AddrInfo, wake <-chan struct{}, updates chan<- relayReservationUpdate) {
	backoff := time.Second
	var expiryTimer *time.Timer
	defer func() {
		if expiryTimer != nil {
			expiryTimer.Stop()
		}
	}()
	for ctx.Err() == nil {
		if m.Host.Network().Connectedness(relay.ID) != network.Connected {
			if !sendRelayUpdate(ctx, updates, relayReservationUpdate{peer: relay.ID, remove: true}) {
				return
			}
		}
		attempt, cancel := context.WithTimeout(ctx, 10*time.Second)
		reservation, err := relayclient.Reserve(attempt, m.Host, peer.AddrInfo{ID: relay.ID})
		cancel()
		delay := backoff
		if err != nil {
			if m.OnError != nil {
				m.OnError(relay.ID, err)
			}
			backoff = min(2*backoff, 30*time.Second)
		} else {
			backoff = time.Second
			update := relayReservationUpdate{
				peer: relay.ID, expires: reservation.Expiration,
				addresses: reservationCircuitAddresses(relay, reservation),
			}
			if !sendRelayUpdate(ctx, updates, update) {
				return
			}
			if expiryTimer != nil {
				expiryTimer.Stop()
			}
			expires := reservation.Expiration
			expiryTimer = time.AfterFunc(time.Until(expires), func() {
				sendRelayUpdate(ctx, updates, relayReservationUpdate{peer: relay.ID, expires: expires, remove: true})
			})
			delay = time.Until(expires) / 2
			if delay <= 0 {
				delay = time.Second
			}
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-wake:
			timer.Stop()
		case <-timer.C:
		}
	}
}

func reservationCircuitAddresses(relay peer.AddrInfo, reservation *relayclient.Reservation) []multiaddr.Multiaddr {
	suffix := multiaddr.StringCast("/p2p/" + relay.ID.String() + "/p2p-circuit")
	addresses := make([]multiaddr.Multiaddr, 0, len(reservation.Addrs))
	for _, address := range reservation.Addrs {
		info, err := peer.AddrInfoFromP2pAddr(address)
		if err != nil || info.ID != relay.ID {
			continue
		}
		for _, base := range info.Addrs {
			addresses = append(addresses, base.Encapsulate(suffix))
		}
	}
	if len(addresses) == 0 {
		// Explicitly configured private relays need not advertise public addrs.
		for _, address := range relay.Addrs {
			addresses = append(addresses, address.Encapsulate(suffix))
		}
	}
	return multiaddr.Unique(addresses)
}
