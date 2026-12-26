package libp2ptransport

import (
	"sync"
	"sync/atomic"

	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
)

// GossipStats is what the router's GossipSub did over one interval, for
// telling a node that drops gossip to slow peers from peers that never ask.
type GossipStats struct {
	// RPCsSent and RPCsDropped count outbound RPCs queued for a peer and
	// dropped instead: mostly because that peer's queue was full, also when
	// the peer had no queue left (gone) or the RPC was over the size limit.
	// MessagesSent and MessagesDropped count the full messages in them.
	RPCsSent, RPCsDropped         uint64
	MessagesSent, MessagesDropped uint64
	// DropPeers is how many distinct peers had an RPC dropped.
	DropPeers int
	// IHaveSent counts message ids announced to peers outside the mesh;
	// IWantReceived counts message ids peers asked for in return.
	IHaveSent, IWantReceived uint64
	Grafts, Prunes           uint64
	// Delivered counts new valid messages; Duplicates the copies seen again;
	// Rejected the messages validation rejected or ignored.
	Delivered, Duplicates, Rejected uint64
	// WritersOpened and WritersClosed count the node's outbound pubsub
	// streams: one per peer, closed when it dies or the peer leaves.
	WritersOpened, WritersClosed uint64
}

// IsZero reports whether nothing happened in the interval.
func (s GossipStats) IsZero() bool { return s == GossipStats{} }

// gossipStats is a pubsub.RawTracer counting into GossipStats. Pubsub calls it
// synchronously from its event loop, its validation workers and its stream
// readers, concurrently, so every method only adds: atomically, or under mu
// for the drops, which take() reads together so a drop never splits across
// intervals.
type gossipStats struct {
	// writerClosed is told of each peer whose stream and state are gone.
	writerClosed func(peer.ID)

	rpcsSent, messagesSent       atomic.Uint64
	ihaveSent, iwantReceived     atomic.Uint64
	grafts, prunes               atomic.Uint64
	delivered, duplicates        atomic.Uint64
	rejected                     atomic.Uint64
	writersOpened, writersClosed atomic.Uint64

	mu                           sync.Mutex
	rpcsDropped, messagesDropped uint64
	dropPeers                    map[peer.ID]struct{}
}

var _ pubsub.RawTracer = (*gossipStats)(nil)

// take returns the counts since the previous take and starts a new interval.
func (g *gossipStats) take() GossipStats {
	g.mu.Lock()
	rpcsDropped, messagesDropped, dropPeers := g.rpcsDropped, g.messagesDropped, len(g.dropPeers)
	g.rpcsDropped, g.messagesDropped, g.dropPeers = 0, 0, nil
	g.mu.Unlock()
	return GossipStats{
		RPCsSent: g.rpcsSent.Swap(0), RPCsDropped: rpcsDropped,
		MessagesSent: g.messagesSent.Swap(0), MessagesDropped: messagesDropped,
		DropPeers: dropPeers,
		IHaveSent: g.ihaveSent.Swap(0), IWantReceived: g.iwantReceived.Swap(0),
		Grafts: g.grafts.Swap(0), Prunes: g.prunes.Swap(0),
		Delivered: g.delivered.Swap(0), Duplicates: g.duplicates.Swap(0), Rejected: g.rejected.Swap(0),
		WritersOpened: g.writersOpened.Swap(0), WritersClosed: g.writersClosed.Swap(0),
	}
}

func (g *gossipStats) SendRPC(rpc *pubsub.RPC, _ peer.ID) {
	g.rpcsSent.Add(1)
	g.messagesSent.Add(uint64(len(rpc.GetPublish())))
	var ids int
	for _, ihave := range rpc.GetControl().GetIhave() {
		ids += len(ihave.GetMessageIDs())
	}
	g.ihaveSent.Add(uint64(ids))
}

func (g *gossipStats) DropRPC(rpc *pubsub.RPC, p peer.ID) {
	g.mu.Lock()
	g.rpcsDropped++
	g.messagesDropped += uint64(len(rpc.GetPublish()))
	if g.dropPeers == nil {
		g.dropPeers = make(map[peer.ID]struct{})
	}
	g.dropPeers[p] = struct{}{}
	g.mu.Unlock()
}

func (g *gossipStats) RecvRPC(rpc *pubsub.RPC) {
	var ids int
	for _, iwant := range rpc.GetControl().GetIwant() {
		ids += len(iwant.GetMessageIDs())
	}
	g.iwantReceived.Add(uint64(ids))
}

func (g *gossipStats) OnNewOutboundStream(peer.ID, protocol.ID) { g.writersOpened.Add(1) }
func (g *gossipStats) OnClosedOutboundStream(p peer.ID) {
	g.writersClosed.Add(1)
	g.writerClosed(p)
}

func (g *gossipStats) Graft(peer.ID, string)                 { g.grafts.Add(1) }
func (g *gossipStats) Prune(peer.ID, string)                 { g.prunes.Add(1) }
func (g *gossipStats) DeliverMessage(*pubsub.Message)        { g.delivered.Add(1) }
func (g *gossipStats) DuplicateMessage(*pubsub.Message)      { g.duplicates.Add(1) }
func (g *gossipStats) RejectMessage(*pubsub.Message, string) { g.rejected.Add(1) }
func (g *gossipStats) Join(string)                           {}
func (g *gossipStats) Leave(string)                          {}
func (g *gossipStats) ValidateMessage(*pubsub.Message)       {}
func (g *gossipStats) ThrottlePeer(peer.ID)                  {}
func (g *gossipStats) UndeliverableMessage(*pubsub.Message)  {}
