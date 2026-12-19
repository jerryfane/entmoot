package main

import (
	"context"
	"log/slog"
	"time"

	"entmoot/pkg/entmoot"
	libp2ptransport "entmoot/pkg/entmoot/transport/libp2p"
)

type gossipStatsSource interface {
	TakeGossipStats() libp2ptransport.GossipStats
	TopicStats() map[entmoot.GroupID]libp2ptransport.TopicStats
}

// logGossipStats logs, once per interval in which GossipSub did anything, what
// it sent, dropped (mostly on full peer queues), announced and was asked for. Browser
// peers outside the mesh get messages only by asking for announced ids, so
// these tell a node that drops gossip to slow peers from peers that stop asking.
func logGossipStats(ctx context.Context, logger *slog.Logger, source gossipStatsSource, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	source.TakeGossipStats() // the first interval starts with the ticker
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		s := source.TakeGossipStats()
		if s.IsZero() {
			continue
		}
		// Connected members that are not subscribers are feed-mode browsers, or
		// gossip-mode ones whose SUBSCRIBE this node does not hold and which so
		// get nothing on the topic.
		for groupID, topic := range source.TopicStats() {
			logger.Info("gossip topic",
				slog.String("group_id", groupID.String()),
				slog.Int("subscribers", topic.Subscribers),
				slog.Int("connected_members", topic.ConnectedMembers))
		}
		logger.Info("gossip",
			slog.Duration("interval", interval),
			slog.Uint64("rpcs_sent", s.RPCsSent),
			slog.Uint64("rpcs_dropped", s.RPCsDropped),
			slog.Uint64("messages_sent", s.MessagesSent),
			slog.Uint64("messages_dropped", s.MessagesDropped),
			slog.Int("drop_peers", s.DropPeers),
			slog.Uint64("ihave_ids_sent", s.IHaveSent),
			slog.Uint64("iwant_ids_received", s.IWantReceived),
			slog.Uint64("grafts", s.Grafts),
			slog.Uint64("prunes", s.Prunes),
			slog.Uint64("delivered", s.Delivered),
			slog.Uint64("duplicates", s.Duplicates),
			slog.Uint64("rejected", s.Rejected),
			slog.Uint64("writers_opened", s.WritersOpened),
			slog.Uint64("writers_closed", s.WritersClosed))
	}
}
