package main

import (
	"context"
	"log/slog"
	"time"

	"entmoot/pkg/entmoot"
	"entmoot/pkg/entmoot/store"
	libp2ptransport "entmoot/pkg/entmoot/transport/libp2p"
)

type gossipStatsSource interface {
	TakeGossipStats() libp2ptransport.GossipStats
}

// logGossipStats logs, once per interval in which GossipSub did anything, what
// it sent, dropped on full peer queues, announced and was asked for. Browser
// peers outside the mesh get messages only by asking for announced ids, so
// these tell a node that drops gossip to slow peers from peers that stop asking.
func logGossipStats(ctx context.Context, logger *slog.Logger, source gossipStatsSource, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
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

type writeStatsSource interface {
	WriteStats() map[entmoot.GroupID]store.WriteStats
}

// logStoreWrites logs, once per interval and per group that stored anything in
// it, how many messages were stored and in how many transactions. Their ratio
// is how well concurrent inserts are sharing transactions, which decides most
// of the bytes the store writes under load.
func logStoreWrites(ctx context.Context, logger *slog.Logger, source writeStatsSource, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	last := source.WriteStats()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		current := source.WriteStats()
		for groupID, stats := range current {
			previous := last[groupID]
			messages := stats.Messages - previous.Messages
			if messages == 0 {
				continue
			}
			logger.Info("store writes",
				slog.String("group_id", groupID.String()),
				slog.Duration("interval", interval),
				slog.Uint64("messages", messages),
				slog.Uint64("transactions", stats.Transactions-previous.Transactions))
		}
		last = current
	}
}
