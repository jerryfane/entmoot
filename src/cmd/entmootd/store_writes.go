package main

import (
	"context"
	"log/slog"
	"time"

	"entmoot/pkg/entmoot"
	"entmoot/pkg/entmoot/store"
)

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
