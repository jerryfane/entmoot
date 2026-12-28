package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"

	"entmoot/pkg/entmoot"
	"entmoot/pkg/entmoot/membership"
)

var (
	errServeNoGroups       = errors.New("no joined groups found; run entmootd join <invite> once")
	errServeGroupMissing   = errors.New("joined group not found")
	errServeInvalidGroupID = errors.New("invalid group id")
)

func cmdServe(gf *globalFlags, args []string) int {
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	var groups repeatedStringFlag
	fs.Var(&groups, "group", "base64 group id to serve; may be repeated (default: all joined groups)")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return exitOK
		}
		return exitInvalidArgument
	}
	if fs.NArg() != 0 {
		fmt.Fprintf(os.Stderr, "serve: unexpected argument %q\n", fs.Arg(0))
		return exitInvalidArgument
	}
	for _, raw := range groups {
		if _, err := decodeGroupID(raw); err != nil {
			fmt.Fprintf(os.Stderr, "serve: invalid -group: %v\n", err)
			return exitInvalidArgument
		}
	}
	selectedGroups, err := selectServeGroupIDs(gf.data, []string(groups), slog.Default())
	if err != nil {
		switch {
		case errors.Is(err, errServeInvalidGroupID):
			fmt.Fprintf(os.Stderr, "serve: %v\n", err)
			return exitInvalidArgument
		case errors.Is(err, errServeNoGroups), errors.Is(err, errServeGroupMissing):
			fmt.Fprintf(os.Stderr, "serve: %v\n", err)
			return exitGroupNotFound
		default:
			slog.Error("serve: select groups", slog.String("err", err.Error()))
			return exitTransport
		}
	}

	return runGroupDaemon(gf, groupDaemonOptions{
		command: "serve",
		event:   "serving",
		loadGroups: func(ctx context.Context, runtime *groupRuntime, _ groupDaemonLoadContext) ([]entmoot.GroupID, int, error) {
			if code, err := loadLocalGroups(ctx, runtime, selectedGroups, len(groups) > 0); err != nil {
				return nil, code, err
			}
			active := runtime.ActiveGroupIDs()
			if len(active) == 0 {
				return nil, exitGroupNotFound, errServeNoGroups
			}
			return active, exitOK, nil
		},
	})
}

// loadLocalGroups adds groups this node has on disk. strict fails on a group
// that does not match the local identity instead of skipping it.
func loadLocalGroups(ctx context.Context, runtime *groupRuntime, groupIDs []entmoot.GroupID, strict bool) (int, error) {
	// A group carried over from the linear chain has no checkpoint until its
	// founder mints one, and only the founder can. Take it from a peer first,
	// and keep trying in the background: an operator who upgrades the founder
	// should not have to restart every other node afterwards.
	runtime.adoptPendingGroups(ctx, groupIDs)
	runtime.retryPendingAdoptions(ctx, groupIDs)
	for _, gid := range groupIDs {
		if !membership.Exists(runtime.dataDir, gid) {
			continue
		}
		if _, _, err := runtime.AddLocalGroup(ctx, gid); err != nil {
			switch {
			case errors.Is(err, errLocalGroupNotMember), errors.Is(err, errLocalGroupIdentityMismatch):
				if strict {
					return exitNotMember, fmt.Errorf("group %s: %w", gid.String(), err)
				}
				slog.Warn("skipping group that does not match local identity",
					slog.String("group_id", gid.String()),
					slog.String("err", err.Error()))
			default:
				return exitTransport, fmt.Errorf("start group %s: %w", gid.String(), err)
			}
		}
	}
	return exitOK, nil
}

// loadJoinedGroups adds every group `serve` would serve by default.
func loadJoinedGroups(ctx context.Context, runtime *groupRuntime) (int, error) {
	groupIDs, err := selectServeGroupIDs(runtime.dataDir, nil, slog.Default())
	if errors.Is(err, errServeNoGroups) {
		return exitOK, nil
	}
	if err != nil {
		return exitTransport, err
	}
	return loadLocalGroups(ctx, runtime, groupIDs, false)
}

// selectServeGroupIDs resolves which groups this daemon will serve, from
// -group if given and from the data root otherwise.
//
// Serveability is membership.Exists: a group needs a checkpoint. A directory
// holding only the pre-checkpoint chain is not serveable until `membership
// upgrade` mints checkpoint 0, so such a group is named as missing (when the
// operator asked for it) or skipped with a warning (when it was found by
// scan), which is better than starting a session that cannot answer anything.
// membership.LegacyExists still admits it to the list: adoption runs in the
// background and the group becomes serveable without a restart.
func selectServeGroupIDs(dataRoot string, selected []string, logger *slog.Logger) ([]entmoot.GroupID, error) {
	declinedDefaultMoot, hasDeclinedDefaultMoot := defaultMootDeclinedGroupID(dataRoot)
	if len(selected) > 0 {
		out := make([]entmoot.GroupID, 0, len(selected))
		seen := make(map[entmoot.GroupID]struct{}, len(selected))
		for _, raw := range selected {
			gid, err := decodeGroupID(raw)
			if err != nil {
				return nil, fmt.Errorf("%w: %v", errServeInvalidGroupID, err)
			}
			if hasDeclinedDefaultMoot && gid == declinedDefaultMoot {
				if logger != nil {
					logger.Warn("skipping declined default moot",
						slog.String("group_id", gid.String()))
				}
				continue
			}
			if _, ok := seen[gid]; ok {
				continue
			}
			if !membership.Exists(dataRoot, gid) && !membership.LegacyExists(dataRoot, gid) {
				return nil, fmt.Errorf("%w: %s", errServeGroupMissing, gid.String())
			}
			seen[gid] = struct{}{}
			out = append(out, gid)
		}
		if len(out) == 0 {
			return nil, errServeNoGroups
		}
		return out, nil
	}

	gids, err := listGroupIDs(dataRoot, logger)
	if err != nil {
		return nil, err
	}
	out := make([]entmoot.GroupID, 0, len(gids))
	for _, gid := range gids {
		if hasDeclinedDefaultMoot && gid == declinedDefaultMoot {
			if logger != nil {
				logger.Warn("skipping declined default moot",
					slog.String("group_id", gid.String()))
			}
			continue
		}
		if !membership.Exists(dataRoot, gid) && !membership.LegacyExists(dataRoot, gid) {
			if logger != nil {
				logger.Warn("skipping group with no membership state",
					slog.String("group_id", gid.String()))
			}
			continue
		}
		out = append(out, gid)
	}
	if len(out) == 0 {
		return nil, errServeNoGroups
	}
	return out, nil
}
