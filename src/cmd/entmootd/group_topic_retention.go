package main

import (
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"strings"
	"time"

	"entmoot/pkg/entmoot/store"
)

// cmdGroupTopicRetention manages this node's topic retention rules for a
// group: topics that keep their messages for less than the group's
// retention, such as presence. Rules are node-local; every node that keeps
// the group's history applies its own, and the daemon picks a change up
// within a minute.
func cmdGroupTopicRetention(gf *globalFlags, args []string) int {
	const usage = "group topic-retention: want list, set or clear (-group ID; set takes 'prefix=duration,...')"
	if len(args) == 0 {
		fmt.Fprintln(os.Stderr, usage)
		return exitInvalidArgument
	}
	op := args[0]
	if op != "list" && op != "set" && op != "clear" {
		fmt.Fprintln(os.Stderr, usage)
		return exitInvalidArgument
	}
	fs := flag.NewFlagSet("group topic-retention "+op, flag.ContinueOnError)
	groupRaw := fs.String("group", "", "group id")
	if err := fs.Parse(args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return exitOK
		}
		return exitInvalidArgument
	}
	gid, ok := parseRequiredPolicyGroup("group topic-retention "+op, *groupRaw)
	if !ok {
		return exitInvalidArgument
	}
	var rules []store.TopicRetention
	switch op {
	case "set":
		if fs.NArg() != 1 {
			fmt.Fprintln(os.Stderr, "group topic-retention set: want one argument, 'prefix=duration,...'")
			return exitInvalidArgument
		}
		parsed, err := parseTopicRetention(fs.Arg(0))
		if err != nil {
			fmt.Fprintf(os.Stderr, "group topic-retention set: %v\n", err)
			return exitInvalidArgument
		}
		rules = parsed
	default:
		if fs.NArg() != 0 {
			fmt.Fprintf(os.Stderr, "group topic-retention %s: unexpected argument %q\n", op, fs.Arg(0))
			return exitInvalidArgument
		}
	}

	s, err := setup(gf)
	if err != nil {
		slog.Error("group topic-retention: setup", slog.String("err", err.Error()))
		return exitTransport
	}
	// The store would create a directory for an unknown group; refuse one
	// this node has not joined instead.
	gids, err := listGroupIDs(s.dataDir, slog.Default())
	if err != nil {
		fmt.Fprintf(os.Stderr, "group topic-retention %s: %v\n", op, err)
		return exitTransport
	}
	if !slices.Contains(gids, gid) {
		fmt.Fprintf(os.Stderr, "group topic-retention %s: group %s not joined\n", op, gid)
		return exitGroupNotFound
	}
	st, err := store.OpenSQLite(s.dataDir)
	if err != nil {
		slog.Error("group topic-retention: open store", slog.String("err", err.Error()))
		return exitTransport
	}
	defer func() { _ = st.Close() }()
	ctx, cancel := withTimeout(30 * time.Second)
	defer cancel()
	if op != "list" {
		// The rules were validated when parsed; what fails here is the store.
		if err := st.SetTopicRetention(ctx, gid, rules); err != nil {
			fmt.Fprintf(os.Stderr, "group topic-retention %s: %v\n", op, err)
			return exitTransport
		}
	}
	current, err := st.TopicRetention(ctx, gid)
	if err != nil {
		slog.Error("group topic-retention: read", slog.String("err", err.Error()))
		return exitTransport
	}
	type rule struct {
		Prefix    string `json:"prefix"`
		Retention string `json:"retention"`
	}
	out := struct {
		GroupID string `json:"group_id"`
		Rules   []rule `json:"rules"`
	}{GroupID: gid.String(), Rules: []rule{}}
	for _, r := range current {
		out.Rules = append(out.Rules, rule{Prefix: r.Prefix, Retention: r.Retention.String()})
	}
	return printJSON(out)
}

// parseTopicRetention parses 'prefix=duration,...', e.g.
// 'world/hello=10m,world/signal/=10m'.
func parseTopicRetention(raw string) ([]store.TopicRetention, error) {
	var rules []store.TopicRetention
	for item := range strings.SplitSeq(raw, ",") {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		prefix, duration, ok := strings.Cut(item, "=")
		if !ok {
			return nil, fmt.Errorf("%q is not prefix=duration", item)
		}
		retention, err := time.ParseDuration(strings.TrimSpace(duration))
		if err != nil {
			return nil, fmt.Errorf("%q: %v", item, err)
		}
		rules = append(rules, store.TopicRetention{Prefix: strings.TrimSpace(prefix), Retention: retention})
	}
	if len(rules) == 0 {
		return nil, errors.New("no rules given (use clear to remove all)")
	}
	return rules, store.ValidateTopicRetention(rules)
}
