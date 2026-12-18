package main

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"entmoot/pkg/entmoot"
	"entmoot/pkg/entmoot/store"

	_ "modernc.org/sqlite"
)

const defaultStoreReplayConcurrency = 8

type storeReplayConfig struct {
	from        string
	group       string
	limit       int
	to          string
	keep        bool
	rate        float64
	concurrency int
	// topicRetention, when set, is applied to the destination group, and the
	// store's clock follows the replayed timestamps (see runStoreReplay).
	topicRetention []store.TopicRetention
}

type storeReplayPhaseMetrics struct {
	WallMS               float64  `json:"wall_ms"`
	CPUUserUS            int64    `json:"cpu_user_us"`
	CPUSysUS             int64    `json:"cpu_sys_us"`
	CPUTotalUS           int64    `json:"cpu_total_us"`
	CPUUSPerMessage      *float64 `json:"cpu_us_per_message"`
	WriteBytes           *int64   `json:"write_bytes"`
	WChar                *int64   `json:"wchar"`
	WriteBytesPerMessage *float64 `json:"write_bytes_per_message"`
	WCharPerMessage      *float64 `json:"wchar_per_message"`
}

type storeReplayFilesBeforeClose struct {
	DBBytes  int64 `json:"db_bytes"`
	WALBytes int64 `json:"wal_bytes"`
	SHMBytes int64 `json:"shm_bytes"`
}

type storeReplayReport struct {
	Source      string  `json:"source"`
	Destination string  `json:"destination"`
	Kept        bool    `json:"kept"`
	GroupID     string  `json:"group_id"`
	Concurrency int     `json:"concurrency"`
	Rate        float64 `json:"rate"`
	Loaded      int     `json:"loaded"`
	Inserted    int     `json:"inserted"`
	Duplicate   int     `json:"duplicate"`
	Failed      int     `json:"failed"`
	FirstError  string  `json:"first_error,omitempty"`
	// Expired counts messages refused because they were already past their
	// topic retention when replayed; TopicPruned counts the ones the
	// per-minute prune deleted. Both stay 0 without -topic-retention.
	Expired              int                         `json:"expired"`
	TopicPruned          int64                       `json:"topic_pruned"`
	FilesBeforeClose     storeReplayFilesBeforeClose `json:"files_before_close"`
	Insert               storeReplayPhaseMetrics     `json:"insert"`
	Total                storeReplayPhaseMetrics     `json:"total"`
	WriteBytesPerMessage *float64                    `json:"write_bytes_per_message"`
	CPUUSPerMessage      *float64                    `json:"cpu_us_per_message"`
	Warning              string                      `json:"warning,omitempty"`
}

type procIOSnapshot struct {
	wchar      int64
	writeBytes int64
}

// replayClock is the store's "now" in a replay under topic rules: the
// timestamp of the oldest message still being stored, else of the last one
// dispatched. A Put is then never judged at a time later than its own
// message, as it was not live, however far the dispatcher has run ahead
// across a quiet stretch.
type replayClock struct {
	mu       sync.Mutex
	inFlight map[int64]int
	latest   int64
}

func (c *replayClock) dispatch(timestamp int64) {
	c.mu.Lock()
	c.inFlight[timestamp]++
	c.latest = timestamp
	c.mu.Unlock()
}

func (c *replayClock) done(timestamp int64) {
	c.mu.Lock()
	if c.inFlight[timestamp]--; c.inFlight[timestamp] == 0 {
		delete(c.inFlight, timestamp)
	}
	c.mu.Unlock()
}

func (c *replayClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	oldest := c.latest
	for timestamp := range c.inFlight {
		oldest = min(oldest, timestamp)
	}
	return time.UnixMilli(oldest)
}

type resourceSnapshot struct {
	wall   time.Time
	userUS int64
	sysUS  int64
	procIO *procIOSnapshot
}

func cmdStoreReplay(args []string) int {
	return cmdStoreReplayWithIO(args, os.Stdout, os.Stderr)
}

func cmdStoreReplayWithIO(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("store-replay", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var cfg storeReplayConfig
	fs.StringVar(&cfg.from, "from", "", "existing group messages.sqlite file or entmoot data root (opened read-only)")
	fs.StringVar(&cfg.group, "group", "", "base64 group id (required when -from holds multiple groups)")
	fs.IntVar(&cfg.limit, "n", 0, "maximum number of messages to replay (0 = all)")
	fs.StringVar(&cfg.to, "to", "", "fresh destination data root (must not exist or be empty; default: temp dir)")
	fs.BoolVar(&cfg.keep, "keep", false, "keep the default temporary destination directory after replay")
	fs.Float64Var(&cfg.rate, "rate", 0, "messages per second paced with a ticker (0 = as fast as possible)")
	fs.IntVar(&cfg.concurrency, "concurrency", defaultStoreReplayConcurrency, "number of goroutines calling Put")
	topicRetention := fs.String("topic-retention", "", "topic retention rules 'prefix=duration,...' for the destination group; the store's clock then\nfollows the replayed timestamps, and expired messages are pruned every replayed minute, as the daemon does")
	fs.Usage = func() {
		fmt.Fprintln(stderr, "Usage: entmootd store-replay -from PATH [-group ID] [-n N] [-to DIR] [-keep] [-rate R] [-concurrency C] [-topic-retention RULES]")
		fs.PrintDefaults()
	}

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return exitOK
		}
		return exitInvalidArgument
	}
	if fs.NArg() != 0 {
		fmt.Fprintln(stderr, "store-replay: unexpected positional arguments")
		return exitInvalidArgument
	}
	if strings.TrimSpace(cfg.from) == "" {
		fmt.Fprintln(stderr, "store-replay: -from is required")
		return exitInvalidArgument
	}
	if cfg.limit < 0 {
		fmt.Fprintln(stderr, "store-replay: -n must be non-negative")
		return exitInvalidArgument
	}
	if cfg.concurrency <= 0 {
		fmt.Fprintln(stderr, "store-replay: -concurrency must be positive")
		return exitInvalidArgument
	}
	if math.IsNaN(cfg.rate) || math.IsInf(cfg.rate, 0) || cfg.rate < 0 {
		fmt.Fprintln(stderr, "store-replay: -rate must be a non-negative finite number")
		return exitInvalidArgument
	}
	if *topicRetention != "" {
		rules, err := parseTopicRetention(*topicRetention)
		if err != nil {
			fmt.Fprintf(stderr, "store-replay: -topic-retention: %v\n", err)
			return exitInvalidArgument
		}
		cfg.topicRetention = rules
	}

	report, err := runStoreReplay(context.Background(), cfg, stderr)
	if err != nil {
		fmt.Fprintf(stderr, "store-replay: %v\n", err)
		var argErr storeReplayArgError
		if errors.As(err, &argErr) {
			return exitInvalidArgument
		}
		return exitTransport
	}

	enc := json.NewEncoder(stdout)
	if err := enc.Encode(report); err != nil {
		fmt.Fprintf(stderr, "store-replay: encode json: %v\n", err)
		return exitTransport
	}
	if report.Failed > 0 {
		return exitTransport
	}
	return exitOK
}

type storeReplayArgError struct {
	err error
}

func (e storeReplayArgError) Error() string { return e.err.Error() }
func (e storeReplayArgError) Unwrap() error { return e.err }

func argError(format string, args ...any) error {
	return storeReplayArgError{err: fmt.Errorf(format, args...)}
}

func runStoreReplay(ctx context.Context, cfg storeReplayConfig, stderr io.Writer) (storeReplayReport, error) {
	fromPath, err := expandHome(strings.TrimSpace(cfg.from))
	if err != nil {
		return storeReplayReport{}, argError("expand -from: %w", err)
	}
	fromPath, err = filepath.Abs(fromPath)
	if err != nil {
		return storeReplayReport{}, argError("resolve -from %q: %w", cfg.from, err)
	}

	var requestedGroup *entmoot.GroupID
	if strings.TrimSpace(cfg.group) != "" {
		gid, err := decodeReplayGroupID(cfg.group)
		if err != nil {
			return storeReplayReport{}, argError("invalid -group: %w", err)
		}
		requestedGroup = &gid
	}

	srcDBPath, err := resolveReplaySourceDB(fromPath, requestedGroup)
	if err != nil {
		return storeReplayReport{}, err
	}

	destDir, cleanupDest, kept, err := prepareReplayDestDir(cfg.to, cfg.keep)
	if err != nil {
		return storeReplayReport{}, err
	}
	if cleanupDest {
		defer func() { _ = os.RemoveAll(destDir) }()
	}

	messages, selectedGroup, err := loadReplayMessages(ctx, srcDBPath, requestedGroup, cfg.limit)
	if err != nil {
		return storeReplayReport{}, err
	}

	if stderr != nil {
		fmt.Fprintf(stderr, "store-replay: loaded %d messages from %s (group %s); replaying with concurrency=%d rate=%g\n",
			len(messages), srcDBPath, selectedGroup.String(), cfg.concurrency, cfg.rate)
	}

	destStore, err := store.OpenSQLite(destDir)
	if err != nil {
		return storeReplayReport{}, fmt.Errorf("open destination store %q: %w", destDir, err)
	}
	// With topic retention the replay re-lives the recorded traffic: a
	// message counts as fresh when it arrives, as it did live, and expires as
	// replay time moves on. Messages go in timestamp order: in arrival order
	// one future-dated message would move the clock ahead of everything after
	// it.
	var clock replayClock
	pruneTopics := len(cfg.topicRetention) > 0 && selectedGroup != (entmoot.GroupID{})
	if pruneTopics {
		slices.SortStableFunc(messages, func(a, b entmoot.Message) int { return cmp.Compare(a.Timestamp, b.Timestamp) })
		clock.inFlight = make(map[int64]int)
		destStore.SetClock(clock.now)
		if err := destStore.SetTopicRetention(ctx, selectedGroup, cfg.topicRetention); err != nil {
			_ = destStore.Close()
			return storeReplayReport{}, argError("-topic-retention: %w", err)
		}
	}

	startSnap, err := takeResourceSnapshot()
	if err != nil {
		_ = destStore.Close()
		return storeReplayReport{}, fmt.Errorf("read initial rusage: %w", err)
	}

	var insertedCount atomic.Int64
	var duplicateCount atomic.Int64
	var failedCount atomic.Int64
	var expiredCount atomic.Int64
	var topicPruned int64
	var nextPruneMS int64
	var errMu sync.Mutex
	var firstErr string

	jobs := make(chan entmoot.Message)
	var wg sync.WaitGroup
	for range cfg.concurrency {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for msg := range jobs {
				inserted, putErr := destStore.Put(ctx, msg.GroupID, msg)
				if pruneTopics {
					clock.done(msg.Timestamp)
				}
				if pruneTopics && errors.Is(putErr, store.ErrPruned) {
					expiredCount.Add(1)
					continue
				}
				if putErr != nil {
					failedCount.Add(1)
					errMu.Lock()
					if firstErr == "" {
						firstErr = putErr.Error()
					}
					errMu.Unlock()
					continue
				}
				if inserted {
					insertedCount.Add(1)
				} else {
					duplicateCount.Add(1)
				}
			}
		}()
	}

	var ticker *time.Ticker
	if cfg.rate > 0 {
		interval := time.Duration(float64(time.Second) / cfg.rate)
		if interval <= 0 {
			interval = time.Nanosecond
		}
		ticker = time.NewTicker(interval)
		defer ticker.Stop()
	}

	lastProgress := time.Now()
	for i, msg := range messages {
		if ticker != nil && i > 0 {
			select {
			case <-ctx.Done():
				close(jobs)
				wg.Wait()
				_ = destStore.Close()
				return storeReplayReport{}, ctx.Err()
			case <-ticker.C:
			}
		}
		if pruneTopics {
			clock.dispatch(msg.Timestamp)
			if now := msg.Timestamp; now >= nextPruneMS {
				// Runs beside the Puts in flight, like the daemon's minute
				// tick, so its cost lands in the measured phase.
				pruned, err := destStore.PruneTopicRetention(ctx, selectedGroup, time.UnixMilli(now))
				if err != nil {
					close(jobs)
					wg.Wait()
					_ = destStore.Close()
					return storeReplayReport{}, fmt.Errorf("topic retention prune: %w", err)
				}
				topicPruned += pruned
				nextPruneMS = now + time.Minute.Milliseconds()
			}
		}
		select {
		case <-ctx.Done():
			close(jobs)
			wg.Wait()
			_ = destStore.Close()
			return storeReplayReport{}, ctx.Err()
		case jobs <- msg:
		}
		if stderr != nil && time.Since(lastProgress) >= 2*time.Second {
			done := insertedCount.Load() + duplicateCount.Load() + failedCount.Load()
			fmt.Fprintf(stderr, "store-replay: progress %d/%d (inserted=%d duplicate=%d failed=%d)\n",
				done, len(messages), insertedCount.Load(), duplicateCount.Load(), failedCount.Load())
			lastProgress = time.Now()
		}
	}
	close(jobs)
	wg.Wait()

	afterInsertSnap, err := takeResourceSnapshot()
	if err != nil {
		_ = destStore.Close()
		return storeReplayReport{}, fmt.Errorf("read post-insert rusage: %w", err)
	}

	var filesBeforeClose storeReplayFilesBeforeClose
	if selectedGroup != (entmoot.GroupID{}) {
		destDBPath := filepath.Join(destDir, "groups", selectedGroup.DirName(), "messages.sqlite")
		filesBeforeClose = statSQLiteFiles(destDBPath)
	}

	if err := destStore.Close(); err != nil {
		return storeReplayReport{}, fmt.Errorf("close destination store: %w", err)
	}

	afterCloseSnap, err := takeResourceSnapshot()
	if err != nil {
		return storeReplayReport{}, fmt.Errorf("read post-close rusage: %w", err)
	}

	inserted := int(insertedCount.Load())
	duplicate := int(duplicateCount.Load())
	failed := int(failedCount.Load())

	insertMetrics := computePhaseMetrics(startSnap, afterInsertSnap, inserted)
	totalMetrics := computePhaseMetrics(startSnap, afterCloseSnap, inserted)
	var warning string
	if onTmpfs(destDir) {
		// tmpfs writes never count in write_bytes: report them as unknown
		// rather than as a cost of zero (#300).
		for _, m := range []*storeReplayPhaseMetrics{&insertMetrics, &totalMetrics} {
			m.WriteBytes, m.WriteBytesPerMessage = nil, nil
		}
		warning = "destination is on tmpfs: write_bytes is not measured and fsync timing is not a disk's; pass -to on a disk"
		if stderr != nil {
			fmt.Fprintf(stderr, "store-replay: warning: %s\n", warning)
		}
	}

	groupStr := ""
	if selectedGroup != (entmoot.GroupID{}) {
		groupStr = selectedGroup.String()
	}

	if stderr != nil {
		fmt.Fprintf(stderr, "store-replay: done inserted=%d duplicate=%d failed=%d insert_wall_ms=%.2f total_wall_ms=%.2f\n",
			inserted, duplicate, failed, insertMetrics.WallMS, totalMetrics.WallMS)
	}

	return storeReplayReport{
		Source:               srcDBPath,
		Destination:          destDir,
		Kept:                 kept,
		GroupID:              groupStr,
		Concurrency:          cfg.concurrency,
		Rate:                 cfg.rate,
		Loaded:               len(messages),
		Inserted:             inserted,
		Duplicate:            duplicate,
		Failed:               failed,
		FirstError:           firstErr,
		Expired:              int(expiredCount.Load()),
		TopicPruned:          topicPruned,
		FilesBeforeClose:     filesBeforeClose,
		Insert:               insertMetrics,
		Total:                totalMetrics,
		WriteBytesPerMessage: totalMetrics.WriteBytesPerMessage,
		Warning:              warning,
		CPUUSPerMessage:      totalMetrics.CPUUSPerMessage,
	}, nil
}

// decodeReplayGroupID accepts standard base64 (with or without padding) as well
// as base64url directory names used under <root>/groups/<dir>.
func decodeReplayGroupID(s string) (entmoot.GroupID, error) {
	if gid, err := decodeGroupID(s); err == nil {
		return gid, nil
	}
	raw, err := base64.RawURLEncoding.DecodeString(strings.TrimSpace(s))
	if err != nil || len(raw) != len(entmoot.GroupID{}) {
		return entmoot.GroupID{}, fmt.Errorf("invalid base64 group id %q", s)
	}
	var gid entmoot.GroupID
	copy(gid[:], raw)
	return gid, nil
}

func resolveReplaySourceDB(fromPath string, requestedGroup *entmoot.GroupID) (string, error) {
	info, err := os.Stat(fromPath)
	if err != nil {
		return "", argError("stat -from %q: %w", fromPath, err)
	}
	if !info.IsDir() {
		return fromPath, nil
	}

	directDB := filepath.Join(fromPath, "messages.sqlite")
	if dbInfo, err := os.Stat(directDB); err == nil && !dbInfo.IsDir() {
		return directDB, nil
	}

	groupsRoot := filepath.Join(fromPath, "groups")
	entries, err := os.ReadDir(groupsRoot)
	if err != nil {
		return "", argError("read groups dir %q: %w", groupsRoot, err)
	}

	if requestedGroup != nil {
		dbPath := filepath.Join(groupsRoot, requestedGroup.DirName(), "messages.sqlite")
		dbInfo, err := os.Stat(dbPath)
		if err != nil || dbInfo.IsDir() {
			return "", argError("group %s not found under %q", requestedGroup.String(), groupsRoot)
		}
		return dbPath, nil
	}

	var found []string
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		raw, err := base64.RawURLEncoding.DecodeString(entry.Name())
		if err != nil || len(raw) != len(entmoot.GroupID{}) {
			continue
		}
		dbPath := filepath.Join(groupsRoot, entry.Name(), "messages.sqlite")
		if dbInfo, err := os.Stat(dbPath); err == nil && !dbInfo.IsDir() {
			found = append(found, dbPath)
		}
	}

	switch len(found) {
	case 0:
		return "", argError("no group messages.sqlite found under %q", groupsRoot)
	case 1:
		return found[0], nil
	default:
		return "", argError("source %q holds %d groups; pass -group to select one", fromPath, len(found))
	}
}

func prepareReplayDestDir(to string, keep bool) (destDir string, cleanup bool, kept bool, err error) {
	to = strings.TrimSpace(to)
	if to == "" {
		dir, err := os.MkdirTemp("", "entmoot-store-replay-*")
		if err != nil {
			return "", false, false, fmt.Errorf("create temp dir: %w", err)
		}
		return dir, !keep, keep, nil
	}

	expanded, err := expandHome(to)
	if err != nil {
		return "", false, false, argError("expand -to: %w", err)
	}
	absTo, err := filepath.Abs(expanded)
	if err != nil {
		return "", false, false, argError("resolve -to %q: %w", to, err)
	}

	info, err := os.Stat(absTo)
	if err == nil {
		if !info.IsDir() {
			return "", false, false, argError("-to %q exists and is not a directory", absTo)
		}
		entries, readErr := os.ReadDir(absTo)
		if readErr != nil {
			return "", false, false, argError("read -to %q: %w", absTo, readErr)
		}
		if len(entries) > 0 {
			return "", false, false, argError("-to %q must be empty or not exist", absTo)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", false, false, argError("stat -to %q: %w", absTo, err)
	}

	return absTo, false, true, nil
}

// openReadOnlySQLite opens the source database without changing its
// directory. closeDB closes it and removes any copy it read instead.
func openReadOnlySQLite(dbPath string) (db *sql.DB, closeDB func(), err error) {
	q := url.Values{}
	q.Set("mode", "ro")
	q.Add("_pragma", "query_only(ON)")
	removeCopy := func() {}
	walInfo, err := os.Stat(dbPath + "-wal")
	switch {
	case errors.Is(err, os.ErrNotExist) || (err == nil && walInfo.Size() == 0):
		// No WAL to read: immutable keeps SQLite from creating a -shm file.
		q.Set("immutable", "1")
	case err != nil:
		return nil, nil, fmt.Errorf("stat source WAL: %w", err)
	default:
		// Reading a WAL needs its -shm index, which SQLite creates beside the
		// database even read-only (readonly_shm refuses to open without one).
		// A live daemon has one already; without it, read a copy (#299).
		if _, err := os.Stat(dbPath + "-shm"); errors.Is(err, os.ErrNotExist) {
			dir, err := os.MkdirTemp("", "entmoot-store-replay-source-*")
			if err != nil {
				return nil, nil, fmt.Errorf("create source copy dir: %w", err)
			}
			removeCopy = func() { _ = os.RemoveAll(dir) }
			copied := filepath.Join(dir, filepath.Base(dbPath))
			for _, suffix := range []string{"", "-wal"} {
				if err := copyReplaySourceFile(dbPath+suffix, copied+suffix); err != nil {
					removeCopy()
					return nil, nil, err
				}
			}
			dbPath = copied
		} else if err != nil {
			return nil, nil, fmt.Errorf("stat source -shm: %w", err)
		}
	}
	dsn := (&url.URL{
		Scheme:   "file",
		Path:     filepath.ToSlash(dbPath),
		RawQuery: q.Encode(),
	}).String()

	db, err = sql.Open("sqlite", dsn)
	if err != nil {
		removeCopy()
		return nil, nil, fmt.Errorf("open source sqlite %q: %w", dbPath, err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	if err := db.Ping(); err != nil {
		_ = db.Close()
		removeCopy()
		return nil, nil, fmt.Errorf("ping source sqlite %q: %w", dbPath, err)
	}
	return db, func() { _ = db.Close(); removeCopy() }, nil
}

func copyReplaySourceFile(from, to string) error {
	src, err := os.Open(from)
	if err != nil {
		return fmt.Errorf("copy source: %w", err)
	}
	defer func() { _ = src.Close() }()
	dst, err := os.OpenFile(to, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return fmt.Errorf("copy source: %w", err)
	}
	if _, err := io.Copy(dst, src); err != nil {
		_ = dst.Close()
		return fmt.Errorf("copy source %s: %w", from, err)
	}
	return dst.Close()
}

func loadReplayMessages(ctx context.Context, srcDBPath string, requestedGroup *entmoot.GroupID, limit int) ([]entmoot.Message, entmoot.GroupID, error) {
	db, closeDB, err := openReadOnlySQLite(srcDBPath)
	if err != nil {
		return nil, entmoot.GroupID{}, err
	}
	defer closeDB()

	distinctGroups, err := readDistinctGroups(ctx, db)
	if err != nil {
		return nil, entmoot.GroupID{}, err
	}

	var selectedGroup entmoot.GroupID
	if requestedGroup != nil {
		selectedGroup = *requestedGroup
	} else {
		switch len(distinctGroups) {
		case 0:
			// Empty messages table; nothing to replay.
		case 1:
			selectedGroup = distinctGroups[0]
		default:
			return nil, entmoot.GroupID{}, argError("source database %q holds %d groups; pass -group to select one", srcDBPath, len(distinctGroups))
		}
	}

	var (
		query string
		qargs []any
	)
	if requestedGroup != nil {
		query = "SELECT canonical_bytes FROM messages WHERE group_id = ? ORDER BY rowid"
		qargs = append(qargs, requestedGroup[:])
	} else {
		query = "SELECT canonical_bytes FROM messages ORDER BY rowid"
	}
	if limit > 0 {
		query += " LIMIT ?"
		qargs = append(qargs, limit)
	}

	rows, err := db.QueryContext(ctx, query, qargs...)
	if err != nil {
		return nil, entmoot.GroupID{}, fmt.Errorf("query source messages: %w", err)
	}
	defer rows.Close()

	var messages []entmoot.Message
	for rows.Next() {
		var canonBytes []byte
		if err := rows.Scan(&canonBytes); err != nil {
			return nil, entmoot.GroupID{}, fmt.Errorf("scan source message: %w", err)
		}
		msg, err := store.DecodeMessage(canonBytes)
		if err != nil {
			return nil, entmoot.GroupID{}, fmt.Errorf("decode source message: %w", err)
		}
		messages = append(messages, msg)
	}
	if err := rows.Err(); err != nil {
		return nil, entmoot.GroupID{}, fmt.Errorf("iterate source messages: %w", err)
	}
	if selectedGroup == (entmoot.GroupID{}) && len(messages) > 0 {
		selectedGroup = messages[0].GroupID
	}
	return messages, selectedGroup, nil
}

func readDistinctGroups(ctx context.Context, db *sql.DB) ([]entmoot.GroupID, error) {
	rows, err := db.QueryContext(ctx, "SELECT DISTINCT group_id FROM messages")
	if err != nil {
		return nil, fmt.Errorf("query distinct groups: %w", err)
	}
	defer rows.Close()

	var out []entmoot.GroupID
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			return nil, fmt.Errorf("scan group_id: %w", err)
		}
		if len(raw) != len(entmoot.GroupID{}) {
			return nil, fmt.Errorf("unexpected group_id length %d", len(raw))
		}
		var gid entmoot.GroupID
		copy(gid[:], raw)
		out = append(out, gid)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate distinct groups: %w", err)
	}
	return out, nil
}

func takeResourceSnapshot() (resourceSnapshot, error) {
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		return resourceSnapshot{}, err
	}
	return resourceSnapshot{
		wall:   time.Now(),
		userUS: int64(ru.Utime.Sec)*1_000_000 + int64(ru.Utime.Usec),
		sysUS:  int64(ru.Stime.Sec)*1_000_000 + int64(ru.Stime.Usec),
		procIO: readProcSelfIO(),
	}, nil
}

func readProcSelfIO() *procIOSnapshot {
	if runtime.GOOS != "linux" {
		return nil
	}
	raw, err := os.ReadFile("/proc/self/io")
	if err != nil {
		return nil
	}
	var snap procIOSnapshot
	var gotWChar, gotWriteBytes bool
	for line := range strings.SplitSeq(string(raw), "\n") {
		key, val, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		key = strings.TrimSpace(key)
		val = strings.TrimSpace(val)
		switch key {
		case "wchar":
			if n, err := strconv.ParseInt(val, 10, 64); err == nil {
				snap.wchar = n
				gotWChar = true
			}
		case "write_bytes":
			if n, err := strconv.ParseInt(val, 10, 64); err == nil {
				snap.writeBytes = n
				gotWriteBytes = true
			}
		}
	}
	if !gotWChar || !gotWriteBytes {
		return nil
	}
	return &snap
}

func computePhaseMetrics(start, end resourceSnapshot, inserted int) storeReplayPhaseMetrics {
	wallMS := float64(end.wall.Sub(start.wall).Nanoseconds()) / 1e6
	userUS := end.userUS - start.userUS
	sysUS := end.sysUS - start.sysUS
	totalUS := userUS + sysUS

	m := storeReplayPhaseMetrics{
		WallMS:     wallMS,
		CPUUserUS:  userUS,
		CPUSysUS:   sysUS,
		CPUTotalUS: totalUS,
	}
	if inserted > 0 {
		m.CPUUSPerMessage = new(float64(totalUS) / float64(inserted))
	}
	if start.procIO != nil && end.procIO != nil {
		writeBytes := end.procIO.writeBytes - start.procIO.writeBytes
		wchar := end.procIO.wchar - start.procIO.wchar
		m.WriteBytes = new(writeBytes)
		m.WChar = new(wchar)
		if inserted > 0 {
			m.WriteBytesPerMessage = new(float64(writeBytes) / float64(inserted))
			m.WCharPerMessage = new(float64(wchar) / float64(inserted))
		}
	}
	return m
}

func statSQLiteFiles(dbPath string) storeReplayFilesBeforeClose {
	return storeReplayFilesBeforeClose{
		DBBytes:  fileSizeOrZero(dbPath),
		WALBytes: fileSizeOrZero(dbPath + "-wal"),
		SHMBytes: fileSizeOrZero(dbPath + "-shm"),
	}
}

func fileSizeOrZero(path string) int64 {
	info, err := os.Stat(path)
	if err != nil || info.IsDir() {
		return 0
	}
	return info.Size()
}
