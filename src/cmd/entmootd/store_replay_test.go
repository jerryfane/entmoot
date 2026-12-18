package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"entmoot/pkg/entmoot"
	"entmoot/pkg/entmoot/signing"
	"entmoot/pkg/entmoot/store"
)

func seedReplayStore(t *testing.T, root string, gid entmoot.GroupID, count int, stepMS int64) []entmoot.MessageID {
	t.Helper()
	ctx := context.Background()
	identity, authorInfo := mustDaemonIdentity(t)
	signer, err := signing.NewLocalSigner(authorInfo, identity)
	if err != nil {
		t.Fatalf("NewLocalSigner: %v", err)
	}
	s, err := store.OpenSQLite(root)
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	defer func() {
		if err := s.Close(); err != nil {
			t.Fatalf("close source store: %v", err)
		}
	}()

	ids := make([]entmoot.MessageID, 0, count)
	const baseTS int64 = 1_700_000_000_000
	for i := range count {
		msg, err := signing.SignMessage(ctx, signer, entmoot.Message{
			Version:   2,
			GroupID:   gid,
			Author:    authorInfo,
			Timestamp: baseTS + int64(i)*stepMS,
			Topics:    []string{"game/moves", fmt.Sprintf("turn/%d", i%3)},
			Content:   []byte(fmt.Sprintf("move-%03d", i)),
		})
		if err != nil {
			t.Fatalf("SignMessage %d: %v", i, err)
		}
		inserted, err := s.Put(ctx, gid, msg)
		if err != nil {
			t.Fatalf("Put %d: %v", i, err)
		}
		if !inserted {
			t.Fatalf("Put %d returned inserted=false", i)
		}
		ids = append(ids, msg.ID)
	}
	return ids
}

func sha256File(t *testing.T, path string) [32]byte {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return sha256.Sum256(raw)
}

func randomGroupID(t *testing.T) entmoot.GroupID {
	t.Helper()
	var gid entmoot.GroupID
	if _, err := rand.Read(gid[:]); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}
	return gid
}

func TestStoreReplayRoundTripAndReadOnlySource(t *testing.T) {
	ctx := context.Background()
	srcRoot := t.TempDir()
	gid := randomGroupID(t)
	const msgCount = 24
	wantIDs := seedReplayStore(t, srcRoot, gid, msgCount, 1000)

	srcDBPath := filepath.Join(srcRoot, "groups", gid.DirName(), "messages.sqlite")
	srcDir := filepath.Dir(srcDBPath)
	hashBefore := sha256File(t, srcDBPath)
	entriesBefore, err := os.ReadDir(srcDir)
	if err != nil {
		t.Fatalf("ReadDir source before: %v", err)
	}

	destRoot := filepath.Join(t.TempDir(), "replayed")
	var stdout, stderr bytes.Buffer
	code := cmdStoreReplayWithIO([]string{
		"-from", srcDBPath,
		"-to", destRoot,
		"-concurrency", "4",
	}, &stdout, &stderr)
	if code != exitOK {
		t.Fatalf("cmdStoreReplay exit = %d, want %d; stderr=%s", code, exitOK, stderr.String())
	}

	var report storeReplayReport
	if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
		t.Fatalf("unmarshal stdout JSON %q: %v", stdout.String(), err)
	}
	if report.Loaded != msgCount {
		t.Fatalf("report.Loaded = %d, want %d", report.Loaded, msgCount)
	}
	if report.Inserted != msgCount {
		t.Fatalf("report.Inserted = %d, want %d", report.Inserted, msgCount)
	}
	if report.Duplicate != 0 || report.Failed != 0 {
		t.Fatalf("unexpected duplicate=%d failed=%d first_error=%q", report.Duplicate, report.Failed, report.FirstError)
	}
	if report.GroupID != gid.String() {
		t.Fatalf("report.GroupID = %q, want %q", report.GroupID, gid.String())
	}
	if report.CPUUSPerMessage == nil {
		t.Fatal("report.CPUUSPerMessage is nil, want non-nil")
	}
	if runtime.GOOS == "linux" && !onTmpfs(destRoot) {
		if report.Total.WriteBytes == nil || report.Total.WChar == nil || report.WriteBytesPerMessage == nil {
			t.Fatalf("expected Linux /proc/self/io fields to be populated: %+v", report.Total)
		}
	}
	if report.FilesBeforeClose.DBBytes <= 0 {
		t.Fatalf("FilesBeforeClose.DBBytes = %d, want > 0", report.FilesBeforeClose.DBBytes)
	}

	// Source file bytes must be completely unchanged and no sidecar files created.
	hashAfter := sha256File(t, srcDBPath)
	if hashAfter != hashBefore {
		t.Fatalf("source messages.sqlite hash changed: before=%x after=%x", hashBefore, hashAfter)
	}
	entriesAfter, err := os.ReadDir(srcDir)
	if err != nil {
		t.Fatalf("ReadDir source after: %v", err)
	}
	if len(entriesAfter) != len(entriesBefore) {
		t.Fatalf("source directory entry count changed: before=%d after=%d", len(entriesBefore), len(entriesAfter))
	}

	// Destination store must contain every replayed message with the exact same IDs.
	destStore, err := store.OpenSQLite(destRoot)
	if err != nil {
		t.Fatalf("OpenSQLite dest: %v", err)
	}
	defer func() { _ = destStore.Close() }()

	for _, id := range wantIDs {
		got, err := destStore.Get(ctx, gid, id)
		if err != nil {
			t.Fatalf("dest.Get(%s): %v", id, err)
		}
		if got.ID != id {
			t.Fatalf("dest message ID = %s, want %s", got.ID, id)
		}
	}
}

func TestStoreReplayRefusesNonEmptyDestination(t *testing.T) {
	srcRoot := t.TempDir()
	gid := randomGroupID(t)
	seedReplayStore(t, srcRoot, gid, 3, 1000)

	nonEmptyDest := t.TempDir()
	if err := os.WriteFile(filepath.Join(nonEmptyDest, "marker"), []byte("occupied"), 0o600); err != nil {
		t.Fatalf("write marker: %v", err)
	}

	var stdout, stderr bytes.Buffer
	code := cmdStoreReplayWithIO([]string{
		"-from", srcRoot,
		"-to", nonEmptyDest,
	}, &stdout, &stderr)
	if code != exitInvalidArgument {
		t.Fatalf("exit code = %d, want %d; stderr=%s", code, exitInvalidArgument, stderr.String())
	}
	if stdout.Len() != 0 {
		t.Fatalf("expected empty stdout on error, got %q", stdout.String())
	}
	if !strings.Contains(stderr.String(), "must be empty or not exist") {
		t.Fatalf("stderr = %q, want non-empty destination error", stderr.String())
	}
}

func TestStoreReplayMultiGroupAmbiguityAndLimit(t *testing.T) {
	srcRoot := t.TempDir()
	gidA := randomGroupID(t)
	gidB := randomGroupID(t)
	seedReplayStore(t, srcRoot, gidA, 6, 1000)
	seedReplayStore(t, srcRoot, gidB, 5, 1000)

	// Without -group, a data root holding multiple groups must be refused clearly.
	var stdout, stderr bytes.Buffer
	code := cmdStoreReplayWithIO([]string{"-from", srcRoot}, &stdout, &stderr)
	if code != exitInvalidArgument {
		t.Fatalf("ambiguous source exit = %d, want %d; stderr=%s", code, exitInvalidArgument, stderr.String())
	}
	if !strings.Contains(stderr.String(), "pass -group") {
		t.Fatalf("stderr = %q, want ambiguity hint mentioning -group", stderr.String())
	}

	// With -group and -n, replay succeeds, respects -n, and cleans up default temp dir.
	stdout.Reset()
	stderr.Reset()
	code = cmdStoreReplayWithIO([]string{
		"-from", srcRoot,
		"-group", gidA.String(),
		"-n", "4",
	}, &stdout, &stderr)
	if code != exitOK {
		t.Fatalf("replay with -group exit = %d, want %d; stderr=%s", code, exitOK, stderr.String())
	}
	var report storeReplayReport
	if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
		t.Fatalf("unmarshal json: %v", err)
	}
	if report.Loaded != 4 || report.Inserted != 4 {
		t.Fatalf("loaded=%d inserted=%d, want 4/4", report.Loaded, report.Inserted)
	}
	if report.Kept {
		t.Fatal("report.Kept = true, want false for default temp dir")
	}
	if _, err := os.Stat(report.Destination); !os.IsNotExist(err) {
		t.Fatalf("default temp destination %q still exists (err=%v)", report.Destination, err)
	}
}

// With -topic-retention the replay re-lives the recorded traffic: each
// message is fresh when it arrives, and the minute prune deletes what has
// expired by replay time, as the daemon would have.
func TestStoreReplayTopicRetentionFollowsReplayTime(t *testing.T) {
	ctx := context.Background()
	srcRoot := t.TempDir()
	gid := randomGroupID(t)
	// 24 messages 10s apart: 230s of traffic.
	ids := seedReplayStore(t, srcRoot, gid, 24, 10_000)

	destRoot := filepath.Join(t.TempDir(), "replayed")
	var stdout, stderr bytes.Buffer
	code := cmdStoreReplayWithIO([]string{
		"-from", srcRoot,
		"-to", destRoot,
		"-concurrency", "1",
		"-topic-retention", "game/=1m,turn/=1m",
	}, &stdout, &stderr)
	if code != exitOK {
		t.Fatalf("exit = %d; stderr=%s", code, stderr.String())
	}
	var report storeReplayReport
	if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
		t.Fatalf("unmarshal %q: %v", stdout.String(), err)
	}
	// Prunes run at replay times 0s, 60s, 120s and 180s; the last deletes
	// everything older than 120s, the first 12 messages.
	if report.Inserted != 24 || report.Expired != 0 || report.TopicPruned != 12 {
		t.Fatalf("inserted=%d expired=%d topic_pruned=%d, want 24, 0, 12", report.Inserted, report.Expired, report.TopicPruned)
	}
	dest, err := store.OpenSQLite(destRoot)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = dest.Close() }()
	for i, id := range ids {
		has, err := dest.Has(ctx, gid, id)
		if err != nil {
			t.Fatal(err)
		}
		if has != (i >= 12) {
			t.Fatalf("message %d present=%t", i, has)
		}
	}
}

// A source copied off a live node has a non-empty WAL and no -shm. Reading
// that WAL in place would create a -shm beside it; replay reads a copy and
// leaves the source directory as it was (#299).
func TestStoreReplayLeavesASourceWithAWALAndNoSHMUntouched(t *testing.T) {
	live := t.TempDir()
	gid := randomGroupID(t)
	ids := seedReplayStore(t, live, gid, 5, 1000)
	liveDB := filepath.Join(live, "groups", gid.DirName(), "messages.sqlite")

	// Keep a writer open with checkpoints off, so the copy carries a WAL.
	writer, err := sql.Open("sqlite", liveDB)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = writer.Close() }()
	writer.SetMaxOpenConns(1)
	for _, stmt := range []string{"PRAGMA journal_mode=WAL", "PRAGMA wal_autocheckpoint=0", "CREATE TABLE replay_probe(x)", "INSERT INTO replay_probe VALUES (1)"} {
		if _, err := writer.Exec(stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	srcDir := filepath.Join(t.TempDir(), "groups", gid.DirName())
	if err := os.MkdirAll(srcDir, 0o700); err != nil {
		t.Fatal(err)
	}
	srcDB := filepath.Join(srcDir, "messages.sqlite")
	for _, suffix := range []string{"", "-wal"} {
		raw, err := os.ReadFile(liveDB + suffix)
		if err != nil {
			t.Fatal(err)
		}
		if len(raw) == 0 {
			t.Fatalf("live %q is empty", suffix)
		}
		if err := os.WriteFile(srcDB+suffix, raw, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	listDir := func() string {
		entries, err := os.ReadDir(srcDir)
		if err != nil {
			t.Fatal(err)
		}
		var names []string
		for _, entry := range entries {
			names = append(names, entry.Name())
		}
		return strings.Join(names, ",")
	}
	before := listDir()

	var stdout, stderr bytes.Buffer
	code := cmdStoreReplayWithIO([]string{"-from", srcDB, "-to", filepath.Join(t.TempDir(), "out")}, &stdout, &stderr)
	if code != exitOK {
		t.Fatalf("exit = %d; stderr=%s", code, stderr.String())
	}
	var report storeReplayReport
	if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
		t.Fatal(err)
	}
	if report.Inserted != len(ids) {
		t.Fatalf("inserted %d, want %d", report.Inserted, len(ids))
	}
	if after := listDir(); after != before {
		t.Fatalf("source directory went from [%s] to [%s]", before, after)
	}
}

// tmpfs writes never show in write_bytes, so a replay onto tmpfs reports
// the write cost as unknown, not zero (#300).
func TestStoreReplayOntoTmpfsDoesNotReportZeroWrites(t *testing.T) {
	if !onTmpfs("/dev/shm") {
		t.Skip("no tmpfs at /dev/shm")
	}
	srcRoot := t.TempDir()
	seedReplayStore(t, srcRoot, randomGroupID(t), 5, 1000)
	dest, err := os.MkdirTemp("/dev/shm", "entmoot-replay-test-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dest) })
	var stdout, stderr bytes.Buffer
	if code := cmdStoreReplayWithIO([]string{"-from", srcRoot, "-to", dest}, &stdout, &stderr); code != exitOK {
		t.Fatalf("exit = %d; stderr=%s", code, stderr.String())
	}
	var report storeReplayReport
	if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
		t.Fatal(err)
	}
	if report.WriteBytesPerMessage != nil || report.Total.WriteBytes != nil || report.Warning == "" {
		t.Fatalf("write_bytes_per_message=%v write_bytes=%v warning=%q, want unknown and a warning",
			report.WriteBytesPerMessage, report.Total.WriteBytes, report.Warning)
	}
}
