package main

import (
	"os"
	"path/filepath"
	"testing"
	"time"
	"bufio"
	"encoding/json"
	"github.com/google/uuid"
)

func TestAppend(t *testing.T) {
	batchID := uuid.New()
	batchIDStr := batchID.String()

	logs := []StoredLog{
		{
			Ts:         time.Now().UTC().Format(time.RFC3339Nano),
			Labels:     map[string]string{"service": "folio", "environment": "production", "level": "info"},
			Msg:        "server started on port 8080",
			StreamID:   "stream-folio-info",
			BatchID:    batchIDStr,
			BatchIndex: 0,
		},
		{
			Ts:         time.Now().UTC().Format(time.RFC3339Nano),
			Labels:     map[string]string{"service": "folio", "environment": "production", "level": "info"},
			Msg:        "connected to database",
			StreamID:   "stream-folio-info",
			BatchID:    batchIDStr,
			BatchIndex: 1,
		},
		{
			Ts:         time.Now().UTC().Format(time.RFC3339Nano),
			Labels:     map[string]string{"service": "folio", "environment": "production", "level": "error"},
			Msg:        "failed to process request timeout",
			StreamID:   "stream-folio-error",
			BatchID:    batchIDStr,
			BatchIndex: 2,
		},
	}

	dir := t.TempDir()
	filePathWal := filepath.Join(dir, "wal.jsonl")
	segDir := filepath.Join(dir, "segments")

	if err := os.MkdirAll(segDir, 0755); err != nil {
		t.Fatal(err)
	}

	// Phase 1: Simulate crash after WAL Append, before SegmentManager write or WAL Commit.
	wm, err := NewWalManager(filePathWal)
	if err != nil {
		t.Fatal(err)
	}

	sm, err := NewSegmentManager(segDir, 1024)
	if err != nil {
		t.Fatal(err)
	}

	if err := wm.Append(batchID, logs); err != nil {
		t.Fatal(err)
	}

	if err := wm.Close(); err != nil {
		t.Fatal(err)
	}
	if err := sm.Close(); err != nil {
		t.Fatal(err)
	}

	// Phase 2: Reopen fresh managers on the same paths and run recovery.
	wm, err = NewWalManager(filePathWal)
	if err != nil {
		t.Fatal(err)
	}
	defer wm.Close()

	sm, err = NewSegmentManager(segDir, 1024)
	if err != nil {
		t.Fatal(err)
	}
	defer sm.Close()

	if err := recoverUncommittedBatches(wm, sm); err != nil {
		t.Fatalf("recoverUncommittedBatches failed: %v", err)
	}

	// Assert 1: All logs are now persisted in segment storage.
	missing, err := sm.GetMissingBatchIndexes(batchIDStr, len(logs))
	if err != nil {
		t.Fatalf("GetMissingBatchIndexes failed: %v", err)
	}
	if len(missing) != 0 {
		t.Fatalf("expected 0 missing logs after recovery, got %v", missing)
	}

	// Assert 2: WAL now has a COMMIT record so a second Recover() finds nothing pending.
	remaining, err := wm.Recover()
	if err != nil {
		t.Fatalf("second Recover() failed: %v", err)
	}
	if len(remaining) != 0 {
		t.Fatalf("expected 0 uncommitted batches after recovery, got %d", len(remaining))
	}
}

func TestRecoverPartialBatch(t *testing.T) {
	batchID := uuid.New()
	batchIDStr := batchID.String()

	logs := []StoredLog{
		{
			Ts:         time.Now().UTC().Format(time.RFC3339Nano),
			Labels:     map[string]string{"service": "folio", "environment": "production", "level": "info"},
			Msg:        "server started on port 8080",
			StreamID:   "stream-folio-info",
			BatchID:    batchIDStr,
			BatchIndex: 0,
		},
		{
			Ts:         time.Now().UTC().Format(time.RFC3339Nano),
			Labels:     map[string]string{"service": "folio", "environment": "production", "level": "info"},
			Msg:        "connected to database",
			StreamID:   "stream-folio-info",
			BatchID:    batchIDStr,
			BatchIndex: 1,
		},
		{
			Ts:         time.Now().UTC().Format(time.RFC3339Nano),
			Labels:     map[string]string{"service": "folio", "environment": "production", "level": "error"},
			Msg:        "failed to process request timeout",
			StreamID:   "stream-folio-error",
			BatchID:    batchIDStr,
			BatchIndex: 2,
		},
	}

	dir := t.TempDir()
	filePathWal := filepath.Join(dir, "wal.jsonl")
	segDir := filepath.Join(dir, "segments")

	if err := os.MkdirAll(segDir, 0755); err != nil {
		t.Fatal(err)
	}

	// Phase 1: Simulate crash after WAL Append and partial SegmentManager write (only logs[0]).
	wm, wmErr := NewWalManager(filePathWal)
	if wmErr != nil {
		t.Fatal(wmErr)
	}

	sm, err := NewSegmentManager(segDir, 1024)
	if err != nil {
		t.Fatal(err)
	}

	if err := wm.Append(batchID, logs); err != nil {
		t.Fatal(err)
	}

	jsonData, err := json.Marshal(logs[0])
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sm.Write(jsonData); err != nil {
		t.Fatal(err)
	}
	if err := sm.Sync(); err != nil {
		t.Fatal(err)
	}

	if err := wm.Close(); err != nil {
		t.Fatal(err)
	}
	if err := sm.Close(); err != nil {
		t.Fatal(err)
	}

	// Phase 2: Reopen fresh managers on the same paths and run recovery.
	wm, err = NewWalManager(filePathWal)
	if err != nil {
		t.Fatal(err)
	}
	defer wm.Close()

	sm, err = NewSegmentManager(segDir, 1024)
	if err != nil {
		t.Fatal(err)
	}
	defer sm.Close()

	if err := recoverUncommittedBatches(wm, sm); err != nil {
		t.Fatalf("recoverUncommittedBatches failed: %v", err)
	}

	// Assert 1: All logs (0, 1, 2) are now persisted in segment storage.
	missing, err := sm.GetMissingBatchIndexes(batchIDStr, len(logs))
	if err != nil {
		t.Fatalf("GetMissingBatchIndexes failed: %v", err)
	}
	if len(missing) != 0 {
		t.Fatalf("expected 0 missing logs after recovery, got %v", missing)
	}

	// Assert 2: WAL now has a COMMIT record so a second Recover() finds nothing pending.
	remaining, err := wm.Recover()
	if err != nil {
		t.Fatalf("second Recover() failed: %v", err)
	}
	if len(remaining) != 0 {
		t.Fatalf("expected 0 uncommitted batches after recovery, got %d", len(remaining))
	}

	// Assert 3: Strictly 3 records exist for this BatchID across all segment files (no duplicate logs[0]).
	entries, err := os.ReadDir(segDir)
	if err != nil {
		t.Fatalf("reading segDir failed: %v", err)
	}

	count := 0
	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".jsonl" {
			continue
		}

		f, err := os.Open(filepath.Join(segDir, entry.Name()))
		if err != nil {
			t.Fatalf("opening segment %s failed: %v", entry.Name(), err)
		}

		scanner := bufio.NewScanner(f)
		for scanner.Scan() {
			var rec StoredLog
			if err := json.Unmarshal(scanner.Bytes(), &rec); err != nil {
				f.Close()
				t.Fatalf("unmarshaling segment line failed: %v", err)
			}
			if rec.BatchID == batchIDStr {
				count++
			}
		}
		if err := scanner.Err(); err != nil {
			f.Close()
			t.Fatalf("scanning segment %s failed: %v", entry.Name(), err)
		}
		f.Close()
	}

	if count != len(logs) {
		t.Fatalf("expected strictly %d logs for batch %s, got %d", len(logs), batchIDStr, count)
	}
}

func TestRecoverFullBatchBeforeCommit(t *testing.T) {
	batchID := uuid.New()
	batchIDStr := batchID.String()

	logs := []StoredLog{
		{
			Ts:         time.Now().UTC().Format(time.RFC3339Nano),
			Labels:     map[string]string{"service": "folio", "environment": "production", "level": "info"},
			Msg:        "server started on port 8080",
			StreamID:   "stream-folio-info",
			BatchID:    batchIDStr,
			BatchIndex: 0,
		},
		{
			Ts:         time.Now().UTC().Format(time.RFC3339Nano),
			Labels:     map[string]string{"service": "folio", "environment": "production", "level": "info"},
			Msg:        "connected to database",
			StreamID:   "stream-folio-info",
			BatchID:    batchIDStr,
			BatchIndex: 1,
		},
		{
			Ts:         time.Now().UTC().Format(time.RFC3339Nano),
			Labels:     map[string]string{"service": "folio", "environment": "production", "level": "error"},
			Msg:        "failed to process request timeout",
			StreamID:   "stream-folio-error",
			BatchID:    batchIDStr,
			BatchIndex: 2,
		},
	}

	dir := t.TempDir()
	filePathWal := filepath.Join(dir, "wal.jsonl")
	segDir := filepath.Join(dir, "segments")

	if err := os.MkdirAll(segDir, 0755); err != nil {
		t.Fatal(err)
	}

	wm, err := NewWalManager(filePathWal)
	if err != nil {
		t.Fatal(err)
	}

	sm, err := NewSegmentManager(segDir, 1024)
	if err != nil {
		t.Fatal(err)
	}

	if err := wm.Append(batchID, logs); err != nil {
		t.Fatal(err)
	}

	for _, l := range logs {
		jsonData, err := json.Marshal(l)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := sm.Write(jsonData); err != nil {
			t.Fatal(err)
		}
	}
	if err := sm.Sync(); err != nil {
		t.Fatal(err)
	}

	if err := wm.Close(); err != nil {
		t.Fatal(err)
	}
	if err := sm.Close(); err != nil {
		t.Fatal(err)
	}

	wm, err = NewWalManager(filePathWal)
	if err != nil {
		t.Fatal(err)
	}
	defer wm.Close()

	sm, err = NewSegmentManager(segDir, 1024)
	if err != nil {
		t.Fatal(err)
	}
	defer sm.Close()

	if err := recoverUncommittedBatches(wm, sm); err != nil {
		t.Fatalf("recoverUncommittedBatches failed: %v", err)
	}

	missing, err := sm.GetMissingBatchIndexes(batchIDStr, len(logs))
	if err != nil {
		t.Fatalf("GetMissingBatchIndexes failed: %v", err)
	}
	if len(missing) != 0 {
		t.Fatalf("expected 0 missing logs after recovery, got %v", missing)
	}

	remaining, err := wm.Recover()
	if err != nil {
		t.Fatalf("second Recover() failed: %v", err)
	}
	if len(remaining) != 0 {
		t.Fatalf("expected 0 uncommitted batches after recovery, got %d", len(remaining))
	}

	entries, err := os.ReadDir(segDir)
	if err != nil {
		t.Fatalf("reading segDir failed: %v", err)
	}

	count := 0
	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".jsonl" {
			continue
		}

		f, err := os.Open(filepath.Join(segDir, entry.Name()))
		if err != nil {
			t.Fatalf("opening segment %s failed: %v", entry.Name(), err)
		}

		scanner := bufio.NewScanner(f)
		for scanner.Scan() {
			var rec StoredLog
			if err := json.Unmarshal(scanner.Bytes(), &rec); err != nil {
				f.Close()
				t.Fatalf("unmarshaling segment line failed: %v", err)
			}
			if rec.BatchID == batchIDStr {
				count++
			}
		}
		if err := scanner.Err(); err != nil {
			f.Close()
			t.Fatalf("scanning segment %s failed: %v", entry.Name(), err)
		}
		f.Close()
	}

	if count != len(logs) {
		t.Fatalf("expected strictly %d logs for batch %s, got %d", len(logs), batchIDStr, count)
	}
}

func TestRecoverAlreadyCommittedBatch(t *testing.T) {
	batchID := uuid.New()
	batchIDStr := batchID.String()

	logs := []StoredLog{
		{
			Ts:         time.Now().UTC().Format(time.RFC3339Nano),
			Labels:     map[string]string{"service": "folio", "environment": "production", "level": "info"},
			Msg:        "server started on port 8080",
			StreamID:   "stream-folio-info",
			BatchID:    batchIDStr,
			BatchIndex: 0,
		},
		{
			Ts:         time.Now().UTC().Format(time.RFC3339Nano),
			Labels:     map[string]string{"service": "folio", "environment": "production", "level": "info"},
			Msg:        "connected to database",
			StreamID:   "stream-folio-info",
			BatchID:    batchIDStr,
			BatchIndex: 1,
		},
		{
			Ts:         time.Now().UTC().Format(time.RFC3339Nano),
			Labels:     map[string]string{"service": "folio", "environment": "production", "level": "error"},
			Msg:        "failed to process request timeout",
			StreamID:   "stream-folio-error",
			BatchID:    batchIDStr,
			BatchIndex: 2,
		},
	}

	dir := t.TempDir()
	filePathWal := filepath.Join(dir, "wal.jsonl")
	segDir := filepath.Join(dir, "segments")

	if err := os.MkdirAll(segDir, 0755); err != nil {
		t.Fatal(err)
	}

	wm, err := NewWalManager(filePathWal)
	if err != nil {
		t.Fatal(err)
	}

	sm, err := NewSegmentManager(segDir, 1024)
	if err != nil {
		t.Fatal(err)
	}

	if err := wm.Append(batchID, logs); err != nil {
		t.Fatal(err)
	}

	for _, l := range logs {
		jsonData, err := json.Marshal(l)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := sm.Write(jsonData); err != nil {
			t.Fatal(err)
		}
	}
	if err := sm.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := wm.Commit(batchIDStr); err != nil {
		t.Fatal(err)
	}

	if err := wm.Close(); err != nil {
		t.Fatal(err)
	}
	if err := sm.Close(); err != nil {
		t.Fatal(err)
	}

	wm, err = NewWalManager(filePathWal)
	if err != nil {
		t.Fatal(err)
	}
	defer wm.Close()

	sm, err = NewSegmentManager(segDir, 1024)
	if err != nil {
		t.Fatal(err)
	}
	defer sm.Close()

	remaining, err := wm.Recover()
	if err != nil {
		t.Fatalf("Recover() failed: %v", err)
	}
	if len(remaining) != 0 {
		t.Fatalf("expected 0 uncommitted batches, got %d", len(remaining))
	}

	if err := recoverUncommittedBatches(wm, sm); err != nil {
		t.Fatalf("recoverUncommittedBatches failed: %v", err)
	}

	entries, err := os.ReadDir(segDir)
	if err != nil {
		t.Fatalf("reading segDir failed: %v", err)
	}

	count := 0
	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".jsonl" {
			continue
		}

		f, err := os.Open(filepath.Join(segDir, entry.Name()))
		if err != nil {
			t.Fatalf("opening segment %s failed: %v", entry.Name(), err)
		}

		scanner := bufio.NewScanner(f)
		for scanner.Scan() {
			var rec StoredLog
			if err := json.Unmarshal(scanner.Bytes(), &rec); err != nil {
				f.Close()
				t.Fatalf("unmarshaling segment line failed: %v", err)
			}
			if rec.BatchID == batchIDStr {
				count++
			}
		}
		if err := scanner.Err(); err != nil {
			f.Close()
			t.Fatalf("scanning segment %s failed: %v", entry.Name(), err)
		}
		f.Close()
	}

	if count != len(logs) {
		t.Fatalf("expected strictly %d logs for batch %s, got %d", len(logs), batchIDStr, count)
	}
}