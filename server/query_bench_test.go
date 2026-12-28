package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"
)

func seedQueryBenchData(b *testing.B, totalLogs int, maxSegmentBytes int64) (string, func()) {
	b.Helper()

	origWD, err := os.Getwd()
	if err != nil {
		b.Fatalf("getwd: %v", err)
	}
	origIndex := logIndex

	tmpRoot := b.TempDir()
	dataDir := filepath.Join(tmpRoot, "data")
	if err := os.Chdir(tmpRoot); err != nil {
		b.Fatalf("chdir: %v", err)
	}

	storage, err := NewSegmentManager(dataDir, maxSegmentBytes)
	if err != nil {
		_ = os.Chdir(origWD)
		b.Fatalf("NewSegmentManager: %v", err)
	}

	idx := NewInvertedIndex()
	logIndex = idx

	baseTs := time.Now().Add(-10 * time.Minute).UnixNano()
	levels := []string{"INFO", "INFO", "INFO", "WARN", "ERROR"}

	var segBuf bytes.Buffer
	enc := json.NewEncoder(&segBuf)

	for i := 0; i < totalLogs; i++ {
		lvl := levels[i%len(levels)]
		msg := fmt.Sprintf("processed incoming request %d successfully with status 200", i)
		if i%100 == 0 {
			msg = fmt.Sprintf("database connection timeout on request %d retrying pool", i)
		}

		record := StoredLog{
			Ts:       strconv.FormatInt(baseTs+int64(i)*1_000_000, 10),
			Labels:   map[string]string{"app": "Folio-backend", "level": lvl},
			Msg:      msg,
			StreamID: "stream-1",
		}

		segBuf.Reset()
		if err := enc.Encode(record); err != nil {
			storage.Close()
			_ = os.Chdir(origWD)
			logIndex = origIndex
			b.Fatalf("encode log: %v", err)
		}

		data := bytes.TrimSuffix(segBuf.Bytes(), []byte{'\n'})
		loc, err := storage.Write(data)
		if err != nil {
			storage.Close()
			_ = os.Chdir(origWD)
			logIndex = origIndex
			b.Fatalf("write segment: %v", err)
		}
		idx.Add(loc, record.Msg)
	}

	if err := storage.Sync(); err != nil {
		storage.Close()
		_ = os.Chdir(origWD)
		logIndex = origIndex
		b.Fatalf("sync segment: %v", err)
	}
	storage.Close()

	// Create a dummy wal.jsonl to confirm full-scan skips it
	_ = os.WriteFile(filepath.Join(dataDir, "wal.jsonl"), []byte(`{"invalid":"wal"}`+"\n"), 0644)

	cleanup := func() {
		logIndex = origIndex
		_ = os.Chdir(origWD)
	}
	return dataDir, cleanup
}

func BenchmarkQueryRange(b *testing.B) {
	// 10,000 logs rotated every 256 KB
	_, cleanup := seedQueryBenchData(b, 10_000, 256*1024)
	defer cleanup()

	cases := []struct {
		name string
		url  string
	}{
		{
			name: "SingleTerm_Rare_timeout",
			url:  "/thor/api/v1/query_range?q=timeout",
		},
		{
			name: "MultiTermAND_request_200",
			url:  "/thor/api/v1/query_range?q=request+200",
		},
		{
			name: "KeywordAndLevel_processed_ERROR",
			url:  "/thor/api/v1/query_range?q=processed&level=ERROR",
		},
		{
			name: "FullScan_level_ERROR",
			url:  "/thor/api/v1/query_range?level=ERROR",
		},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				req := httptest.NewRequest(http.MethodGet, tc.url, nil)
				rec := httptest.NewRecorder()
				handleQueryRange(rec, req)

				if rec.Code != http.StatusOK {
					b.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
				}
			}
		})
	}
}