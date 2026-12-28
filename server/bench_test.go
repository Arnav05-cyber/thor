package main

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
)

func BenchmarkIngestionConcurrent(b *testing.B) {
	const batchSize = 200
	const maxGroupSize = 32
	senderCounts := []int{1, 8, 32}

	for _, senders := range senderCounts {
		b.Run(fmt.Sprintf("senders=%d", senders), func(b *testing.B) {
			dir := b.TempDir()
			walPath := filepath.Join(dir, "wal.jsonl")
			segDir := filepath.Join(dir, "segments")

			if err := os.MkdirAll(segDir, 0755); err != nil {
				b.Fatal(err)
			}

			wm, err := NewWalManager(walPath)
			if err != nil {
				b.Fatal(err)
			}
			defer wm.Close()

			sm, err := NewSegmentManager(segDir, 1024*1024)
			if err != nil {
				b.Fatal(err)
			}
			defer sm.Close()

			idx := NewInvertedIndex()

			type benchJob struct {
				batch []StoredLog
				done  chan error
			}

			type preparedBatch struct {
				job     benchJob
				batchID uuid.UUID
			}

			ch := make(chan benchJob, 100)
			var writerWG sync.WaitGroup
			writerWG.Add(1)

			go func() {
				defer writerWG.Done()
				var segBuf bytes.Buffer
				enc := json.NewEncoder(&segBuf)

				for {
					firstJob, ok := <-ch
					if !ok {
						return
					}

					group := []benchJob{firstJob}
					draining := true
					for draining && len(group) < maxGroupSize {
						select {
						case next, ok := <-ch:
							if !ok {
								draining = false
								break
							}
							group = append(group, next)
						default:
							draining = false
						}
					}

					prepared := make([]preparedBatch, 0, len(group))
					for _, job := range group {
						batchID := uuid.New()
						batchIDStr := batchID.String()
						for j := range job.batch {
							job.batch[j].BatchID = batchIDStr
							job.batch[j].BatchIndex = j
						}
						prepared = append(prepared, preparedBatch{
							job:     job,
							batchID: batchID,
						})
					}

					var groupErr error

					for i := range prepared {
						if err := wm.AppendNoSync(prepared[i].batchID, prepared[i].job.batch); err != nil {
							groupErr = err
							break
						}
					}
					if groupErr == nil {
						groupErr = wm.Sync()
					}

					if groupErr == nil {
						for i := range prepared {
							for j := range prepared[i].job.batch {
								segBuf.Reset()
								if err := enc.Encode(prepared[i].job.batch[j]); err != nil {
									groupErr = err
									break
								}
								data := bytes.TrimSuffix(segBuf.Bytes(), []byte{'\n'})
								loc, err := sm.Write(data)
								if err != nil {
									groupErr = err
									break
								}
								idx.Add(loc, prepared[i].job.batch[j].Msg)
							}
							if groupErr != nil {
								break
							}
						}
						if groupErr == nil {
							groupErr = sm.Sync()
						}
					}

					if groupErr == nil {
						for i := range prepared {
							if err := wm.CommitNoSync(prepared[i].batchID.String()); err != nil {
								groupErr = err
								break
							}
						}
						if groupErr == nil {
							groupErr = wm.Sync()
						}
					}

					for i := range prepared {
						prepared[i].job.done <- groupErr
					}
				}
			}()

			now := time.Now().UTC().Format(time.RFC3339Nano)
			makeBatch := func() []StoredLog {
				batch := make([]StoredLog, batchSize)
				for i := 0; i < batchSize; i++ {
					batch[i] = StoredLog{
						Ts:       now,
						Labels:   map[string]string{"service": "folio", "environment": "production", "level": "info"},
						Msg:      fmt.Sprintf("processed incoming request %d successfully with status 200", i),
						StreamID: "stream-folio-info",
					}
				}
				return batch
			}

			jobs := make(chan struct{}, b.N)
			for i := 0; i < b.N; i++ {
				jobs <- struct{}{}
			}
			close(jobs)

			b.ReportAllocs()
			b.ResetTimer()

			var wg sync.WaitGroup
			wg.Add(senders)
			for s := 0; s < senders; s++ {
				go func() {
					defer wg.Done()
					template := makeBatch()
					for range jobs {
						job := benchJob{
							batch: template,
							done:  make(chan error, 1),
						}
						ch <- job
						if err := <-job.done; err != nil {
							b.Error(err)
							return
						}
					}
				}()
			}

			wg.Wait()
			b.StopTimer()
			close(ch)
			writerWG.Wait()

			b.ReportMetric(float64(b.N*batchSize)/b.Elapsed().Seconds(), "lines/sec")
		})
	}
}

func BenchmarkQueryP99(b *testing.B) {
	const totalLogs = 10000
	dir := b.TempDir()
	segDir := filepath.Join(dir, "segments")

	if err := os.MkdirAll(segDir, 0755); err != nil {
		b.Fatal(err)
	}

	sm, err := NewSegmentManager(segDir, 1024*1024)
	if err != nil {
		b.Fatal(err)
	}
	defer sm.Close()

	idx := NewInvertedIndex()
	baseTime := time.Now().UTC()
	expectedMatches := 0

	for i := 0; i < totalLogs; i++ {
		msg := fmt.Sprintf("processed request %d successfully", i)
		level := "info"
		if i%50 == 0 {
			msg = fmt.Sprintf("database connection timeout retry %d failed", i)
			level = "error"
			expectedMatches++
		}

		rec := StoredLog{
			Ts:         baseTime.Add(time.Duration(i) * time.Millisecond).Format(time.RFC3339Nano),
			Labels:     map[string]string{"service": "folio", "environment": "production", "level": level},
			Msg:        msg,
			StreamID:   "stream-folio-" + level,
			BatchID:    fmt.Sprintf("bench-batch-%d", i/200),
			BatchIndex: i % 200,
		}

		jsonData, err := json.Marshal(rec)
		if err != nil {
			b.Fatal(err)
		}

		loc, err := sm.Write(jsonData)
		if err != nil {
			b.Fatal(err)
		}

		idx.Add(loc, rec.Msg)
	}

	if err := sm.Sync(); err != nil {
		b.Fatal(err)
	}

	runQuery := func(term string) ([]StoredLog, error) {
		locs := idx.Search(term)
		results := make([]StoredLog, 0, len(locs))
		files := make(map[string]*os.File)
		defer func() {
			for _, f := range files {
				_ = f.Close()
			}
		}()

		for _, loc := range locs {
			f, ok := files[loc.Segment]
			if !ok {
				var err error
				f, err = os.Open(filepath.Join(segDir, loc.Segment))
				if err != nil {
					return nil, err
				}
				files[loc.Segment] = f
			}

			if _, err := f.Seek(loc.Offset, io.SeekStart); err != nil {
				return nil, err
			}

			line, err := bufio.NewReader(f).ReadBytes('\n')
			if err != nil && err != io.EOF {
				return nil, err
			}

			var rec StoredLog
			if err := json.Unmarshal(bytes.TrimSpace(line), &rec); err != nil {
				return nil, err
			}

			results = append(results, rec)
		}

		return results, nil
	}

	check, err := runQuery("timeout")
	if err != nil {
		b.Fatalf("sanity query failed: %v", err)
	}
	if len(check) != expectedMatches {
		b.Fatalf("expected %d matching logs, got %d", expectedMatches, len(check))
	}

	latencies := make([]time.Duration, 0, b.N)
	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		start := time.Now()
		res, err := runQuery("timeout")
		if err != nil {
			b.Fatal(err)
		}
		if len(res) != expectedMatches {
			b.Fatalf("expected %d matching logs, got %d", expectedMatches, len(res))
		}
		latencies = append(latencies, time.Since(start))
	}

	b.StopTimer()
	if len(latencies) > 0 {
		sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
		p99Idx := int(float64(len(latencies)-1) * 0.99)
		p99Us := float64(latencies[p99Idx].Nanoseconds()) / 1000.0
		b.ReportMetric(p99Us, "p99_us")
		b.ReportMetric(float64(expectedMatches), "matches")
	}
}

func BenchmarkRecoveryTime(b *testing.B) {
	const numBatches = 50
	const batchSize = 200
	const totalLines = numBatches * batchSize

	snapshotDir := b.TempDir()
	snapWal := filepath.Join(snapshotDir, "wal.jsonl")
	snapSegDir := filepath.Join(snapshotDir, "segments")

	if err := os.MkdirAll(snapSegDir, 0755); err != nil {
		b.Fatal(err)
	}

	wm, err := NewWalManager(snapWal)
	if err != nil {
		b.Fatal(err)
	}

	sm, err := NewSegmentManager(snapSegDir, 1024*1024)
	if err != nil {
		b.Fatal(err)
	}

	now := time.Now().UTC().Format(time.RFC3339Nano)
	for batchIdx := 0; batchIdx < numBatches; batchIdx++ {
		batchID := uuid.New()
		batchIDStr := batchID.String()
		batch := make([]StoredLog, batchSize)

		for j := 0; j < batchSize; j++ {
			batch[j] = StoredLog{
				Ts:         now,
				Labels:     map[string]string{"service": "folio", "environment": "production", "level": "info"},
				Msg:        fmt.Sprintf("processed request %d in batch %d", j, batchIdx),
				StreamID:   "stream-folio-info",
				BatchID:    batchIDStr,
				BatchIndex: j,
			}
		}

		if err := wm.Append(batchID, batch); err != nil {
			b.Fatal(err)
		}

		for j := range batch {
			jsonData, err := json.Marshal(batch[j])
			if err != nil {
				b.Fatal(err)
			}
			if _, err := sm.Write(jsonData); err != nil {
				b.Fatal(err)
			}
		}
		if err := sm.Sync(); err != nil {
			b.Fatal(err)
		}

		if batchIdx < numBatches-1 {
			if err := wm.Commit(batchIDStr); err != nil {
				b.Fatal(err)
			}
		}
	}

	if err := wm.Close(); err != nil {
		b.Fatal(err)
	}
	if err := sm.Close(); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		b.StopTimer()
		runDir := b.TempDir()
		runWal := filepath.Join(runDir, "wal.jsonl")
		runSegDir := filepath.Join(runDir, "segments")

		if err := copyFile(snapWal, runWal); err != nil {
			b.Fatal(err)
		}
		if err := copyDir(snapSegDir, runSegDir); err != nil {
			b.Fatal(err)
		}
		b.StartTimer()

		rwm, err := NewWalManager(runWal)
		if err != nil {
			b.Fatal(err)
		}
		rsm, err := NewSegmentManager(runSegDir, 1024*1024)
		if err != nil {
			b.Fatal(err)
		}

		if err := recoverUncommittedBatches(rwm, rsm); err != nil {
			b.Fatal(err)
		}

		rIdx := NewInvertedIndex()
		if err := rIdx.Rebuild(runSegDir); err != nil {
			b.Fatal(err)
		}

		_ = rwm.Close()
		_ = rsm.Close()
	}

	b.StopTimer()
	b.ReportMetric(float64(totalLines), "lines_recovered")
	b.ReportMetric(float64(b.Elapsed().Milliseconds())/float64(b.N), "ms/op")
}

func BenchmarkCompressionRatio(b *testing.B) {
	var rawBytes []byte

	if data, err := os.ReadFile(filepath.Join("..", "agent", "folio-server.out.log")); err == nil && len(data) > 0 {
		rawBytes = data
	} else {
		const batchSize = 200
		baseTime := time.Now().UTC()
		var rawBuf bytes.Buffer
		for i := 0; i < batchSize; i++ {
			rec := StoredLog{
				Ts:         baseTime.Add(time.Duration(i*37) * time.Millisecond).Format(time.RFC3339Nano),
				Labels:     map[string]string{"service": "folio", "environment": "production", "level": "info"},
				Msg:        fmt.Sprintf("req_id=%s path=/api/v1/items/%d status=%d latency_ms=%d", uuid.NewString()[:8], i, 200+(i%5), 5+(i%120)),
				StreamID:   "stream-folio-info",
				BatchID:    "bench-batch",
				BatchIndex: i,
			}
			data, err := json.Marshal(rec)
			if err != nil {
				b.Fatal(err)
			}
			rawBuf.Write(data)
			rawBuf.WriteByte('\n')
		}
		rawBytes = rawBuf.Bytes()
	}

	gzPool := sync.Pool{
		New: func() any {
			return gzip.NewWriter(io.Discard)
		},
	}

	var lastCompressedLen int

	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		var gzBuf bytes.Buffer
		gz := gzPool.Get().(*gzip.Writer)
		gz.Reset(&gzBuf)

		if _, err := gz.Write(rawBytes); err != nil {
			b.Fatal(err)
		}
		if err := gz.Close(); err != nil {
			b.Fatal(err)
		}

		gzPool.Put(gz)
		lastCompressedLen = gzBuf.Len()
	}

	b.StopTimer()
	b.ReportMetric(float64(len(rawBytes))/float64(lastCompressedLen), "ratio")
	b.ReportMetric(float64(lastCompressedLen), "gz_bytes")
	b.ReportMetric(float64(len(rawBytes)), "raw_bytes")
}

func copyFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()

	out, err := os.Create(dst)
	if err != nil {
		return err
	}
	defer out.Close()

	_, err = io.Copy(out, in)
	return err
}

func copyDir(src, dst string) error {
	if err := os.MkdirAll(dst, 0755); err != nil {
		return err
	}
	entries, err := os.ReadDir(src)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		if err := copyFile(filepath.Join(src, entry.Name()), filepath.Join(dst, entry.Name())); err != nil {
			return err
		}
	}
	return nil
}