package main

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

type LokiPushRequest struct {
	Streams []LokiStream `json:"streams"`
}

type LokiStream struct {
	Stream map[string]string `json:"stream"`
	Values [][]string        `json:"values"`
}

type PositionStore struct {
	mu        sync.Mutex
	path      string
	positions map[string]int64
}

func NewPositionStore(path string) *PositionStore {
	ps := &PositionStore{
		path:      path,
		positions: make(map[string]int64),
	}
	data, err := os.ReadFile(path)
	if err != nil {
		if !os.IsNotExist(err) {
			fmt.Println("Warning: failed to read positions file:", err)
		}
		return ps
	}
	if err := json.Unmarshal(data, &ps.positions); err != nil {
		fmt.Println("Warning: corrupted positions file, starting fresh:", err)
		ps.positions = make(map[string]int64)
	}
	return ps
}

func (ps *PositionStore) Get(filePath string) (int64, bool) {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	off, ok := ps.positions[filePath]
	return off, ok
}

func (ps *PositionStore) Set(filePath string, offset int64) error {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	ps.positions[filePath] = offset
	return ps.saveLocked()
}

func (ps *PositionStore) saveLocked() error {
	data, err := json.MarshalIndent(ps.positions, "", "  ")
	if err != nil {
		return err
	}
	tmpPath := ps.path + ".tmp"
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0644)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(tmpPath, ps.path)
}

func sendBatch(url string, level string, values [][]string) bool {
	if len(values) == 0 {
		return true
	}

	entry := LokiPushRequest{
		Streams: []LokiStream{
			{
				Stream: map[string]string{
					"app":   "Folio-backend",
					"level": level,
				},
				Values: values,
			},
		},
	}

	encoded, err := json.Marshal(entry)
	if err != nil {
		fmt.Println("Failed to encode json:", err)
		return false
	}

	var buf bytes.Buffer
	gw := gzip.NewWriter(&buf)
	if _, err := gw.Write(encoded); err != nil {
		fmt.Println("Failed to gzip batch:", err)
		return false
	}
	if err := gw.Close(); err != nil {
		fmt.Println("Failed to close gzip writer:", err)
		return false
	}

	compressed := buf.Bytes()
	compressedSize := len(compressed)

	backoff := 500 * time.Millisecond
	const maxAttempts = 5

	for attempt := 1; attempt <= maxAttempts; attempt++ {
		req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(compressed))
		if err != nil {
			fmt.Println("Failed to create request:", err)
			return false
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Content-Encoding", "gzip")

		resp, err := http.DefaultClient.Do(req)
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode >= 200 && resp.StatusCode < 300 {
				fmt.Printf("Shipped %d [%s] logs (%dB -> %dB) -> HTTP %d\n",
					len(values), level, len(encoded), compressedSize, resp.StatusCode)
				return true
			}
			if resp.StatusCode < 500 && resp.StatusCode != http.StatusTooManyRequests {
				fmt.Printf("Permanent failure for [%s] batch -> HTTP %d (dropping)\n", level, resp.StatusCode)
				return false
			}
			fmt.Printf("Attempt %d/%d failed -> HTTP %d, retrying in %v\n",
				attempt, maxAttempts, resp.StatusCode, backoff)
		} else {
			fmt.Printf("Attempt %d/%d network error: %v, retrying in %v\n",
				attempt, maxAttempts, err, backoff)
		}

		if attempt < maxAttempts {
			time.Sleep(backoff)
			backoff *= 2
		}
	}

	fmt.Printf("Exhausted retries for %d [%s] logs\n", len(values), level)
	return false
}

func tailFile(filePath string, pushURL string, posStore *PositionStore, stopCh <-chan struct{}, wg *sync.WaitGroup) {
	defer wg.Done()

	file, err := os.Open(filePath)
	if err != nil {
		fmt.Printf("[%s] Error opening file: %v\n", filePath, err)
		return
	}
	defer func() {
		if file != nil {
			file.Close()
		}
	}()

	curInfo, err := file.Stat()
	if err != nil {
		fmt.Printf("[%s] Error statting file: %v\n", filePath, err)
		return
	}

	var readOffset int64
	if saved, ok := posStore.Get(filePath); ok {
		if saved <= curInfo.Size() {
			readOffset = saved
			if _, err := file.Seek(readOffset, io.SeekStart); err != nil {
				fmt.Printf("[%s] Error seeking to saved offset %d: %v\n", filePath, readOffset, err)
				return
			}
			fmt.Printf("[%s] Resuming from saved offset %d\n", filePath, readOffset)
		} else {
			// File was truncated/rotated while THOR was stopped
			readOffset = 0
			fmt.Printf("[%s] File shrank (%d < %d), resetting offset to 0\n", filePath, curInfo.Size(), saved)
		}
	} else {
		// First time seeing this file: start at EOF
		readOffset, err = file.Seek(0, io.SeekEnd)
		if err != nil {
			fmt.Printf("[%s] Error seeking to EOF: %v\n", filePath, err)
			return
		}
		_ = posStore.Set(filePath, readOffset)
		fmt.Printf("[%s] Watching from EOF (offset %d)\n", filePath, readOffset)
	}

	reader := bufio.NewReader(file)
	batches := make(map[string][][]string)
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	flush := func() bool {
		if len(batches) == 0 {
			return true
		}
		allOK := true
		for level, value := range batches {
			if !sendBatch(pushURL, level, value) {
				allOK = false
			}
		}
		if allOK {
			batches = make(map[string][][]string)
			if err := posStore.Set(filePath, readOffset); err != nil {
				fmt.Printf("[%s] Failed to persist offset %d: %v\n", filePath, readOffset, err)
			}
		}
		return allOK
	}

	reopenFromStart := func() bool {
		newFile, err := os.Open(filePath)
		if err != nil {
			return false
		}
		newInfo, err := newFile.Stat()
		if err != nil {
			newFile.Close()
			return false
		}
		file.Close()
		file = newFile
		curInfo = newInfo
		readOffset = 0
		reader.Reset(file)
		_ = posStore.Set(filePath, 0)
		return true
	}

	for {
		select {
		case <-stopCh:
			flush()
			return
		default:
		}

		rawLine, err := reader.ReadString('\n')
		if err != nil {
			if err == io.EOF {
				select {
				case <-stopCh:
					flush()
					return
				case <-ticker.C:
					flush()
				default:
				}

				// Check for log rotation or truncation
				pathInfo, statErr := os.Stat(filePath)
				if statErr == nil {
					rotated := !os.SameFile(curInfo, pathInfo)
					truncated := pathInfo.Size() < readOffset
					if rotated || truncated {
						fmt.Printf("[%s] Rotation/truncation detected (rotated=%v, truncated=%v); resetting to 0\n",
							filePath, rotated, truncated)
						flush()
						reopenFromStart()
					}
				}

				time.Sleep(200 * time.Millisecond)
				continue
			}
			fmt.Printf("[%s] Read error: %v\n", filePath, err)
			time.Sleep(500 * time.Millisecond)
			continue
		}

		readOffset += int64(len(rawLine))

		line := strings.TrimSpace(rawLine)
		if line == "" {
			continue
		}

		ts := strconv.FormatInt(time.Now().UnixNano(), 10)
		level := "INFO"
		msg := line

		fields := strings.Fields(line)
		if len(fields) >= 2 {
			if parsed, err := time.Parse(time.RFC3339Nano, fields[0]); err == nil {
				ts = strconv.FormatInt(parsed.UnixNano(), 10)
				level = fields[1]
				idx := strings.Index(line, fields[1])
				msg = strings.TrimSpace(line[idx+len(fields[1]):])
			}
		}

		fmt.Printf("[%s] TS=%s | LEVEL=%s | MSG=%s\n", filepath.Base(filePath), ts, level, msg)
		batches[level] = append(batches[level], []string{ts, msg})

		if len(batches[level]) >= 200 {
			if sendBatch(pushURL, level, batches[level]) {
				delete(batches, level)
				if len(batches) == 0 {
					_ = posStore.Set(filePath, readOffset)
				}
			}
		}
	}
}

func main() {
	watchPattern := flag.String("watch", `C:\Users\arnav\AppData\Local\Temp\opencode\folio-server.out.log`, "File path or glob pattern to watch")
	pushURL := flag.String("url", "http://localhost:8080/thor/api/v1/push", "THOR ingestion server push URL")
	posFile := flag.String("positions", "positions.json", "Path to persisted offsets file")
	flag.Parse()

	posStore := NewPositionStore(*posFile)

	stopCh := make(chan struct{})
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)

	go func() {
		<-sigCh
		fmt.Println("\nShutting down THOR agent, flushing batches and saving offsets...")
		close(stopCh)
	}()

	var wg sync.WaitGroup
	active := make(map[string]bool)

	discover := func() {
		matches, err := filepath.Glob(*watchPattern)
		if err != nil {
			fmt.Println("Invalid glob pattern:", err)
			return
		}
		for _, m := range matches {
			abs, err := filepath.Abs(m)
			if err != nil {
				abs = m
			}
			if active[abs] {
				continue
			}
			info, err := os.Stat(abs)
			if err != nil || info.IsDir() {
				continue
			}
			active[abs] = true
			wg.Add(1)
			go tailFile(abs, *pushURL, posStore, stopCh, &wg)
		}
	}

	discover()

	scanTicker := time.NewTicker(5 * time.Second)
	defer scanTicker.Stop()

loop:
	for {
		select {
		case <-stopCh:
			break loop
		case <-scanTicker.C:
			discover()
		}
	}

	wg.Wait()
	fmt.Println("THOR agent stopped cleanly.")
}