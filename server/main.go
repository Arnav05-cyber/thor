package main

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"net/http"

	"github.com/google/uuid"
)

type WriteJob struct {
	Req  LokiPushRequest
	Done chan error
}

type LokiPushRequest struct {
	Streams []LokiStream `json:"streams"`
}

type LokiStream struct {
	Stream map[string]string `json:"stream"`
	Values [][]string        `json:"values"`
}

type StoredLog struct {
	Ts         string            `json:"ts"`
	Labels     map[string]string `json:"labels"`
	Msg        string            `json:"msg"`
	StreamID   string            `json:"stream_id"`
	BatchID    string            `json:"batch_id"`
	BatchIndex int               `json:"batch_index"`
}

var logIndex = NewInvertedIndex()

func recoverUncommittedBatches(walManager *WALManager, storage *SegmentManager) error {
	uncommittedBatches, err := walManager.Recover()
	if err != nil {
		return fmt.Errorf("recovering WAL: %w", err)
	}

	var segBuf bytes.Buffer
	enc := json.NewEncoder(&segBuf)

	for _, batch := range uncommittedBatches {
		missingIndexes, err := storage.GetMissingBatchIndexes(
			batch.BatchID.String(),
			len(batch.Payload),
		)
		if err != nil {
			return fmt.Errorf("checking recovered batch %s: %w", batch.BatchID, err)
		}

		for _, index := range missingIndexes {
			segBuf.Reset()
			if err := enc.Encode(batch.Payload[index]); err != nil {
				return fmt.Errorf("encoding recovered log: %w", err)
			}

			data := bytes.TrimSuffix(segBuf.Bytes(), []byte{'\n'})
			if _, err := storage.Write(data); err != nil {
				return fmt.Errorf("replaying recovered log: %w", err)
			}
		}

		if len(missingIndexes) > 0 {
			if err := storage.Sync(); err != nil {
				return fmt.Errorf("syncing recovered batch %s: %w", batch.BatchID, err)
			}
		}

		if err := walManager.Commit(batch.BatchID.String()); err != nil {
			return fmt.Errorf("committing recovered batch %s: %w", batch.BatchID, err)
		}
	}

	return nil
}

func main() {
	storage, err := NewSegmentManager("data", 1024)
	if err != nil {
		fmt.Println("Failed to initialize storage:", err)
		return
	}
	defer storage.Close()

	streamManager := NewStreamManager()

	walManager, err := NewWalManager("data/wal.jsonl")
	if err != nil {
		fmt.Println("Error in creating WAL file:", err)
		return
	}
	defer walManager.Close()

	if err := recoverUncommittedBatches(walManager, storage); err != nil {
		fmt.Println("Error during WAL recovery:", err)
		return
	}

	if err := walManager.Reset(); err != nil {
		fmt.Println("Error resetting WAL:", err)
		return
	}

	if err := logIndex.Rebuild("data"); err != nil {
		fmt.Println("Error rebuilding log index:", err)
		return
	}

	logChannel := make(chan WriteJob, 100)

	type preparedBatch struct {
		job     WriteJob
		batchID uuid.UUID
		batch   []StoredLog
		err     error
	}

	const maxGroupSize = 32

	go func() {
		var segBuf bytes.Buffer
		enc := json.NewEncoder(&segBuf)

		for {
			firstJob, ok := <-logChannel
			if !ok {
				return
			}

			group := []WriteJob{firstJob}
			draining := true
			for draining && len(group) < maxGroupSize {
				select {
				case next, ok := <-logChannel:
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
			hasLogs := false

			for _, job := range group {
				var batch []StoredLog

				for _, s := range job.Req.Streams {
					stream := streamManager.GetOrCreateStream(s.Stream)

					for _, entry := range s.Values {
						if len(entry) < 2 {
							continue
						}

						record := StoredLog{
							Ts:       entry[0],
							Labels:   s.Stream,
							Msg:      entry[1],
							StreamID: stream.ID,
						}
						batch = append(batch, record)
					}
				}

				var batchID uuid.UUID
				if len(batch) > 0 {
					batchID = uuid.New()
					batchIDStr := batchID.String()
					for i := range batch {
						batch[i].BatchID = batchIDStr
						batch[i].BatchIndex = i
					}
					hasLogs = true
				}

				prepared = append(prepared, preparedBatch{
					job:     job,
					batchID: batchID,
					batch:   batch,
				})
			}

			var groupErr error

			if hasLogs {
				for i := range prepared {
					if len(prepared[i].batch) == 0 {
						continue
					}
					if err := walManager.AppendNoSync(prepared[i].batchID, prepared[i].batch); err != nil {
						groupErr = err
						break
					}
				}
				if groupErr == nil {
					groupErr = walManager.Sync()
				}
			}

			if hasLogs && groupErr == nil {
				for i := range prepared {
					for _, val := range prepared[i].batch {
						segBuf.Reset()
						if err := enc.Encode(val); err != nil {
							groupErr = err
							break
						}

						data := bytes.TrimSuffix(segBuf.Bytes(), []byte{'\n'})
						loc, err := storage.Write(data)
						if err != nil {
							groupErr = err
							break
						}

						logIndex.Add(loc, val.Msg)
					}
					if groupErr != nil {
						break
					}
				}
				if groupErr == nil {
					groupErr = storage.Sync()
				}
			}

			if hasLogs && groupErr == nil {
				for i := range prepared {
					if len(prepared[i].batch) == 0 {
						continue
					}
					if err := walManager.CommitNoSync(prepared[i].batchID.String()); err != nil {
						groupErr = err
						break
					}
				}
				if groupErr == nil {
					groupErr = walManager.Sync()
				}
			}

			const maxWALSize = 10 * 1024 * 1024

			if hasLogs && groupErr == nil {
				if info, err := walManager.FileHandle.Stat(); err == nil && info.Size() >= maxWALSize {
					if err := walManager.Reset(); err != nil {
						fmt.Println("Error resetting WAL:", err)
					}
				}
			}

			for i := range prepared {
				if len(prepared[i].batch) == 0 {
					prepared[i].job.Done <- nil
					continue
				}
				prepared[i].job.Done <- groupErr
			}
		}
	}()

	http.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "Only GET method is allowed", http.StatusMethodNotAllowed)
			return
		}

		fmt.Println("Health check ok!")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})

	http.HandleFunc("/thor/api/v1/query_range", handleQueryRange)

	http.HandleFunc("/thor/api/v1/push", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Only POST is allowed", http.StatusMethodNotAllowed)
			return
		}
		defer r.Body.Close()

		var req LokiPushRequest

		if r.Header.Get("Content-Encoding") == "gzip" {
			gz, err := gzip.NewReader(r.Body)
			if err != nil {
				http.Error(w, "Invalid gzip body", http.StatusBadRequest)
				return
			}
			defer gz.Close()

			if err := json.NewDecoder(gz).Decode(&req); err != nil {
				http.Error(w, "Invalid JSON", http.StatusBadRequest)
				return
			}
		} else {
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				http.Error(w, "Invalid JSON", http.StatusBadRequest)
				return
			}
		}

		job := WriteJob{
			Req:  req,
			Done: make(chan error, 1),
		}

		select {
		case logChannel <- job:
			if err := <-job.Done; err != nil {
				http.Error(w, "Failed to persist logs", http.StatusInternalServerError)
				return
			}

			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("ok"))

		default:
			http.Error(w, "Queue full, try again", http.StatusServiceUnavailable)
		}
	})

	fmt.Println("Ingestion server running on http://localhost:8080")

	if err := http.ListenAndServe(":8080", nil); err != nil {
		fmt.Println("Server error:", err)
	}
}