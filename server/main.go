package main

import (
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

	// Recover batches that were not committed before a crash.
	for _, batch := range uncommittedBatches {
		missingIndexes, err := storage.GetMissingBatchIndexes(
			batch.BatchID.String(),
			len(batch.Payload),
		)
		if err != nil {
			return fmt.Errorf("checking recovered batch %s: %w", batch.BatchID, err)
		}

		for _, index := range missingIndexes {
			jsonData, err := json.Marshal(batch.Payload[index])
			if err != nil {
				return fmt.Errorf("marshaling recovered log: %w", err)
			}

			if _, err := storage.Write(jsonData); err != nil {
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

	if err := logIndex.Rebuild("data"); err != nil {
		fmt.Println("Error rebuilding log index:", err)
		return
	}

	logChannel := make(chan WriteJob, 100)

	// Single writer goroutine.
	go func() {
		for job := range logChannel {
			var writeErr error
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

			if len(batch) > 0 {
				batchId := uuid.New()

				for i := range batch {
					batch[i].BatchID = batchId.String()
					batch[i].BatchIndex = i
				}

				// Persist batch to WAL before writing segment files.
				if err := walManager.Append(batchId, batch); err != nil {
					writeErr = err
				}

				// Write logs to segment storage.
				if writeErr == nil {
					for _, val := range batch {
						jsonData, err := json.Marshal(val)
						if err != nil {
							writeErr = err
							break
						}

						loc, err := storage.Write(jsonData)
						if err != nil {
							writeErr = err
							break
						}

						logIndex.Add(loc, val.Msg)
					}
				}

				// Sync segment storage before committing the WAL batch.
				if writeErr == nil {
					writeErr = storage.Sync()
				}

				if writeErr == nil {
					writeErr = walManager.Commit(batchId.String())
				}
			}

			job.Done <- writeErr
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