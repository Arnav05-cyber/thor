package main

import (
	"compress/gzip"
	"encoding/json"
	"fmt"
	"net/http"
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
	Ts     string            `json:"ts"`
	Labels map[string]string `json:"labels"`
	Msg    string            `json:"msg"`
	StreamID string `json:"stream_id"`
}

var logIndex = NewInvertedIndex()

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
		fmt.Println("Error in creating wal file")
		return
	}

	defer walManager.Close()

	uncommitedBatches, err := walManager.Recover()
	if err != nil {
		fmt.Println("Error in recovering")
		return
	}

	for _, batch := range uncommitedBatches {
		for _, log := range batch.Payload {
			jsonData, err := json.Marshal(log)
			if err != nil {
				return 
			}
			_, err := storage.Write(jsonData)
			if err != nil {
				return
			}
		}

		if err := storage.Sync(); err != nil {
			return
		}

		if err := walManager.Commit(batch.BatchID.String()); err != nil {
        fmt.Println("Error committing recovered batch:", err)
        return
    }
	}

	if err := logIndex.Rebuild("data"); err != nil {
		fmt.Println("Failed to rebuild index:", err)
	}

	logChannel := make(chan WriteJob, 100)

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
			batchId, err := walManager.Append(batch)
			if err != nil {
				writeErr = err
			}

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

			if writeErr == nil {
				writeErr = storage.Sync()
			}

			if writeErr == nil {
				writeErr = walManager.Commit(batchId)
			}
		}

		job.Done <- writeErr
	}
}()

	http.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "Only get method is allowed", http.StatusMethodNotAllowed)
			return
		}

		fmt.Println("Health check ok!")
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("ok"))
	})

	http.HandleFunc("/thor/api/v1/query_range", handleQueryRange)

	http.HandleFunc("/thor/api/v1/push", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Only post is allowed", http.StatusMethodNotAllowed)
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
				http.Error(w, "Invalid json", http.StatusBadRequest)
				return
			}
		} else {
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				http.Error(w, "Invalid Json", http.StatusBadRequest)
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
			w.Write([]byte("ok"))
		default:
			http.Error(w, "Queue full, try again", http.StatusServiceUnavailable)
		}
	})

	fmt.Println("Ingestion server running on http://localhost:8080")
	if err := http.ListenAndServe(":8080", nil); err != nil {
		fmt.Println("Server error:", err)
	}
}