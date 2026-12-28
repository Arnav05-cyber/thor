package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

type segReader struct {
	file *os.File
	br   *bufio.Reader
	pos  int64
}

func handleQueryRange(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "405 method not allowed", http.StatusMethodNotAllowed)
		return
	}

	level := r.URL.Query().Get("level")
	q := strings.TrimSpace(r.URL.Query().Get("q"))
	logqlRaw := strings.TrimSpace(r.URL.Query().Get("query"))

	var lql LogQLQuery
	if logqlRaw != "" {
		parsed, err := ParseLogQL(logqlRaw)
		if err != nil {
			http.Error(w, "Invalid LogQL query: "+err.Error(), http.StatusBadRequest)
			return
		}
		lql = parsed
		// If no explicit q= was given, use |= terms to drive the inverted index
		if q == "" {
			q = lql.PositiveTerms()
		}
		// Promote positive level="..." selector to the fast byte pre-filter
		if level == "" {
			for _, m := range lql.Labels {
				if m.Key == "level" && !m.Neg {
					level = m.Value
					break
				}
			}
		}
	}

	startStr := r.URL.Query().Get("start")
	endStr := r.URL.Query().Get("end")

	var startNs, endNs int64
	var hasStart, hasEnd bool

	if startStr != "" {
		val, err := strconv.ParseInt(startStr, 10, 64)
		if err != nil {
			http.Error(w, "Invalid start timestamp", http.StatusBadRequest)
			return
		}
		startNs = val
		hasStart = true
	}

	if endStr != "" {
		val, err := strconv.ParseInt(endStr, 10, 64)
		if err != nil {
			http.Error(w, "Invalid end timestamp", http.StatusBadRequest)
			return
		}
		endNs = val
		hasEnd = true
	}

	var levelNeedle []byte
	if level != "" {
		levelNeedle = []byte(`"level":"` + level + `"`)
	}

	matchesFilters := func(entry StoredLog) bool {
		if level != "" && entry.Labels["level"] != level {
			return false
		}
		if !lql.MatchesLabels(entry.Labels) {
			return false
		}
		if !lql.MatchesLine(entry.Msg) {
			return false
		}
		if hasStart || hasEnd {
			logTs, err := strconv.ParseInt(entry.Ts, 10, 64)
			if err != nil {
				return false
			}
			if hasStart && logTs < startNs {
				return false
			}
			if hasEnd && logTs > endNs {
				return false
			}
		}
		return true
	}

	results := []StoredLog{}

	if q != "" {
		locs := logIndex.SearchAll(q)

		openSegs := make(map[string]*segReader)
		defer func() {
			for _, sr := range openSegs {
				sr.file.Close()
			}
		}()

		bufSize := 32 * 1024
		if len(locs) < 16 {
			bufSize = 4 * 1024
		}

		for _, loc := range locs {
			sr, ok := openSegs[loc.Segment]
			if !ok {
				fullPath := filepath.Join("data", loc.Segment)
				f, err := os.Open(fullPath)
				if err != nil {
					continue
				}
				sr = &segReader{
					file: f,
					br:   bufio.NewReaderSize(f, bufSize),
					pos:  0,
				}
				openSegs[loc.Segment] = sr
			}

			gap := loc.Offset - sr.pos
			if gap > 0 && gap <= int64(bufSize) {
				n, err := sr.br.Discard(int(gap))
				sr.pos += int64(n)
				if err != nil {
					continue
				}
			} else if gap != 0 {
				if _, err := sr.file.Seek(loc.Offset, io.SeekStart); err != nil {
					continue
				}
				sr.br.Reset(sr.file)
				sr.pos = loc.Offset
			}

			line, err := sr.br.ReadSlice('\n')
			if err == bufio.ErrBufferFull {
				line, err = sr.br.ReadBytes('\n')
			}
			sr.pos += int64(len(line))
			if err != nil && err != io.EOF {
				continue
			}

			if levelNeedle != nil && !bytes.Contains(line, levelNeedle) {
				continue
			}

			var entry StoredLog
			if err := json.Unmarshal(line, &entry); err != nil {
				continue
			}

			if matchesFilters(entry) {
				results = append(results, entry)
			}
		}
	} else {
		entries, err := os.ReadDir("data")
		if err != nil {
			if !os.IsNotExist(err) {
				http.Error(w, "Failed to read data directory", http.StatusInternalServerError)
				return
			}
		} else {
			for _, dirEntry := range entries {
				name := dirEntry.Name()
				if dirEntry.IsDir() || !strings.HasSuffix(name, ".jsonl") || name == "wal.jsonl" {
					continue
				}

				file, err := os.Open(filepath.Join("data", name))
				if err != nil {
					continue
				}

				scanner := bufio.NewScanner(file)
				for scanner.Scan() {
					line := scanner.Bytes()
					if levelNeedle != nil && !bytes.Contains(line, levelNeedle) {
						continue
					}

					var entry StoredLog
					if err := json.Unmarshal(line, &entry); err != nil {
						continue
					}

					if matchesFilters(entry) {
						results = append(results, entry)
					}
				}
				file.Close()
			}
		}
	}

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(results); err != nil {
		http.Error(w, "Failed to encode response", http.StatusInternalServerError)
	}
}