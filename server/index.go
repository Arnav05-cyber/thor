package main

import (
	"bufio"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"unicode"
)

type InvertedIndex struct {
	mu     sync.RWMutex
	words  map[string][]LogLocation
	intern map[string]string
	seen   map[string]struct{}
	buf    []byte
}

func NewInvertedIndex() *InvertedIndex {
	return &InvertedIndex{
		words:  make(map[string][]LogLocation),
		intern: make(map[string]string),
		seen:   make(map[string]struct{}, 32),
		buf:    make([]byte, 0, 64),
	}
}

func (idx *InvertedIndex) addToken(loc LogLocation) {
	if len(idx.buf) == 0 {
		return
	}
	word, exists := idx.intern[string(idx.buf)]
	if !exists {
		word = string(idx.buf)
		idx.intern[word] = word
	}
	if _, ok := idx.seen[word]; ok {
		idx.buf = idx.buf[:0]
		return
	}
	idx.seen[word] = struct{}{}
	idx.words[word] = append(idx.words[word], loc)
	idx.buf = idx.buf[:0]
}

func (idx *InvertedIndex) Add(loc LogLocation, msg string) {
	idx.mu.Lock()
	defer idx.mu.Unlock()

	clear(idx.seen)
	idx.buf = idx.buf[:0]

	for i := 0; i < len(msg); i++ {
		b := msg[i]
		if b < 128 {
			if (b >= 'a' && b <= 'z') || (b >= '0' && b <= '9') {
				idx.buf = append(idx.buf, b)
			} else if b >= 'A' && b <= 'Z' {
				idx.buf = append(idx.buf, b+('a'-'A'))
			} else {
				idx.addToken(loc)
			}
			continue
		}

		idx.addToken(loc)
		for _, r := range msg[i:] {
			if unicode.IsLetter(r) || unicode.IsNumber(r) {
				idx.buf = append(idx.buf, []byte(string(unicode.ToLower(r)))...)
			} else {
				idx.addToken(loc)
			}
		}
		break
	}
	idx.addToken(loc)
}

func (idx *InvertedIndex) Search(word string) []LogLocation {
	idx.mu.RLock()
	defer idx.mu.RUnlock()

	return idx.words[strings.ToLower(word)]
}

func (idx *InvertedIndex) Rebuild(dir string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}

	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}

		if !strings.HasSuffix(entry.Name(), ".jsonl") {
			continue
		}

		fullPath := filepath.Join(dir, entry.Name())

		file, err := os.Open(fullPath)
		if err != nil {
			return err
		}

		var offset int64
		scanner := bufio.NewScanner(file)
		for scanner.Scan() {
			lineBytes := scanner.Bytes()
			var stored StoredLog
			if err := json.Unmarshal(lineBytes, &stored); err == nil {
				idx.Add(LogLocation{
					Segment: entry.Name(),
					Offset:  offset,
				}, stored.Msg)
			}
			offset += int64(len(lineBytes) + 1)
		}
		file.Close()
		if err := scanner.Err(); err != nil {
			return err
		}
	}
	return nil
}