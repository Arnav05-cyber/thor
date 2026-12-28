package main

import (
	"bufio"
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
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

func tokenizeQuery(text string) []string {
	return strings.FieldsFunc(strings.ToLower(text), func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsNumber(r)
	})
}

func (idx *InvertedIndex) Search(word string) []LogLocation {
	idx.mu.RLock()
	defer idx.mu.RUnlock()

	return idx.words[strings.ToLower(word)]
}

func compareLoc(a, b LogLocation) int {
	if a.Segment < b.Segment {
		return -1
	}
	if a.Segment > b.Segment {
		return 1
	}
	if a.Offset < b.Offset {
		return -1
	}
	if a.Offset > b.Offset {
		return 1
	}
	return 0
}

func intersectSorted(a, b []LogLocation) []LogLocation {
	out := make([]LogLocation, 0, min(len(a), len(b)))
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		cmp := compareLoc(a[i], b[j])
		if cmp == 0 {
			out = append(out, a[i])
			i++
			j++
		} else if cmp < 0 {
			i++
		} else {
			j++
		}
	}
	return out
}

func (idx *InvertedIndex) SearchAll(query string) []LogLocation {
	terms := tokenizeQuery(query)
	if len(terms) == 0 {
		return nil
	}

	unique := make([]string, 0, len(terms))
	seen := make(map[string]struct{}, len(terms))
	for _, t := range terms {
		if _, ok := seen[t]; !ok {
			seen[t] = struct{}{}
			unique = append(unique, t)
		}
	}

	idx.mu.RLock()
	defer idx.mu.RUnlock()

	if len(unique) == 1 {
		locs := idx.words[unique[0]]
		out := make([]LogLocation, len(locs))
		copy(out, locs)
		return out
	}

	lists := make([][]LogLocation, 0, len(unique))
	for _, term := range unique {
		locs := idx.words[term]
		if len(locs) == 0 {
			return nil
		}
		lists = append(lists, locs)
	}

	// Shortest posting list first to minimise intersection work
	sort.Slice(lists, func(i, j int) bool {
		return len(lists[i]) < len(lists[j])
	})

	cur := lists[0]
	for _, next := range lists[1:] {
		cur = intersectSorted(cur, next)
		if len(cur) == 0 {
			return nil
		}
	}

	// Copy only if cur still points directly to an internal slice (shouldn't happen with len(unique) > 1)
	return cur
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

		if !strings.HasSuffix(entry.Name(), ".jsonl") || entry.Name() == "wal.jsonl" {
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