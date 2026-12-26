package main

import (
	"crypto/sha256"
	"github.com/google/uuid"
	"time"
	"sync"
	"maps"
	"slices"
)

type Stream struct {
	ID string
	Labels map[string]string
	CreatedAt time.Time
	LastSeenAt time.Time
}

type StreamManager struct {
	Streams map[[32]byte]*Stream
	rw sync.RWMutex
}

func hashLabels(labels map[string]string) [32]byte {

	h := sha256.New()

	for _, k := range slices.Sorted(maps.Keys(labels)) {
		h.Write([]byte(k))
		h.Write([]byte("="))
		h.Write([]byte(labels[k]))
		h.Write([]byte("\x00")) 
	}

	digest := h.Sum(nil)
	var sum [32]byte
	copy(sum[:], digest)
	return sum
}

func (streamManager *StreamManager) FindStream(hash [32]byte) *Stream {

	streamManager.rw.RLock()
	defer streamManager.rw.RUnlock()

	return streamManager.findStreamLocked(hash)
}

func NewStreamManager() *StreamManager {
	return &StreamManager{
		Streams: make(map[[32]byte]*Stream),
	}
}

func (streamManager *StreamManager) CreateStream(labels map[string]string) *Stream {
	streamManager.rw.Lock()
	defer streamManager.rw.Unlock()

	return streamManager.createStreamLocked(labels)
}

func (streamManager *StreamManager) createStreamLocked(labels map[string]string) *Stream{
	currentTime := time.Now()
	stream := &Stream {
		ID: uuid.NewString(),
		Labels: maps.Clone(labels),
		CreatedAt: currentTime,
		LastSeenAt: currentTime,
	}
	hashKey := hashLabels(labels)
	streamManager.Streams[hashKey] = stream

	return stream
}

func (sm *StreamManager) GetOrCreateStream(labels map[string] string) *Stream {
	sm.rw.Lock()
	defer sm.rw.Unlock()

	hashKey := hashLabels(labels)

	if ok := sm.findStreamLocked(hashKey); ok != nil {
		return ok
	}

	return sm.createStreamLocked(labels)
}

func (streamManager *StreamManager) findStreamLocked(hash [32]byte) *Stream {

	stream, ok := streamManager.Streams[hash]
	if ok {
		return stream
	}
	return nil
}


