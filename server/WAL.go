package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"os"
	"sync"
	"time"

	"github.com/google/uuid"
)

const (
	RecordTypeBatch  = "BATCH"
	RecordTypeCommit = "COMMIT"
)

var walBufPool = sync.Pool{
	New: func() any {
		return new(bytes.Buffer)
	},
}

type WALRecord struct {
	BatchID   uuid.UUID   `json:"batch_id"`
	CreatedAt time.Time   `json:"created_at,omitempty"`
	Payload   []StoredLog `json:"payload,omitempty"`
	Type      string      `json:"type"`
}

type WALManager struct {
	FileHandle *os.File
	FilePath   string
	rw         sync.RWMutex
}

func NewWalManager(filePath string) (*WALManager, error) {
	file, err := os.OpenFile(filePath, os.O_CREATE|os.O_APPEND|os.O_RDWR, 0644)
	if err != nil {
		return nil, err
	}

	return &WALManager{
		FileHandle: file,
		FilePath:   filePath,
	}, nil
}

func (wm *WALManager) Close() error {
	wm.rw.Lock()
	defer wm.rw.Unlock()

	if wm.FileHandle == nil {
		return nil
	}
	return wm.FileHandle.Close()
}

func (wm *WALManager) Sync() error {
	wm.rw.Lock()
	defer wm.rw.Unlock()

	if wm.FileHandle == nil {
		return nil
	}
	return wm.FileHandle.Sync()
}

func (wm *WALManager) Append(batchId uuid.UUID, storedLog []StoredLog) error {
	wm.rw.Lock()
	defer wm.rw.Unlock()

	walRecord := WALRecord{
		BatchID:   batchId,
		CreatedAt: time.Now(),
		Payload:   storedLog,
		Type:      RecordTypeBatch,
	}

	buf := walBufPool.Get().(*bytes.Buffer)
	buf.Reset()
	defer walBufPool.Put(buf)

	if err := json.NewEncoder(buf).Encode(walRecord); err != nil {
		return err
	}

	if _, err := wm.FileHandle.Write(buf.Bytes()); err != nil {
		return err
	}

	return wm.FileHandle.Sync()
}

func (wm *WALManager) AppendNoSync(batchId uuid.UUID, storedLog []StoredLog) error {
	wm.rw.Lock()
	defer wm.rw.Unlock()

	walRecord := WALRecord{
		BatchID:   batchId,
		CreatedAt: time.Now(),
		Payload:   storedLog,
		Type:      RecordTypeBatch,
	}

	buf := walBufPool.Get().(*bytes.Buffer)
	buf.Reset()
	defer walBufPool.Put(buf)

	if err := json.NewEncoder(buf).Encode(walRecord); err != nil {
		return err
	}

	if _, err := wm.FileHandle.Write(buf.Bytes()); err != nil {
		return err
	}

	return nil
}

func (wm *WALManager) Commit(batchId string) error {
	wm.rw.Lock()
	defer wm.rw.Unlock()

	id, err := uuid.Parse(batchId)
	if err != nil {
		return err
	}

	walRecord := WALRecord{
		BatchID: id,
		Type:    RecordTypeCommit,
	}

	buf := walBufPool.Get().(*bytes.Buffer)
	buf.Reset()
	defer walBufPool.Put(buf)

	if err := json.NewEncoder(buf).Encode(walRecord); err != nil {
		return err
	}

	if _, err := wm.FileHandle.Write(buf.Bytes()); err != nil {
		return err
	}

	return wm.FileHandle.Sync()
}

func (wm *WALManager) CommitNoSync(batchId string) error {
	wm.rw.Lock()
	defer wm.rw.Unlock()

	id, err := uuid.Parse(batchId)
	if err != nil {
		return err
	}

	walRecord := WALRecord{
		BatchID: id,
		Type:    RecordTypeCommit,
	}

	buf := walBufPool.Get().(*bytes.Buffer)
	buf.Reset()
	defer walBufPool.Put(buf)

	if err := json.NewEncoder(buf).Encode(walRecord); err != nil {
		return err
	}

	if _, err := wm.FileHandle.Write(buf.Bytes()); err != nil {
		return err
	}

	return nil
}

func (wm *WALManager) Recover() ([]WALRecord, error) {
	wm.rw.RLock()
	defer wm.rw.RUnlock()

	file, err := os.Open(wm.FilePath)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	batches := make(map[uuid.UUID]WALRecord)
	committed := make(map[uuid.UUID]bool)
	var order []uuid.UUID

	scanner := bufio.NewScanner(file)
	buf := make([]byte, 0, 1024*1024)
	scanner.Buffer(buf, 10*1024*1024)

	for scanner.Scan() {
		line := bytes.TrimSpace(scanner.Bytes())
		if len(line) == 0 {
			continue
		}

		var rec WALRecord
		if err := json.Unmarshal(line, &rec); err != nil {
			continue
		}

		switch rec.Type {
		case RecordTypeBatch:
			if _, exists := batches[rec.BatchID]; !exists {
				order = append(order, rec.BatchID)
			}
			batches[rec.BatchID] = rec
		case RecordTypeCommit:
			committed[rec.BatchID] = true
		}
	}

	if err := scanner.Err(); err != nil {
		return nil, err
	}

	var uncommitted []WALRecord
	for _, id := range order {
		if !committed[id] {
			uncommitted = append(uncommitted, batches[id])
		}
	}

	return uncommitted, nil
}