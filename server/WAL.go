
package main

import (
	"bufio"
	"encoding/json"
	"os"
	"sync"
	"time"

	"github.com/google/uuid"
)

type RecordType string

const (
	RecordTypeBatch  RecordType = "BATCH"
	RecordTypeCommit RecordType = "COMMIT"
)

type WALRecord struct {
	BatchID   uuid.UUID
	CreatedAt time.Time
	Payload   []StoredLog
	Type      RecordType
}

type WALManager struct {
	rw         sync.Mutex
	FilePath   string
	FileHandle *os.File
}

func NewWalManager(filePath string) (*WALManager, error) {
	f, err := os.OpenFile(filePath, os.O_APPEND|os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		return nil, err
	}

	return &WALManager{
		FilePath:   filePath,
		FileHandle: f,
	}, nil
}

func (wm *WALManager) Close() error {
	wm.rw.Lock()
	defer wm.rw.Unlock()

	return wm.FileHandle.Close()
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

	jsonData, err := json.Marshal(walRecord)
	if err != nil {
		return err
	}

	jsonData = append(jsonData, '\n')

	if _, err := wm.FileHandle.Write(jsonData); err != nil {
		return err
	}

	return wm.FileHandle.Sync()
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

	jsonData, err := json.Marshal(walRecord)
	if err != nil {
		return err
	}

	jsonData = append(jsonData, '\n')

	if _, err := wm.FileHandle.Write(jsonData); err != nil {
		return err
	}

	return wm.FileHandle.Sync()
}

func (wm *WALManager) Recover() ([]WALRecord, error) {
	wm.rw.Lock()
	defer wm.rw.Unlock()

	_, err := wm.FileHandle.Seek(0, 0)
	if err != nil {
		return nil, err
	}

	pendingBatches := make(map[uuid.UUID]WALRecord)

	scanner := bufio.NewScanner(wm.FileHandle)

	for scanner.Scan() {
		var record WALRecord

		line := scanner.Bytes()
		if err := json.Unmarshal(line, &record); err != nil {
			return nil, err
		}

		if record.Type == RecordTypeBatch {
			pendingBatches[record.BatchID] = record
		}

		if record.Type == RecordTypeCommit {
			delete(pendingBatches, record.BatchID)
		}
	}

	if scannerErr := scanner.Err(); scannerErr != nil {
		return nil, scannerErr
	}

	var uncommitted []WALRecord

	for _, record := range pendingBatches {
		uncommitted = append(uncommitted, record)
	}

	return uncommitted, nil
}
