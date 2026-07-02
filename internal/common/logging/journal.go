package logging

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"
)

// WALEntry represents a Write-Ahead Log entry for tuple processing
type WALEntry struct {
	Operation string    `json:"op"` // "EMIT", "START", "ACK_RCVD", "END"
	TupleID   int64     `json:"tuple_id"`
	ParentID  int64     `json:"parent_id,omitempty"` // For tracking input->output relationships
	Data      string    `json:"data,omitempty"`      // Optional: tuple data for debugging
	Timestamp time.Time `json:"ts"`
}

// TaskJournal provides an interface for journaling task execution events,
// particularly tuple processing activities. This abstracts away the storage
// backend (local files, HyDFS, etc.) and provides a simple append-only API.
type TaskJournal interface {
	// AppendToJournal appends a message to the task's journal
	AppendToJournal(message string) error

	// AppendWAL appends a structured WAL entry for tuple processing
	AppendWAL(op string, tupleID int64, parentID int64, payload string) error

	// AppendWALWithBlockingFlush appends a structured WAL entry with blocking flush
	// This ensures the data is physically written to disk before returning
	AppendWALWithBlockingFlush(op string, tupleID int64, parentID int64, payload string) error

	// ParseJournal reads and parses WAL entries from a journal file
	ParseJournal(filePath string) ([]WALEntry, error)

	// GetFilePath returns the journal file path (for testing/debugging)
	GetFilePath() string

	// Flush ensures all buffered data is written to disk
	Flush() error

	// Close closes the journal and cleans up resources
	Close() error
}

// LocalTaskJournal implements TaskJournal using local file storage.
// It creates journal files in /tmp/rainstorm-logs/{taskID}.journal
// This implementation is LOCK-FREE for append operations.
// POSIX guarantees that write() calls up to PIPE_BUF (4KB on Linux) are atomic.
// Each WAL entry is written as a single atomic write (JSON + newline combined).
type LocalTaskJournal struct {
	taskID   string
	file     *os.File
	filePath string
	closed   atomic.Bool // Atomic flag for closed state (lock-free check)
	closeMu  sync.Mutex  // Only used for Close() to prevent double-close
}

// NewLocalTaskJournal creates a new LocalTaskJournal for the given task ID
// shouldWipe: true to clear existing file content (new tasks), false to preserve (rescheduled tasks)
func NewLocalTaskJournal(taskID string, shouldWipe bool) (*LocalTaskJournal, error) {
	// Create log directory
	logDir := "/tmp/rainstorm-logs"
	if mkdirErr := os.MkdirAll(logDir, 0755); mkdirErr != nil {
		return nil, fmt.Errorf("failed to create journal directory: %v", mkdirErr)
	}

	// Create journal file path
	journalPath := filepath.Join(logDir, fmt.Sprintf("%s.journal", taskID))

	// Open journal file with appropriate flags based on shouldWipe
	var fileFlags int
	if shouldWipe {
		// Clear existing content for new tasks
		fileFlags = os.O_CREATE | os.O_WRONLY | os.O_TRUNC
	} else {
		// Preserve existing content for rescheduled tasks
		fileFlags = os.O_CREATE | os.O_WRONLY | os.O_APPEND
	}

	file, openErr := os.OpenFile(journalPath, fileFlags, 0644)
	if openErr != nil {
		return nil, fmt.Errorf("failed to create journal file: %v", openErr)
	}

	return &LocalTaskJournal{
		taskID:   taskID,
		file:     file,
		filePath: journalPath,
	}, nil
}

// AppendToJournal appends a timestamped message to the journal
// LOCK-FREE: Uses single atomic write
func (j *LocalTaskJournal) AppendToJournal(message string) error {
	// Lock-free closed check
	if j.closed.Load() {
		return fmt.Errorf("journal is closed")
	}

	// Format: [timestamp] message\n - single string for atomic write
	timestamp := time.Now().Format(time.RFC3339Nano)
	entry := fmt.Sprintf("[%s] %s\n", timestamp, message)

	// Single atomic write (POSIX guarantees atomicity for writes < PIPE_BUF)
	_, err := j.file.WriteString(entry)
	if err != nil {
		return fmt.Errorf("failed to write to journal: %v", err)
	}

	// Sync is already serialized by kernel
	return j.file.Sync()
}

// AppendWAL appends a structured WAL entry for tuple processing
// LOCK-FREE: Uses single atomic write (JSON + newline combined)
func (j *LocalTaskJournal) AppendWAL(op string, tupleID int64, parentID int64, payload string) error {
	// Lock-free closed check
	if j.closed.Load() {
		return fmt.Errorf("journal is closed")
	}

	// Create WAL entry
	entry := WALEntry{
		Operation: op,
		TupleID:   tupleID,
		ParentID:  parentID,
		Data:      payload,
		Timestamp: time.Now(),
	}

	// Marshal to JSON
	jsonData, err := json.Marshal(entry)
	if err != nil {
		return fmt.Errorf("failed to marshal WAL entry: %v", err)
	}

	// Append newline to create single atomic write buffer
	// POSIX guarantees write() atomicity for buffers < PIPE_BUF (4KB on Linux)
	line := append(jsonData, '\n')

	// Single atomic write - no lock needed!
	_, err = j.file.Write(line)
	if err != nil {
		return fmt.Errorf("failed to write WAL entry: %v", err)
	}

	// Sync is already serialized by kernel
	return j.file.Sync()
}

// AppendWALWithBlockingFlush appends a structured WAL entry with blocking flush
// LOCK-FREE: Uses single atomic write (JSON + newline combined)
// This ensures the data is physically written to disk before returning
func (j *LocalTaskJournal) AppendWALWithBlockingFlush(op string, tupleID int64, parentID int64, payload string) error {
	// Lock-free closed check
	if j.closed.Load() {
		return fmt.Errorf("journal is closed")
	}

	// Create WAL entry
	entry := WALEntry{
		Operation: op,
		TupleID:   tupleID,
		ParentID:  parentID,
		Data:      payload,
		Timestamp: time.Now(),
	}

	// Marshal to JSON
	jsonData, err := json.Marshal(entry)
	if err != nil {
		return fmt.Errorf("failed to marshal WAL entry: %v", err)
	}

	// Append newline to create single atomic write buffer
	line := append(jsonData, '\n')

	// Single atomic write - no lock needed!
	_, err = j.file.Write(line)
	if err != nil {
		return fmt.Errorf("failed to write WAL entry: %v", err)
	}

	// Block until data is physically written with retries
	// fsync() is already serialized by the kernel per-file-descriptor
	maxRetries := 3
	for i := 0; i < maxRetries; i++ {
		if err := j.file.Sync(); err == nil {
			return nil
		}
		// Exponential backoff
		time.Sleep(time.Duration(i+1) * 100 * time.Millisecond)
	}
	return fmt.Errorf("failed to flush WAL entry after %d retries", maxRetries)
}

// Flush ensures all buffered data is written to disk
// LOCK-FREE: fsync is already serialized by kernel
func (j *LocalTaskJournal) Flush() error {
	if j.closed.Load() {
		return fmt.Errorf("journal is closed")
	}
	return j.file.Sync()
}

// Close closes the journal file
// This is the ONLY operation that requires a mutex (to prevent double-close)
func (j *LocalTaskJournal) Close() error {
	j.closeMu.Lock()
	defer j.closeMu.Unlock()

	// Atomically mark as closed
	if j.closed.Swap(true) {
		// Already closed
		return nil
	}

	if j.file != nil {
		err := j.file.Close()
		j.file = nil
		return err
	}
	return nil
}

// GetFilePath returns the journal file path (for testing/debugging)
func (j *LocalTaskJournal) GetFilePath() string {
	return j.filePath
}

// WriteAckRcvd writes an ACK_RCVD entry to the journal
func (j *LocalTaskJournal) WriteAckRcvd(outputID int64) error {
	return j.AppendWAL("ACK_RCVD", outputID, 0, "")
}

// WriteEnd writes an END entry to the journal
func (j *LocalTaskJournal) WriteEnd(inputID int64) error {
	return j.AppendWAL("END", inputID, 0, "")
}

// ParseJournal reads and parses WAL entries from a journal file
func (j *LocalTaskJournal) ParseJournal(filePath string) ([]WALEntry, error) {
	file, err := os.Open(filePath)
	if err != nil {
		return nil, fmt.Errorf("failed to open journal file %s: %v", filePath, err)
	}
	defer file.Close()

	var entries []WALEntry
	scanner := bufio.NewScanner(file)

	for scanner.Scan() {
		line := scanner.Text()
		if line == "" {
			continue
		}

		// Parse JSON line into WALEntry
		var entry WALEntry
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			return nil, fmt.Errorf("failed to parse WAL entry: %v", err)
		}
		entries = append(entries, entry)
	}

	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("error reading journal file: %v", err)
	}

	return entries, nil
}

// GetJournalPath converts a logfile name to full path
func (j *LocalTaskJournal) GetJournalPath(logfileName string) string {
	if logfileName == "" {
		return ""
	}
	return filepath.Join("/tmp/rainstorm-logs", logfileName+".journal")
}

// GetIncompleteInputs returns input IDs that have START but no END entries
func GetIncompleteInputs(entries []WALEntry) []int64 {
	startEntries := make(map[int64]bool)
	endEntries := make(map[int64]bool)

	for _, entry := range entries {
		switch entry.Operation {
		case "START":
			startEntries[entry.TupleID] = true
		case "END":
			endEntries[entry.TupleID] = true
		}
	}

	var incomplete []int64
	for inputID := range startEntries {
		if !endEntries[inputID] {
			incomplete = append(incomplete, inputID)
		}
	}

	return incomplete
}

// GetPendingOutputs returns output IDs that have EMIT but no ACK_RCVD entries
func GetPendingOutputs(entries []WALEntry) []int64 {
	emitEntries := make(map[int64]bool)
	ackEntries := make(map[int64]bool)

	for _, entry := range entries {
		switch entry.Operation {
		case "EMIT":
			emitEntries[entry.TupleID] = true
		case "ACK_RCVD":
			ackEntries[entry.TupleID] = true
		}
	}

	var pending []int64
	for outputID := range emitEntries {
		if !ackEntries[outputID] {
			pending = append(pending, outputID)
		}
	}

	return pending
}

// ReconstructProcessedSet builds ProcessedSet from END entries
func ReconstructProcessedSet(entries []WALEntry) map[int64]bool {
	processedSet := make(map[int64]bool)

	for _, entry := range entries {
		if entry.Operation == "END" {
			processedSet[entry.TupleID] = true
		}
	}

	return processedSet
}

// GetEntryData returns the Data field for a specific tuple ID and operation type
// Returns empty string if not found
func GetEntryData(entries []WALEntry, tupleID int64, operation string) string {
	for _, entry := range entries {
		if entry.TupleID == tupleID && entry.Operation == operation {
			return entry.Data
		}
	}
	return ""
}

// GetEmitEntryData returns the Data field for an EMIT entry with the specified tuple ID
func GetEmitEntryData(entries []WALEntry, outputID int64) string {
	return GetEntryData(entries, outputID, "EMIT")
}

// GetStartEntryData returns the Data field for a START entry with the specified tuple ID
func GetStartEntryData(entries []WALEntry, inputID int64) string {
	return GetEntryData(entries, inputID, "START")
}

// GetEmitParentID returns the parent ID for an EMIT entry with the specified tuple ID
func GetEmitParentID(entries []WALEntry, outputID int64) int64 {
	for _, entry := range entries {
		if entry.TupleID == outputID && entry.Operation == "EMIT" {
			return entry.ParentID
		}
	}
	return 0
}

