package logging

import (
	"os"
	"strings"
	"testing"
	"time"
)

func TestLocalTaskJournal(t *testing.T) {
	// Create a test journal
	journal, err := NewLocalTaskJournal("test-task")
	if err != nil {
		t.Fatalf("Failed to create journal: %v", err)
	}
	defer journal.Close()

	// Verify the journal file was created
	if _, err := os.Stat(journal.GetFilePath()); os.IsNotExist(err) {
		t.Error("Journal file was not created")
	}

	// Test appending to journal
	testMessage := "TEST: key=test value=data source=src tuple_id=123"
	err = journal.AppendToJournal(testMessage)
	if err != nil {
		t.Fatalf("Failed to append to journal: %v", err)
	}

	// Close and reopen to ensure data is flushed
	journal.Close()

	// Read the journal file and verify contents
	content, err := os.ReadFile(journal.GetFilePath())
	if err != nil {
		t.Fatalf("Failed to read journal file: %v", err)
	}

	contentStr := string(content)

	// Check that the message is in the file
	if !strings.Contains(contentStr, testMessage) {
		t.Errorf("Journal does not contain expected message. Content: %s", contentStr)
	}

	// Check that timestamp is present
	if !strings.Contains(contentStr, "[") || !strings.Contains(contentStr, "]") {
		t.Error("Journal entry does not contain timestamp brackets")
	}
}

func TestLocalTaskJournalMultipleEntries(t *testing.T) {
	// Clean up any existing journal file
	os.Remove("/tmp/rainstorm-logs/multi-test.journal")

	journal, err := NewLocalTaskJournal("multi-test")
	if err != nil {
		t.Fatalf("Failed to create journal: %v", err)
	}
	defer journal.Close()
	defer os.Remove(journal.GetFilePath()) // Clean up after test

	// Add multiple entries
	entries := []string{
		"INPUT: key=a value=1 source=src1 tuple_id=1",
		"OUTPUT: key=b value=2 source=src2 tuple_id=2",
		"INPUT: key=c value=3 source=src3 tuple_id=3",
	}

	for _, entry := range entries {
		err := journal.AppendToJournal(entry)
		if err != nil {
			t.Fatalf("Failed to append entry '%s': %v", entry, err)
		}
	}

	// Close to flush
	journal.Close()

	// Read and verify all entries are present
	content, err := os.ReadFile(journal.GetFilePath())
	if err != nil {
		t.Fatalf("Failed to read journal file: %v", err)
	}

	contentStr := string(content)
	lines := strings.Split(strings.TrimSpace(contentStr), "\n")

	if len(lines) != len(entries) {
		t.Errorf("Expected %d entries, got %d. Content: %s", len(entries), len(lines), contentStr)
	}

	for i, entry := range entries {
		if !strings.Contains(lines[i], entry) {
			t.Errorf("Line %d does not contain expected entry '%s'. Line: %s", i, entry, lines[i])
		}
	}
}

func TestLocalTaskJournalTimestampFormat(t *testing.T) {
	// Clean up any existing journal file
	os.Remove("/tmp/rainstorm-logs/timestamp-test.journal")

	journal, err := NewLocalTaskJournal("timestamp-test")
	if err != nil {
		t.Fatalf("Failed to create journal: %v", err)
	}
	defer journal.Close()
	defer os.Remove(journal.GetFilePath()) // Clean up after test

	before := time.Now()
	err = journal.AppendToJournal("TIMESTAMP TEST")
	if err != nil {
		t.Fatalf("Failed to append: %v", err)
	}
	after := time.Now()

	journal.Close()

	content, err := os.ReadFile(journal.GetFilePath())
	if err != nil {
		t.Fatalf("Failed to read journal file: %v", err)
	}

	contentStr := string(content)

	// Extract timestamp from the line
	// Format: [timestamp] message\n
	if len(contentStr) < 30 { // Minimum length for timestamp + message
		t.Error("Journal entry too short")
	}

	if contentStr[0] != '[' {
		t.Error("Journal entry does not start with timestamp bracket")
	}

	// Find the closing bracket
	bracketEnd := strings.Index(contentStr, "] ")
	if bracketEnd == -1 {
		t.Error("Journal entry does not contain closing timestamp bracket")
	}

	timestampStr := contentStr[1:bracketEnd]
	parsedTime, err := time.Parse(time.RFC3339Nano, timestampStr)
	if err != nil {
		t.Errorf("Invalid timestamp format: %s, error: %v", timestampStr, err)
	}

	if parsedTime.Before(before) || parsedTime.After(after) {
		t.Errorf("Timestamp %v is not within expected range [%v, %v]", parsedTime, before, after)
	}
}

func TestWALWorkflow(t *testing.T) {
	// Clean up any existing journal file
	os.Remove("/tmp/rainstorm-logs/wal-workflow-test.journal")

	journal, err := NewLocalTaskJournal("wal-workflow-test")
	if err != nil {
		t.Fatalf("Failed to create journal: %v", err)
	}
	defer journal.Close()
	defer os.Remove(journal.GetFilePath()) // Clean up after test

	inputID := int64(100)
	outputID := int64(200)

	// Simulate the WAL workflow: START -> EMIT -> ACK_RCVD -> END
	inputPayload := `{"key":"test","value":"data","source_task_id":"upstream"}`
	outputPayload := `{"key":"processed","value":"result","source_task_id":"executor"}`

	// 1. Write START entry
	err = journal.AppendWAL("START", inputID, 0, inputPayload)
	if err != nil {
		t.Fatalf("Failed to write START: %v", err)
	}

	// 2. Write EMIT entry (output from input)
	err = journal.AppendWAL("EMIT", outputID, inputID, outputPayload)
	if err != nil {
		t.Fatalf("Failed to write EMIT: %v", err)
	}

	// 3. Write ACK_RCVD entry (output acknowledged)
	err = journal.AppendWAL("ACK_RCVD", outputID, 0, "")
	if err != nil {
		t.Fatalf("Failed to write ACK_RCVD: %v", err)
	}

	// 4. Write END entry (input completed)
	err = journal.AppendWAL("END", inputID, 0, "")
	if err != nil {
		t.Fatalf("Failed to write END: %v", err)
	}

	// Flush and read the journal
	journal.Flush()
	content, err := os.ReadFile(journal.GetFilePath())
	if err != nil {
		t.Fatalf("Failed to read journal: %v", err)
	}

	contentStr := string(content)
	lines := strings.Split(strings.TrimSpace(contentStr), "\n")

	if len(lines) != 4 {
		t.Errorf("Expected 4 WAL entries, got %d. Content: %s", len(lines), contentStr)
	}

	// Verify each entry
	expectedOps := []string{"START", "EMIT", "ACK_RCVD", "END"}
	for i, expectedOp := range expectedOps {
		if !strings.Contains(lines[i], `"op":"`+expectedOp+`"`) {
			t.Errorf("Line %d does not contain operation %s. Line: %s", i, expectedOp, lines[i])
		}
	}

	// Verify parent relationships
	if !strings.Contains(lines[1], `"parent_id":100`) { // EMIT should have parent_id
		t.Errorf("EMIT entry missing parent_id. Line: %s", lines[1])
	}

	// Verify data payloads (JSON will be escaped in the data field)
	if !strings.Contains(lines[0], `\"key\":\"test\"`) {
		t.Errorf("START entry missing input payload. Line: %s", lines[0])
	}
	if !strings.Contains(lines[1], `\"key\":\"processed\"`) {
		t.Errorf("EMIT entry missing output payload. Line: %s", lines[1])
	}
}
