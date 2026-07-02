package logging

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestParseJournal(t *testing.T) {
	journal, err := NewLocalTaskJournal("parse-test")
	if err != nil {
		t.Fatalf("Failed to create journal: %v", err)
	}
	defer journal.Close()
	defer os.Remove(journal.GetFilePath())

	// Create test WAL entries
	entries := []WALEntry{
		{
			Operation: "START",
			TupleID:   100,
			ParentID:  0,
			Data:      `{"key":"test","value":"data"}`,
			Timestamp: time.Now(),
		},
		{
			Operation: "EMIT",
			TupleID:   200,
			ParentID:  100,
			Data:      `{"key":"processed","value":"result"}`,
			Timestamp: time.Now(),
		},
		{
			Operation: "ACK_RCVD",
			TupleID:   200,
			ParentID:  0,
			Data:      "",
			Timestamp: time.Now(),
		},
		{
			Operation: "END",
			TupleID:   100,
			ParentID:  0,
			Data:      "",
			Timestamp: time.Now(),
		},
	}

	// Write entries to journal
	for _, entry := range entries {
		err := journal.AppendWAL(entry.Operation, entry.TupleID, entry.ParentID, entry.Data)
		if err != nil {
			t.Fatalf("Failed to write WAL entry: %v", err)
		}
	}

	// Parse the journal
	parsedEntries, err := journal.ParseJournal(journal.GetFilePath())
	if err != nil {
		t.Fatalf("Failed to parse journal: %v", err)
	}

	// Verify entries
	if len(parsedEntries) != len(entries) {
		t.Errorf("Expected %d entries, got %d", len(entries), len(parsedEntries))
	}

	for i, expected := range entries {
		actual := parsedEntries[i]
		if actual.Operation != expected.Operation {
			t.Errorf("Entry %d: expected operation %s, got %s", i, expected.Operation, actual.Operation)
		}
		if actual.TupleID != expected.TupleID {
			t.Errorf("Entry %d: expected tupleID %d, got %d", i, expected.TupleID, actual.TupleID)
		}
		if actual.ParentID != expected.ParentID {
			t.Errorf("Entry %d: expected parentID %d, got %d", i, expected.ParentID, actual.ParentID)
		}
	}
}

func TestGetIncompleteInputs(t *testing.T) {
	entries := []WALEntry{
		{Operation: "START", TupleID: 1},
		{Operation: "START", TupleID: 2},
		{Operation: "END", TupleID: 1}, // 1 is complete
		// 2 is incomplete (START but no END)
		{Operation: "START", TupleID: 3},
		{Operation: "EMIT", TupleID: 4, ParentID: 3},
		// 3 is incomplete
	}

	incomplete := GetIncompleteInputs(entries)
	expected := []int64{2, 3}

	if len(incomplete) != len(expected) {
		t.Errorf("Expected %d incomplete inputs, got %d", len(expected), len(incomplete))
	}

	for i, expectedID := range expected {
		found := false
		for _, actualID := range incomplete {
			if actualID == expectedID {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("Expected incomplete input %d not found", expectedID)
		}
	}
}

func TestGetPendingOutputs(t *testing.T) {
	entries := []WALEntry{
		{Operation: "EMIT", TupleID: 10},
		{Operation: "EMIT", TupleID: 20},
		{Operation: "ACK_RCVD", TupleID: 10}, // 10 is acknowledged
		// 20 is pending (EMIT but no ACK_RCVD)
		{Operation: "EMIT", TupleID: 30},
		// 30 is pending
	}

	pending := GetPendingOutputs(entries)
	expected := []int64{20, 30}

	if len(pending) != len(expected) {
		t.Errorf("Expected %d pending outputs, got %d", len(expected), len(pending))
	}

	for _, expectedID := range expected {
		found := false
		for _, actualID := range pending {
			if actualID == expectedID {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("Expected pending output %d not found", expectedID)
		}
	}
}

func TestReconstructProcessedSet(t *testing.T) {
	entries := []WALEntry{
		{Operation: "START", TupleID: 1},
		{Operation: "END", TupleID: 1},   // 1 is processed
		{Operation: "START", TupleID: 2}, // 2 is not processed (no END)
		{Operation: "END", TupleID: 3},   // 3 is processed
	}

	processedSet := ReconstructProcessedSet(entries)
	expected := map[int64]bool{1: true, 3: true}

	if len(processedSet) != len(expected) {
		t.Errorf("Expected %d processed entries, got %d", len(expected), len(processedSet))
	}

	for id, shouldBeProcessed := range expected {
		if processedSet[id] != shouldBeProcessed {
			t.Errorf("Tuple %d: expected processed=%v, got %v", id, shouldBeProcessed, processedSet[id])
		}
	}
}

func TestGetJournalPath(t *testing.T) {
	journal, err := NewLocalTaskJournal("path-test")
	if err != nil {
		t.Fatalf("Failed to create journal: %v", err)
	}
	defer journal.Close()

	// Test valid logfile name
	path := journal.GetJournalPath("test-log")
	expected := "/tmp/rainstorm-logs/test-log.journal"
	if path != expected {
		t.Errorf("Expected path %s, got %s", expected, path)
	}

	// Test empty logfile name
	emptyPath := journal.GetJournalPath("")
	if emptyPath != "" {
		t.Errorf("Expected empty path for empty logfile name, got %s", emptyPath)
	}
}

func TestParseJournalRecoveryScenarios(t *testing.T) {
	// Test various recovery scenarios
	scenarios := []struct {
		name     string
		entries  []WALEntry
		expected struct {
			incompleteInputs []int64
			pendingOutputs   []int64
			processedSet     map[int64]bool
		}
	}{
		{
			name: "Only START - needs reprocessing",
			entries: []WALEntry{
				{Operation: "START", TupleID: 100},
			},
			expected: struct {
				incompleteInputs []int64
				pendingOutputs   []int64
				processedSet     map[int64]bool
			}{
				incompleteInputs: []int64{100},
				pendingOutputs:   []int64{},
				processedSet:     map[int64]bool{},
			},
		},
		{
			name: "START + EMIT - needs output retransmission",
			entries: []WALEntry{
				{Operation: "START", TupleID: 100},
				{Operation: "EMIT", TupleID: 200, ParentID: 100},
			},
			expected: struct {
				incompleteInputs []int64
				pendingOutputs   []int64
				processedSet     map[int64]bool
			}{
				incompleteInputs: []int64{100},
				pendingOutputs:   []int64{200},
				processedSet:     map[int64]bool{},
			},
		},
		{
			name: "START + EMIT + ACK_RCVD - needs END marking",
			entries: []WALEntry{
				{Operation: "START", TupleID: 100},
				{Operation: "EMIT", TupleID: 200, ParentID: 100},
				{Operation: "ACK_RCVD", TupleID: 200},
			},
			expected: struct {
				incompleteInputs []int64
				pendingOutputs   []int64
				processedSet     map[int64]bool
			}{
				incompleteInputs: []int64{100},
				pendingOutputs:   []int64{},
				processedSet:     map[int64]bool{},
			},
		},
		{
			name: "START + END - idempotent",
			entries: []WALEntry{
				{Operation: "START", TupleID: 100},
				{Operation: "END", TupleID: 100},
			},
			expected: struct {
				incompleteInputs []int64
				pendingOutputs   []int64
				processedSet     map[int64]bool
			}{
				incompleteInputs: []int64{},
				pendingOutputs:   []int64{},
				processedSet:     map[int64]bool{100: true},
			},
		},
	}

	for _, scenario := range scenarios {
		t.Run(scenario.name, func(t *testing.T) {
			// Test GetIncompleteInputs
			incomplete := GetIncompleteInputs(scenario.entries)
			if len(incomplete) != len(scenario.expected.incompleteInputs) {
				t.Errorf("Expected %d incomplete inputs, got %d", len(scenario.expected.incompleteInputs), len(incomplete))
			}

			// Test GetPendingOutputs
			pending := GetPendingOutputs(scenario.entries)
			if len(pending) != len(scenario.expected.pendingOutputs) {
				t.Errorf("Expected %d pending outputs, got %d", len(scenario.expected.pendingOutputs), len(pending))
			}

			// Test ReconstructProcessedSet
			processedSet := ReconstructProcessedSet(scenario.entries)
			if len(processedSet) != len(scenario.expected.processedSet) {
				t.Errorf("Expected %d processed entries, got %d", len(scenario.expected.processedSet), len(processedSet))
			}
		})
	}
}

func TestParseJournalErrorHandling(t *testing.T) {
	journal, err := NewLocalTaskJournal("error-test")
	if err != nil {
		t.Fatalf("Failed to create journal: %v", err)
	}
	defer journal.Close()

	// Test parsing non-existent file
	_, err = journal.ParseJournal("/non/existent/file.journal")
	if err == nil {
		t.Error("Expected error when parsing non-existent file")
	}

	// Test parsing corrupted JSON
	corruptedPath := journal.GetFilePath() + ".corrupted"
	err = os.WriteFile(corruptedPath, []byte("invalid json line\n"), 0644)
	if err != nil {
		t.Fatalf("Failed to create corrupted file: %v", err)
	}
	defer os.Remove(corruptedPath)

	_, err = journal.ParseJournal(corruptedPath)
	if err == nil {
		t.Error("Expected error when parsing corrupted JSON")
	}
}
