package hydfs

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"go.uber.org/zap"
	"mp4/internal/common/logging"
)

// HyDFSSink provides simple output to HyDFS
type HyDFSSink struct {
	client    HyDFSClient
	hydfsFile string
	tempFile  string
}

// NewHyDFSSink creates a new HyDFS sink
func NewHyDFSSink(hydfsFile string) *HyDFSSink {
	return &HyDFSSink{
		client:    GetHyDFSClient(),
		hydfsFile: hydfsFile,
		tempFile:  filepath.Join(os.TempDir(), fmt.Sprintf("hydfs_sink_%d", time.Now().Unix())),
	}
}

// WriteTuple writes a single tuple to HyDFS immediately
func (h *HyDFSSink) WriteTuple(ctx context.Context, tuple string) error {
		logging.GetLogger().With(zap.String("component", "network")).Debug("Writing tuple to HyDFS",
		zap.String("hydfs_file", h.hydfsFile),
		zap.String("tuple", tuple))

	// Write tuple to temp file
	if err := os.WriteFile(h.tempFile, []byte(tuple+"\n"), 0644); err != nil {
		logging.GetLogger().With(zap.String("component", "network")).Error("Failed to write to temp file", 
			zap.String("temp_file", h.tempFile),
			zap.Error(err))
		return fmt.Errorf("failed to write to temp file: %v", err)
	}

	// Try to append to HyDFS
	appendErr := h.client.Append(ctx, h.tempFile, h.hydfsFile)

	// If append fails because file doesn't exist, try create
	if appendErr != nil {
		exists, _ := h.client.Exists(ctx, h.hydfsFile)
		if !exists {
			appendErr = h.client.Create(ctx, h.tempFile, h.hydfsFile)
		}
	}

	if appendErr != nil {
		logging.GetLogger().With(zap.String("component", "network")).Error("Failed to write to HyDFS", 
			zap.String("hydfs_file", h.hydfsFile),
			zap.Error(appendErr))
		return fmt.Errorf("failed to write to HyDFS: %v", appendErr)
	}

	// Clean up temp file
	os.Remove(h.tempFile)

	logging.GetLogger().With(zap.String("component", "network")).Debug("Successfully wrote tuple to HyDFS", 
		zap.String("hydfs_file", h.hydfsFile))
	return nil
}

// Close finalizes the sink
func (h *HyDFSSink) Close(ctx context.Context) error {
	// Clean up temp file
	os.Remove(h.tempFile)
	logging.GetLogger().With(zap.String("component", "network")).Debug("Closed sink", 
		zap.String("hydfs_file", h.hydfsFile))
	return nil
}
