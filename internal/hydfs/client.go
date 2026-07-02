package hydfs

import (
	"context"
	"fmt"
	"os/exec"
	"strings"
	"sync"
	"time"
)

// HyDFSClient provides basic file operations on HyDFS
type HyDFSClient interface {
	// Create creates a new file on HyDFS from a local file
	// Only the first create should succeed, subsequent ones should fail
	Create(ctx context.Context, localFile, hydfsFile string) error
	
	// Get fetches a file from HyDFS to a local file
	Get(ctx context.Context, hydfsFile, localFile string) error
	
	// Append appends the contents of a local file to the end of a file on HyDFS
	// Requires that the destination file already exists in HyDFS
	Append(ctx context.Context, localFile, hydfsFile string) error
	
	// Exists checks if a file exists in HyDFS
	Exists(ctx context.Context, hydfsFile string) (bool, error)
}

// CLIHyDFSClient implements HyDFSClient using the hydfs command-line tool
type CLIHyDFSClient struct {
	executablePath string
	timeout        time.Duration
}

// singleton instance and mutex for thread-safe initialization
var (
	hydfsClientInstance *CLIHyDFSClient
	hydfsClientOnce     sync.Once
	hydfsClientMu       sync.Mutex
)

// GetHyDFSClient returns the singleton HyDFS client instance
func GetHyDFSClient() HyDFSClient {
	if hydfsClientInstance == nil {
		hydfsClientMu.Lock()
		defer hydfsClientMu.Unlock()

		if hydfsClientInstance == nil {
			hydfsClientInstance = NewCLIHyDFSClient("", 30*time.Second)
		}
	}
	return hydfsClientInstance
}

// SetHyDFSClient allows setting a custom HyDFS client (for testing)
func SetHyDFSClient(client HyDFSClient) {
	hydfsClientMu.Lock()
	defer hydfsClientMu.Unlock()
	if c, ok := client.(*CLIHyDFSClient); ok {
		hydfsClientInstance = c
	}
}

// NewCLIHyDFSClient creates a new HyDFS client
func NewCLIHyDFSClient(executablePath string, timeout time.Duration) *CLIHyDFSClient {
	if executablePath == "" {
		executablePath = "hydfs-mock"
	}
	if timeout == 0 {
		timeout = 30 * time.Second
	}
	return &CLIHyDFSClient{
		executablePath: executablePath,
		timeout:        timeout,
	}
}

// Create implements the create operation
func (c *CLIHyDFSClient) Create(ctx context.Context, localFile, hydfsFile string) error {
	return c.runCommand(ctx, "create", localFile, hydfsFile)
}

// Get implements the get operation
func (c *CLIHyDFSClient) Get(ctx context.Context, hydfsFile, localFile string) error {
	return c.runCommand(ctx, "get", hydfsFile, localFile)
}

// Append implements the append operation
func (c *CLIHyDFSClient) Append(ctx context.Context, localFile, hydfsFile string) error {
	return c.runCommand(ctx, "append", localFile, hydfsFile)
}

// Exists checks if a file exists in HyDFS
func (c *CLIHyDFSClient) Exists(ctx context.Context, hydfsFile string) (bool, error) {
	err := c.runCommand(ctx, "get", hydfsFile, "/tmp/hydfs_check")
	if err != nil {
		if strings.Contains(err.Error(), "not found") || strings.Contains(err.Error(), "does not exist") {
			return false, nil
		}
		return false, err
	}
	// Clean up the temporary file
	c.cleanupTempFile("/tmp/hydfs_check")
	return true, nil
}

// runCommand executes the hydfs command with timeout
func (c *CLIHyDFSClient) runCommand(ctx context.Context, args ...string) error {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	cmdArgs := append([]string{}, args...)
	cmd := exec.CommandContext(ctx, c.executablePath, cmdArgs...)

	output, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("hydfs command failed: %v, output: %s", err, string(output))
	}

	return nil
}

// cleanupTempFile safely removes temporary files
func (c *CLIHyDFSClient) cleanupTempFile(filename string) {
	exec.Command("rm", "-f", filename).Run()
}
