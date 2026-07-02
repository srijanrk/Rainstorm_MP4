package hydfs

import (
	"time"
)

// Config holds HyDFS client configuration
type Config struct {
	ExecutablePath string
	Timeout        int // seconds
}

// DefaultConfig returns default configuration
func DefaultConfig() Config {
	return Config{
		ExecutablePath: "hydfs",
		Timeout:        30,
	}
}

// ConfigureHyDFSClient configures the singleton HyDFS client
func ConfigureHyDFSClient(config Config) {
	hydfsClientMu.Lock()
	defer hydfsClientMu.Unlock()

	hydfsClientInstance = &CLIHyDFSClient{
		executablePath: config.ExecutablePath,
		timeout:        time.Duration(config.Timeout) * time.Second,
	}
}
