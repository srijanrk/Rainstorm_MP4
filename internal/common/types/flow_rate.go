package types

import (
	"time"
)

// FlowRateConfig holds configuration for flow rate measurement
type FlowRateConfig struct {
	WindowDuration time.Duration `yaml:"window_duration"`
	ReportInterval time.Duration `yaml:"report_interval"`
	MinTuples      int          `yaml:"min_tuples"`
}

// DefaultFlowRateConfig returns sensible defaults for flow rate measurement
func DefaultFlowRateConfig() FlowRateConfig {
	return FlowRateConfig{
		WindowDuration: 2 * time.Second,   // Sliding window for rate calculation (changed from 10s to 2s)
		ReportInterval: 500 * time.Millisecond,   // How often to report to leader (changed from 30s to 3s)
		MinTuples:      5,                 // Minimum tuples before reporting
	}
}

// TaskFlowRate tracks flow rate for a single task
type TaskFlowRate struct {
TaskID        string
WindowStart   time.Time
StartTime     time.Time // Timestamp of first tuple received
TupleCount    uint64
LastRate      float64
LastReportTime time.Time
}

// FlowRateSnapshot represents a snapshot of flow rates at a point in time
type FlowRateSnapshot struct {
WorkerID    string
TaskRates   map[string]float64 // task_id -> tuples_per_second
StageAverages map[int]float64  // stage_id -> stage_throughput
Timestamp   int64
}
