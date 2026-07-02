package sources

import (
	"fmt"
	"io"
	"time"

	"go.uber.org/zap"
	"mp4/internal/common/collectors"
	"mp4/internal/common/logging"
	"mp4/internal/common/networking"
	"mp4/internal/common/types"
	"mp4/internal/pb"
)

// SourceTask manages the source reading and streaming to stage 0
// It embeds TaskProcessor to inherit common routing, ACK, and retry logic
type SourceTask struct {
	*collectors.TaskProcessor // Embed TaskProcessor for shared functionality
	reader                    SourceDataReader
	outputs                   []*pb.TaskEndpoint
}

// NewSourceTask creates a new source task
func NewSourceTask(id string, reader SourceDataReader, outputs []*pb.TaskEndpoint) *SourceTask {
	return NewSourceTaskWithRate(id, reader, outputs, 0)
}

// NewSourceTaskWithRate creates a new source task with rate limiting
func NewSourceTaskWithRate(id string, reader SourceDataReader, outputs []*pb.TaskEndpoint, inputRate int) *SourceTask {
	// Create TaskProcessor with client pool only (no NetworkEmitter needed)
	taskProcessor := collectors.NewTaskProcessor(
		id,
		*networking.NewClientPool(networking.DefaultClientPoolConfig()),
	)

	// Configure the reader with the input rate if it supports configuration
	if configReader, ok := reader.(interface {
		SetConfig(SourceReaderConfig)
		GetMetadata() types.SourceMetadata
	}); ok {
		config := DefaultSourceReaderConfig()
		config.InputRate = inputRate
		configReader.SetConfig(config)
	}

	// Create SourceTask with embedded TaskProcessor
	task := &SourceTask{
		TaskProcessor: taskProcessor,
		reader:        reader,
		outputs:       outputs,
	}

	// Set routes from outputs
	if len(outputs) > 0 {
		routes := make([]collectors.Route, len(outputs))
		for i, endpoint := range outputs {
			routes[i] = collectors.Route{
				TaskID:  endpoint.StreamId,
				Address: endpoint.Address,
			}
		}
		task.SetRoutes(routes)
	}

	return task
}

// NewSourceReaderTaskWithRate creates a new source reader task with rate limiting
// This is the function called by the leader
func NewSourceReaderTaskWithRate(id string, reader SourceDataReader, outputs []*pb.TaskEndpoint, inputRate int) *SourceTask {
	return NewSourceTaskWithRate(id, reader, outputs, inputRate)
}

// Start begins reading from the source and streaming to stage 0
func (st *SourceTask) Start() error {
	st.SetRunning(true)
	defer st.SetRunning(false)

	logging.GetLogger().With(zap.String("component", "network")).Info("Starting source task",
		zap.String("task_id", st.GetTaskID()))

	// Initialize the reader
	if err := st.reader.Initialize(st.GetContext()); err != nil {
		logging.GetLogger().With(zap.String("component", "network")).Error("Failed to initialize reader",
			zap.String("task_id", st.GetTaskID()),
			zap.Error(err))
		return fmt.Errorf("failed to initialize reader: %v", err)
	}

	logging.GetLogger().With(zap.String("component", "network")).Info("Reader initialized successfully",
		zap.String("task_id", st.GetTaskID()))

	// Start the reading loop
	go st.readingLoop()

	// Start ACK handling goroutine using unified method
	go st.TaskProcessor.StartAckHandler()

	// Start retry goroutine only for intermediate tasks (those with downstream workers)
	// Final stage tasks that write to console/hydfs don't need retry logic
	if st.TaskProcessor.HasDownstreamWorkers() {
		go st.TaskProcessor.StartRetryGoroutine()
	}

	return nil
}

// readingLoop continuously reads from the source and streams to outputs
func (st *SourceTask) readingLoop() {
	lineCounter := 0
	totalTuples := 0
	startTime := time.Now()

	logging.GetLogger().With(zap.String("component", "network")).Info("Starting reading loop",
		zap.String("task_id", st.GetTaskID()))

	defer func() {
		st.SetRunning(false)

		// Log summary statistics
		duration := time.Since(startTime)
		avgRate := float64(totalTuples) / duration.Seconds()

		logging.GetLogger().With(zap.String("component", "network")).Info("Reading loop completed",
			zap.String("task_id", st.GetTaskID()),
			zap.Int("total_lines_read", lineCounter),
			zap.Int("total_tuples_produced", totalTuples),
			zap.Duration("total_duration", duration),
			zap.Float64("average_rate_tuples_per_sec", avgRate))

		st.reader.Close()
	}()

	for {
		select {
		case <-st.GetContext().Done():
			logging.GetLogger().With(zap.String("component", "network")).Error("Received cancellation signal - EXITING LOOP",
				zap.String("task_id", st.GetTaskID()),
				zap.Int("lines_processed_so_far", lineCounter),
				zap.Int("tuples_produced_so_far", totalTuples))
			return
		default:
		}

		// Read next line from source (now always returns exactly 1 tuple)
		logging.GetLogger().With(zap.String("component", "network")).Debug("About to read next tuple",
			zap.String("task_id", st.GetTaskID()),
			zap.Int("lines_read_so_far", lineCounter))

		tuples, err := st.reader.ReadNext(st.GetContext())
		if err != nil {
			if err == io.EOF {
				logging.GetLogger().With(zap.String("component", "network")).Info("Reached end of source data - NORMAL COMPLETION",
					zap.String("task_id", st.GetTaskID()),
					zap.Int("total_lines_read", lineCounter),
					zap.Int("total_tuples_produced", totalTuples))
				return
			}
			logging.GetLogger().With(zap.String("component", "network")).Error("Error reading from source - EXITING LOOP",
				zap.String("task_id", st.GetTaskID()),
				zap.Int("lines_read_so_far", lineCounter),
				zap.Error(err))
			return
		}

		if len(tuples) == 0 {
			// No data available, wait a bit before retrying
			logging.GetLogger().With(zap.String("component", "network")).Debug("No tuples available, waiting",
				zap.String("task_id", st.GetTaskID()))
			time.Sleep(100 * time.Millisecond)
			continue
		}

		lineCounter++
		totalTuples += len(tuples)

		logging.GetLogger().With(zap.String("component", "network")).Debug("Successfully read tuples",
			zap.String("task_id", st.GetTaskID()),
			zap.Int("line_number", lineCounter),
			zap.Int("tuples_in_batch", len(tuples)),
			zap.Int("total_tuples_so_far", totalTuples))

		// Send the single tuple to the collector (which will handle partitioning)
		for _, tuple := range tuples {
			// Create protobuf tuple (TaskProcessor will assign ID and handle routing)
			protoTuple := &pb.Tuple{
				Key:          tuple.Key,   // "file.txt:123" or "hydfs://path:123"
				Value:        tuple.Value, // "line content"
				SourceTaskId: "",          // Let TaskProcessor set this
				TupleId:      0,           // Let TaskProcessor assign
			}

			// Log tuple reception with simplified INFO format
			logging.GetLogger().Info(fmt.Sprintf("[%s] Successfully received tuple", st.GetTaskID()),
				zap.String("task_id", st.GetTaskID()),
				zap.Int64("tuple_id", protoTuple.TupleId),
				zap.String("key", protoTuple.Key))

			// Delegate everything to TaskProcessor!
			// TaskProcessor will:
			// 1. Assign unique tuple ID
			// 2. Set source task ID
			// 3. Persist to WAL (EMIT entry)
			// 4. Add to pending ACKs
			// 5. Route and send downstream
			if err := st.TaskProcessor.PushTuple(protoTuple); err != nil {
				logging.GetLogger().With(zap.String("component", "network")).Error("Failed to push tuple",
					zap.String("task_id", st.GetTaskID()),
					zap.String("key", protoTuple.Key),
					zap.Error(err))
				continue
			}
		}
	}
}

// Stop gracefully stops the source task
func (st *SourceTask) Stop() {
	// Use the unified Stop method from TaskProcessor
	st.TaskProcessor.Stop()
}

// SourceReaderStatus represents the status of a source reader
type SourceReaderStatus struct {
	TaskID     string `json:"task_id"`
	SourceType string `json:"source_type"`
	SourcePath string `json:"source_path"`
	IsRunning  bool   `json:"is_running"`
}

// GetStatus returns current status information
func (st *SourceTask) GetStatus() SourceReaderStatus {
	metadata := st.reader.GetMetadata()

	return SourceReaderStatus{
		TaskID:     st.TaskProcessor.GetTaskID(),
		SourceType: metadata.SourceType,
		SourcePath: metadata.SourcePath,
		IsRunning:  st.TaskProcessor.IsRunning(),
	}
}

// GetReader returns the underlying reader
func (st *SourceTask) GetReader() SourceDataReader {
	return st.reader
}

// Implement Executor interface for ACK forwarding
func (st *SourceTask) GetAckChan() chan<- *pb.AckMessage {
	return st.AckChan
}
