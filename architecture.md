# RainStorm Architecture

RainStorm is a distributed stream processing framework that provides **At-Least-Once Delivery with Exactly-Once Semantics** through deduplication. It follows a "Bucket Brigade" handoff model where each worker accepts full responsibility for a tuple before releasing the upstream worker.

## Table of Contents

- [System Goals](#system-goals)
- [High-Level Architecture](#high-level-architecture)
- [Core Components](#core-components)
- [Key Interfaces](#key-interfaces)
- [Abstractions](#abstractions)
- [Data Reliability](#data-reliability)
- [Data Flow](#data-flow)
- [Failure Handling](#failure-handling)

---

## System Goals

1. **Stream Processing**: Process continuous streams of tuples through a multi-stage pipeline
2. **Fault Tolerance**: Automatic recovery from worker failures with no data loss
3. **Exactly-Once Semantics**: Ensure each tuple is processed exactly once via deduplication
4. **Elasticity**: Support autoscaling based on throughput metrics
5. **HyDFS Integration**: Read from and write to a distributed file system

---

## High-Level Architecture

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                               LEADER NODE                                    │
│  ┌─────────────┐ ┌─────────────┐ ┌─────────────┐ ┌────────────────────────┐ │
│  │ Job Manager │ │Task Scheduler│ │SourceReader │ │ Failure Handler       │ │
│  └─────────────┘ └─────────────┘ └─────────────┘ └────────────────────────┘ │
│                                                                              │
│  ┌─────────────────────────────────────────────────────────────────────────┐│
│  │                        Stage Topology                                   ││
│  │   Stage 0         Stage 1         Stage 2         ...      Stage N     ││
│  │  [Task 0:0]  →   [Task 1:0]  →   [Task 2:0]  →   ...  →   [Task N:0]   ││
│  │  [Task 0:1]  →   [Task 1:1]  →   [Task 2:1]  →   ...  →   [Task N:1]   ││
│  └─────────────────────────────────────────────────────────────────────────┘│
└──────────────────────────────────┬──────────────────────────────────────────┘
                                   │ gRPC
                    ┌──────────────┼──────────────┐
                    ▼              ▼              ▼
           ┌──────────────┐ ┌──────────────┐ ┌──────────────┐
           │ WORKER NODE  │ │ WORKER NODE  │ │ WORKER NODE  │
           │ ┌──────────┐ │ │ ┌──────────┐ │ │ ┌──────────┐ │
           │ │ Executor │ │ │ │ Executor │ │ │ │ Executor │ │
           │ │ (Task)   │ │ │ │ (Task)   │ │ │ │ (Task)   │ │
           │ └──────────┘ │ │ └──────────┘ │ │ └──────────┘ │
           │ ┌──────────┐ │ │ ┌──────────┐ │ │ ┌──────────┐ │
           │ │ Journal  │ │ │ │ Journal  │ │ │ │ Journal  │ │
           │ └──────────┘ │ │ └──────────┘ │ │ └──────────┘ │
           └──────────────┘ └──────────────┘ └──────────────┘
```

---

## Core Components

### 1. Leader Node (`internal/leader/leader.go`)

The Leader is the central coordinator that manages the cluster and job lifecycle.

**Responsibilities:**
- **Job Submission**: Receives job configurations and creates the processing topology
- **Worker Registration**: Maintains a registry of available workers and their capacity
- **Task Assignment**: Distributes tasks across workers using load balancing
- **Failure Detection**: Monitors worker health and reschedules failed tasks
- **Autoscaling**: Adjusts task count based on throughput metrics
- **Source Reading**: Runs the source reader to ingest data into the pipeline

**Key Structures:**
```go
type LeaderNode struct {
    Stages        map[int]*StageMetadata  // Processing stages
    Workers       map[string]*WorkerInfo  // Registered workers
    SourceReader  *sources.SourceTask     // Data ingestion
    TaskFlowRates map[string]float64      // Throughput metrics
}

type StageMetadata struct {
    ExeName  string                 // Operator executable
    Args     []string               // Operator arguments
    NumTasks int                    // Parallelism level
    Tasks    map[int]*TaskMetadata  // Task instances
}

type TaskMetadata struct {
    ID             string     // Unique task identifier (format: "jobID:stage:task")
    AssignedWorker string     // Worker address
    State          string     // IDLE, ASSIGNED, RUNNING, FAILED
    PID            int        // Process ID on worker
    Outputs        []string   // Downstream task IDs
}
```

---

### 2. Worker Node (`internal/worker/worker.go`)

Workers are compute nodes that execute tasks and process tuples.

**Responsibilities:**
- **Task Execution**: Starts and manages Executor processes
- **Data Plane**: Receives tuples via gRPC streaming and routes to executors
- **ACK Handling**: Sends acknowledgments back to upstream workers
- **Flow Rate Reporting**: Reports throughput metrics to the leader
- **Failure Reporting**: Notifies leader of task failures

**Key Structures:**
```go
type WorkerNode struct {
    Executors        map[string]*Executor   // Running tasks
    FlowRateTrackers map[string]*TaskFlowRate
    leaderClient     pb.LeaderServiceClient
}
```

---

### 3. Executor (`internal/worker/executor.go`)

An Executor is the runtime wrapper for a single task/operator process.

**Responsibilities:**
- **Process Management**: Spawns and monitors operator subprocesses
- **Tuple Processing**: Handles the complete tuple lifecycle (receive → dedupe → persist → ACK → process → emit)
- **Journaling**: Maintains a Write-Ahead Log for fault tolerance
- **Deduplication**: Tracks processed tuples to ensure exactly-once semantics
- **Input-Output Tracking**: Links parent inputs to child outputs for completion detection

**Key Structures:**
```go
type Executor struct {
    *collectors.TaskProcessor        // Shared routing/ACK logic
    cmd           *exec.Cmd          // Subprocess
    journal       logging.TaskJournal // WAL for durability
    processedSets map[string]*ProcessedSet // Deduplication
    inputTracking map[int64]*InputOutputTracking
}

type InputOutputTracking struct {
    InputID     int64     // Parent tuple ID
    OutputCount int       // Number of outputs generated
    AckedCount  int       // Number of ACKs received
    OutputIDs   []int64   // Child tuple IDs
}
```

---

### 4. TaskProcessor (`internal/common/collectors/task_processor.go`)

The TaskProcessor provides shared functionality for both SourceTask and Executor.

**Responsibilities:**
- **Routing**: Hash-based partitioning to distribute tuples across downstream tasks
- **ACK Management**: Tracks pending ACKs and handles retries
- **Rate Limiting**: Throttles tuple emission based on configured rate
- **Hot-Swappable Routes**: Supports dynamic route updates for failure recovery
- **Output Handling**: Writes to files/console for final stage tasks

**Key Structures:**
```go
type TaskProcessor struct {
    TaskID        string
    Router        Router
    ClientPool    networking.ClientPool
    journal       logging.TaskJournal
    PendingAcks   map[int64]*pb.Tuple
    Routes        []Route
    RetryInterval time.Duration
    OutputFile    *os.File
}

type Route struct {
    TaskID  string  // Logical task identifier
    Address string  // Worker address (host:port)
}
```

---

### 5. SourceTask (`internal/common/sources/source_task.go`)

The SourceTask ingests data from HyDFS or local files into the pipeline.

**Responsibilities:**
- **Data Ingestion**: Reads tuples from configured source
- **Tuple Generation**: Creates tuples with unique IDs
- **Rate Limiting**: Applies input rate limiting if configured
- **Initial Emission**: Routes tuples to Stage 0 workers

**Key Structures:**
```go
type SourceTask struct {
    *collectors.TaskProcessor
    reader  SourceDataReader
    outputs []*pb.TaskEndpoint
}
```

---

### 6. TaskJournal (`internal/common/logging/journal.go`)

The TaskJournal provides durable Write-Ahead Logging for fault tolerance.

**WAL Entry Types:**
| Entry | Meaning |
|-------|---------|
| `START` | Input tuple received and persisted |
| `EMIT` | Output tuple generated |
| `ACK_RCVD` | Downstream acknowledged output |
| `END` | Input fully processed (all outputs ACKed) |

**Key Interface:**
```go
type TaskJournal interface {
    AppendWAL(op string, tupleID int64, parentID int64, payload string) error
    AppendWALWithBlockingFlush(...) error  // Blocks until fsync
    ParseJournal(filePath string) ([]WALEntry, error)
    Flush() error
    Close() error
}
```

---

### 7. Operator Framework (`internal/operators/frameworks.go`)

Provides pre-built operator patterns for user code.

**Operator Types:**
- **TransformOperator**: 1:1 tuple transformation
- **FilterOperator**: Selective tuple filtering
- **AggregateOperator**: Stateful aggregation with key grouping

**Usage:**
```go
// Transform operator example
op := operators.NewTransformOperator()
op.Transform(func(key, value string) (string, string) {
    return key, strings.ToUpper(value)
})
```

---

### 8. HyDFS Client (`internal/hydfs/client.go`)

Provides file operations on the HyDFS distributed file system.

**Interface:**
```go
type HyDFSClient interface {
    Create(ctx context.Context, localFile, hydfsFile string) error
    Get(ctx context.Context, hydfsFile, localFile string) error
    Append(ctx context.Context, localFile, hydfsFile string) error
    Exists(ctx context.Context, hydfsFile string) (bool, error)
}
```

---

### 9. ClientPool (`internal/common/networking/client_pool.go`)

Manages gRPC connection pooling for efficient tuple streaming.

**Features:**
- **Connection Reuse**: Maintains persistent connections to workers
- **Bidirectional Streaming**: Sends tuples and receives ACKs on same stream
- **Health Checking**: Removes stale connections
- **Retry Logic**: Automatic reconnection on failure

---

## Key Interfaces

### Router Interface

```go
type Router interface {
    Route(taskID string, tuple string, logicalTasks []string) []string
}
```

The `HashRouter` implementation provides deterministic hash-based partitioning:
- Sorts task list for consistency
- Uses FNV hash on tuple key
- Ensures same key always routes to same task

### SourceDataReader Interface

```go
type SourceDataReader interface {
    Initialize(ctx context.Context) error
    ReadNext(ctx context.Context) ([]Tuple, error)
    Close() error
    GetMetadata() SourceMetadata
}
```

Implementations:
- `FileReader`: Local file reading
- `HyDFSReader`: Distributed file system reading

### TaskJournal Interface

```go
type TaskJournal interface {
    AppendToJournal(message string) error
    AppendWAL(op string, tupleID int64, parentID int64, payload string) error
    AppendWALWithBlockingFlush(op string, tupleID int64, parentID int64, payload string) error
    ParseJournal(filePath string) ([]WALEntry, error)
    GetFilePath() string
    Flush() error
    Close() error
}
```

---

## Abstractions

### Tuple

The fundamental data unit in RainStorm:

```go
type Tuple struct {
    TupleId           int64   // Globally unique ID (UUID-based)
    Key               string  // Partition key
    Value             string  // Payload
    SourceTaskId      string  // Originating task
    DestinationTaskId string  // Target task
}
```

**Tuple ID Generation** (`internal/common/types/tuple_id.go`):
- Uses UUID v4 for 128 bits of randomness
- Compressed to 64 bits via FNV-1a hash
- Collision probability: ~1 in 10^18

### Stage

A logical processing step in the pipeline:
- Contains N parallel tasks
- All tasks in a stage run the same operator
- Receives tuples from previous stage, emits to next stage

### Task

A single instance of an operator:
- Uniquely identified as `jobID:stage:taskIndex`
- Assigned to exactly one worker
- Processes tuples matching its partition range

---

## Data Reliability

RainStorm achieves **At-Least-Once Delivery with Exactly-Once Semantics** through the "Bucket Brigade" protocol:

### Three Core Rules

#### 1. The Sender Rule (Atomic Send)
```
PendingAck Registration → WAL Write → Network Send
```
Never send a tuple until its intent is durably recorded.

#### 2. The Receiver Rule (Ack on Persist)
```
WAL Write (START) → Blocking Flush → Send ACK
```
Never ACK upstream until the input is durable on your disk.

#### 3. The Output Rule
```
Don't write END until all outputs are ACKed by downstream
```

### Deduplication

Each executor maintains a `ProcessedSet` per source task:
```go
type ProcessedSet struct {
    processed map[int64]bool  // Set of processed tuple IDs
    mutex     sync.RWMutex
}
```

When a duplicate tuple arrives:
1. Check `ProcessedSet` for tuple ID
2. If present: Send ACK immediately, skip processing
3. If not: Process normally, mark as processed BEFORE ACKing

### Write-Ahead Log (WAL)

Each task maintains a local journal with entries:

```json
{"op":"START","tuple_id":123,"data":"...","ts":"2024-01-01T..."}
{"op":"EMIT","tuple_id":456,"parent_id":123,"ts":"2024-01-01T..."}
{"op":"ACK_RCVD","tuple_id":456,"ts":"2024-01-01T..."}
{"op":"END","tuple_id":123,"ts":"2024-01-01T..."}
```

### Retry Mechanism

Unacknowledged tuples are retried periodically:
```go
RetryInterval: 3000ms

// Every retry interval:
for tuple in PendingAcks:
    if time.Since(lastSend) >= RetryInterval:
        RouteAndSend(tuple)
```

---

## Data Flow

### End-to-End Tuple Journey

```
1. SOURCE TASK (Leader)
   ├── Read line from HyDFS/file
   ├── Create Tuple with unique ID
   ├── AtomicSend:
   │   ├── AddPendingAck(tuple)
   │   ├── WriteEmitWithFlush(tuple)
   │   └── RouteAndSend(tuple) → Stage 0
   └── Wait for ACK, retry if timeout

2. INTERMEDIATE TASK (Worker Executor)
   ├── Receive tuple via gRPC stream
   ├── Deduplicate: Check ProcessedSet
   ├── Persist: writeStartEntryWithFlush()
   ├── Mark processed
   ├── ACK upstream: sendUpstreamAck()
   ├── Send to subprocess stdin
   ├── Read output from subprocess stdout
   ├── For each output:
   │   ├── PushTupleWithParent()
   │   └── Track in InputOutputTracking
   └── On all outputs ACKed:
       ├── markInputCompleted() → Write END
       └── sendUpstreamAck() for input

3. FINAL TASK (Sink)
   ├── Receive tuple
   ├── Deduplicate
   ├── Persist START
   ├── ACK upstream
   ├── Write to file/console
   ├── Persist END
   └── Mark processed
```

---

## Failure Handling

### Worker Crash Recovery

When a worker crashes and restarts:

1. **Parse Journal**: Read all WAL entries
2. **Reconstruct State**:
   - `GetIncompleteInputs()`: Find START without END
   - `GetPendingOutputs()`: Find EMIT without ACK_RCVD
   - `ReconstructProcessedSet()`: Build dedup set from END entries
3. **Recovery Actions**:

| Scenario | Log State | Action |
|----------|-----------|--------|
| 1 | START only | Re-process input from log payload |
| 2 | START + EMIT | Re-send output tuples |
| 3 | START + EMIT + ACK_RCVD | Write END, mark complete |
| 4 | START + END | Add to ProcessedSet (already complete) |

### Task Rescheduling

When the leader detects a failed task:

1. **Clean up** state from failed worker
2. **Select new worker** using load balancing
3. **Set up endpoints** for rescheduled task
4. **Start task with recovery flag** (`ReplayFromJournal=true`)
5. **Update upstream routes** to point to new worker address

### Hot-Swappable Routes

Routes can be updated atomically for failure recovery:
```go
func (tp *TaskProcessor) SetRoutes(routes []Route) {
    tp.RoutesMu.Lock()
    defer tp.RoutesMu.Unlock()
    tp.Routes = sortRoutes(routes)
}
```

Pending tuples will automatically use new routes on next retry.

---

## Directory Structure

```
internal/
├── leader/
│   └── leader.go              # Cluster coordinator
├── worker/
│   ├── worker.go              # Worker node
│   └── executor.go            # Task runtime
├── common/
│   ├── collectors/
│   │   ├── task_processor.go  # Shared task logic
│   │   ├── routers.go         # Hash-based routing
│   │   └── types.go           # Route, RateLimiter
│   ├── sources/
│   │   ├── source_task.go     # Data ingestion
│   │   ├── file_reader.go     # Local file reader
│   │   └── hydfs_reader.go    # HyDFS reader
│   ├── logging/
│   │   └── journal.go         # WAL implementation
│   ├── networking/
│   │   └── client_pool.go     # gRPC connection pool
│   └── types/
│       ├── tuple.go           # Tuple definition
│       └── tuple_id.go        # UUID-based ID generation
├── operators/
│   ├── frameworks.go          # Transform, Filter, Aggregate
│   ├── base.go                # Operator base types
│   └── types.go               # TransformFunc, FilterFunc, etc.
├── hydfs/
│   └── client.go              # HyDFS client
├── pb/
│   ├── rainstorm.pb.go        # Protocol buffer types
│   └── rainstorm_grpc.pb.go   # gRPC service definitions
└── ui/
    └── ...                    # Web dashboard
```

---

## Configuration

### Job Configuration

```go
type JobConfig struct {
    NumStages        int32          // Number of processing stages
    TasksPerStage    int32          // Parallelism per stage
    HydfsSource      string         // Input file path
    HydfsDest        string         // Output file path
    OpConfigs        []*OpConfig    // Operator configs per stage
    InputRate        int32          // Rate limit (tuples/sec)
    ExactlyOnce      bool           // Enable deduplication
    AutoscaleEnabled bool           // Enable autoscaling
    LowWatermark     int32          // Scale down threshold
    HighWatermark    int32          // Scale up threshold
}
```

### Operator Configuration

```go
type OpConfig struct {
    ExePath string   // Operator executable path
    ExeArgs []string // Operator arguments
}
```
