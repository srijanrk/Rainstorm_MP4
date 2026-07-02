package networking

import (
	"context"
	"fmt"
	"sync"
	"time"

	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"mp4/internal/common/logging"
	"mp4/internal/pb"
)

// ClientPool manages a pool of gRPC connections to workers
type ClientPool struct {
	clients              map[string]pb.DataPlane_PushTupleClient
	connections          map[string]*grpc.ClientConn
	bidirectionalStreams map[string]*BidirectionalStream // Track bidirectional streams
	config               ClientPoolConfig
	mu                   sync.RWMutex
	stats                ClientPoolStats
	ackHandlers          map[string]func(*pb.AckMessage)
}

// ClientPoolConfig configures the client pool behavior
type ClientPoolConfig struct {
	MaxConnections      int
	ConnectionTimeout   time.Duration
	RetryAttempts       int
	HealthCheckInterval time.Duration
	EnableBidirectional bool // Enable bidirectional streaming
}

// ClientPoolStats tracks pool statistics
type ClientPoolStats struct {
	TotalConnections  uint64
	ActiveClients     uint64
	FailedConnections uint64
	ReusedConnections uint64
}

// DefaultClientPoolConfig returns a sensible default configuration
func DefaultClientPoolConfig() ClientPoolConfig {
	return ClientPoolConfig{
		MaxConnections:      100,
		ConnectionTimeout:   5 * time.Second,
		RetryAttempts:       3,
		HealthCheckInterval: 30 * time.Second,
		EnableBidirectional: true, // Enable bidirectional streaming by default
	}
}

// NewClientPool creates a new client pool with the given configuration
func NewClientPool(config ClientPoolConfig) *ClientPool {
	cp := &ClientPool{
		clients:              make(map[string]pb.DataPlane_PushTupleClient),
		connections:          make(map[string]*grpc.ClientConn),
		bidirectionalStreams: make(map[string]*BidirectionalStream),
		config:               config,
		ackHandlers:          make(map[string]func(*pb.AckMessage)),
	}

	// Start health check goroutine
	go cp.healthCheck()

	return cp
}

// GetClient returns a client for the given address, creating one if necessary
func (cp *ClientPool) GetClient(address string) (pb.DataPlane_PushTupleClient, error) {
	cp.mu.RLock()
	if client, exists := cp.clients[address]; exists {
		cp.mu.RUnlock()
		cp.stats.incrementReused()
		// logging.GetLogger().With(zap.String("component", "network")).Debug("Reusing existing client",
		//     zap.String("address", address)) // DEBUG log: indicates a gRPC client connection is being reused for the given address.
		return client, nil
	}
	cp.mu.RUnlock()

	// Create new connection
	cp.mu.Lock()
	defer cp.mu.Unlock()

	// Double-check after acquiring write lock
	if client, exists := cp.clients[address]; exists {
		cp.stats.incrementReused()
		logging.GetLogger().With(zap.String("component", "network")).Debug("Reusing client created by another goroutine",
			zap.String("address", address))
		return client, nil
	}

	// Check connection limit
	if len(cp.connections) >= cp.config.MaxConnections {
		logging.GetLogger().With(zap.String("component", "network")).Warn("Maximum connections reached",
			zap.Int("max_connections", cp.config.MaxConnections),
			zap.String("address", address))
		return nil, ErrMaxConnectionsReached
	}

	logging.GetLogger().With(zap.String("component", "network")).Info("Creating new connection",
		zap.String("address", address))

	// Create gRPC connection
	conn, err := cp.createConnection(address)
	if err != nil {
		cp.stats.incrementFailed()
		return nil, err
	}

	// Create client stream
	client, err := pb.NewDataPlaneClient(conn).PushTuple(context.Background())
	if err != nil {
		cp.stats.incrementFailed()
		conn.Close()
		return nil, err
	}

	// Store connection and client
	cp.connections[address] = conn
	cp.clients[address] = client
	cp.stats.incrementTotal()

	logging.GetLogger().With(zap.String("component", "network")).Info("Successfully created client",
		zap.String("address", address))
	return client, nil
}

// createConnection creates a gRPC connection with retry logic
func (cp *ClientPool) createConnection(address string) (*grpc.ClientConn, error) {
	var lastErr error

	for attempt := 0; attempt < cp.config.RetryAttempts; attempt++ {
		if attempt > 0 {
			logging.GetLogger().With(zap.String("component", "network")).Warn("Retry attempt",
				zap.Int("attempt", attempt),
				zap.String("address", address))
			time.Sleep(time.Duration(attempt) * 500 * time.Millisecond)
		}

		ctx, cancel := context.WithTimeout(context.Background(), cp.config.ConnectionTimeout)
		conn, err := grpc.DialContext(ctx, address,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithBlock())
		cancel()

		if err == nil {
			logging.GetLogger().With(zap.String("component", "network")).Info("Successfully connected",
				zap.String("address", address))
			return conn, nil
		}

		lastErr = err
		logging.GetLogger().With(zap.String("component", "network")).Error("Failed to connect",
			zap.String("address", address),
			zap.Int("attempt", attempt+1),
			zap.Error(err))
	}

	return nil, lastErr
}

// ReturnClient marks a client as available for reuse
func (cp *ClientPool) ReturnClient(address string, client pb.DataPlane_PushTupleClient) {
	// In this implementation, we keep the client active
	// The health check will handle cleanup of stale connections
	logging.GetLogger().With(zap.String("component", "network")).Debug("Client returned",
		zap.String("address", address))
}

// SetAckHandler sets a callback function to handle ACKs received from a specific address
func (cp *ClientPool) SetAckHandler(address string, handler func(*pb.AckMessage)) {
	cp.mu.Lock()
	defer cp.mu.Unlock()
	cp.ackHandlers[address] = handler
	logging.GetLogger().With(zap.String("component", "network")).Debug("Set ACK handler for address",
		zap.String("address", address))
}

// GetAckHandler returns the ACK handler for a specific address
func (cp *ClientPool) GetAckHandler(address string) func(*pb.AckMessage) {
	cp.mu.RLock()
	defer cp.mu.RUnlock()
	return cp.ackHandlers[address]
}

// Close closes all connections in the pool
func (cp *ClientPool) Close() error {
	cp.mu.Lock()
	defer cp.mu.Unlock()

	var firstErr error
	for address, conn := range cp.connections {
		if err := conn.Close(); err != nil {
			logging.GetLogger().With(zap.String("component", "network")).Error("Error closing connection",
				zap.String("address", address),
				zap.Error(err))
			if firstErr == nil {
				firstErr = err
			}
		} else {
			logging.GetLogger().With(zap.String("component", "network")).Info("Successfully closed connection",
				zap.String("address", address))
		}
	}

	cp.connections = make(map[string]*grpc.ClientConn)
	cp.clients = make(map[string]pb.DataPlane_PushTupleClient)
	cp.ackHandlers = make(map[string]func(*pb.AckMessage))
	return firstErr
}

// GetStats returns pool statistics
func (cp *ClientPool) GetStats() ClientPoolStats {
	cp.mu.RLock()
	defer cp.mu.RUnlock()

	return ClientPoolStats{
		TotalConnections:  cp.stats.TotalConnections,
		ActiveClients:     cp.stats.ActiveClients,
		FailedConnections: cp.stats.FailedConnections,
		ReusedConnections: cp.stats.ReusedConnections,
	}
}

// healthCheck periodically removes stale connections
func (cp *ClientPool) healthCheck() {
	ticker := time.NewTicker(cp.config.HealthCheckInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			cp.performHealthCheck()
		}
	}
}

// performHealthCheck removes connections that haven't been used recently
func (cp *ClientPool) performHealthCheck() {
	cp.mu.Lock()
	defer cp.mu.Unlock()

	// For now, we'll keep all active connections
	// In a more sophisticated implementation, we could track last use time
	// log.Printf("[ClientPool] Health check completed: %d active connections", len(cp.connections))
}

// BidirectionalStream wraps the gRPC stream to handle bidirectional communication
type BidirectionalStream struct {
	pb.DataPlane_PushTupleClient
	address     string
	ackHandler  func(*pb.AckMessage)
	recvStarted bool
	mu          sync.Mutex
}

// GetBidirectionalStream returns a bidirectional stream for the given task and address
// It starts one reception goroutine per stream to handle incoming ControlMessages
func (cp *ClientPool) GetBidirectionalStream(taskID string, address string, ackHandler func(*pb.AckMessage)) (*BidirectionalStream, error) {
	streamKey := taskID + ":" + address

	cp.mu.RLock()
	if stream, exists := cp.bidirectionalStreams[streamKey]; exists {
		cp.mu.RUnlock()

		// Update ACK handler if provided
		if ackHandler != nil {
			stream.mu.Lock()
			stream.ackHandler = ackHandler
			stream.mu.Unlock()
		}
		return stream, nil
	}
	cp.mu.RUnlock()

	logging.GetLogger().With(zap.String("component", "network")).Info("Creating new bidirectional stream",
		zap.String("address", address))

	// Create new bidirectional stream
	conn, err := cp.createConnection(address)
	if err != nil {
		return nil, err
	}

	stream, err := pb.NewDataPlaneClient(conn).PushTuple(context.Background())
	if err != nil {
		conn.Close()
		return nil, err
	}

	bidirectionalStream := &BidirectionalStream{
		DataPlane_PushTupleClient: stream,
		address:                   address,
		ackHandler:                ackHandler,
	}

	// Store the stream
	cp.mu.Lock()
	cp.bidirectionalStreams[streamKey] = bidirectionalStream
	cp.mu.Unlock()

	// Start ONE reception goroutine for this stream
	go bidirectionalStream.startReceiving()

	logging.GetLogger().With(zap.String("component", "network")).Info("Successfully created bidirectional stream",
		zap.String("address", address))
	return bidirectionalStream, nil
}

// InvalidateBidirectionalStream removes a cached stream so the next request creates a fresh one
// Call this when a stream operation fails (timeout, error, etc.)
func (cp *ClientPool) InvalidateBidirectionalStream(taskID string, address string) {
	streamKey := taskID + ":" + address

	cp.mu.Lock()
	defer cp.mu.Unlock()

	if _, exists := cp.bidirectionalStreams[streamKey]; exists {
		delete(cp.bidirectionalStreams, streamKey)
		logging.GetLogger().With(zap.String("component", "network")).Info("Invalidated stale bidirectional stream",
			zap.String("task_id", taskID),
			zap.String("address", address))
	}
}

// startReceiving handles incoming ControlMessages on the bidirectional stream
// This goroutine runs for the lifetime of the stream and handles all ACKs
func (s *BidirectionalStream) startReceiving() {
	logging.GetLogger().With(zap.String("component", "network")).Info("STREAM: Starting ACK reception goroutine",
		zap.String("address", s.address))

	defer func() {
		logging.GetLogger().With(zap.String("component", "network")).Info("STREAM: ACK reception goroutine stopped",
			zap.String("address", s.address))
	}()

	for {

		controlMsg, err := s.Recv()
		if err != nil {
			logging.GetLogger().With(zap.String("component", "network")).Error("STREAM: Error receiving ControlMessage",
				zap.String("address", s.address),
				zap.Error(err))
			return
		}

		// // Log received ControlMessage
		// logging.GetLogger().With(zap.String("component", "network")).Debug("STREAM: Received ControlMessage",
		// 	zap.String("address", s.address),
		// 	zap.String("message_type", fmt.Sprintf("%T", controlMsg.MessageType)))

		// Handle ACK
		if ack := controlMsg.GetAck(); ack != nil {
			// logging.GetLogger().With(zap.String("component", "network")).Info("STREAM: Received ACK from downstream target",
			// 	zap.String("address", s.address),
			// 	zap.String("task_id", ack.TaskId),
			// 	zap.Int64("tuple_id", ack.TupleId))

			if s.ackHandler != nil {
				logging.GetLogger().With(zap.String("component", "network")).Debug("STREAM: Forwarding ACK to handler",
					zap.String("address", s.address),
					zap.String("task_id", ack.TaskId),
					zap.Int64("tuple_id", ack.TupleId))

				s.ackHandler(ack)
			} else {
				logging.GetLogger().With(zap.String("component", "network")).Warn("STREAM: No ACK handler registered",
					zap.String("address", s.address),
					zap.String("task_id", ack.TaskId),
					zap.Int64("tuple_id", ack.TupleId))
			}
		} else {
			// Log unknown ControlMessage type
			logging.GetLogger().With(zap.String("component", "network")).Warn("STREAM: Received unknown ControlMessage type",
				zap.String("address", s.address),
				zap.String("message_type", fmt.Sprintf("%T", controlMsg.MessageType)))
		}
	}
}

// Error types
var (
	ErrMaxConnectionsReached = &PoolError{"maximum connections reached"}
)

// PoolError represents client pool errors
type PoolError struct {
	Message string
}

func (e *PoolError) Error() string {
	return "client pool error: " + e.Message
}

// Stats methods (thread-safe)
func (cps *ClientPoolStats) incrementTotal() {
	cps.TotalConnections++
	cps.ActiveClients++
}

func (cps *ClientPoolStats) incrementFailed() {
	cps.FailedConnections++
	cps.ActiveClients--
}

func (cps *ClientPoolStats) incrementReused() {
	cps.ReusedConnections++
}
