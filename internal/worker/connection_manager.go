package worker 

import (
	"context"
	"log"
	"mp4/internal/pb"
	"sync"
	"google.golang.org/grpc"
)

// singleton class to manage RPC connections between worker
// and downstream worker processes
type ConnectionManager struct {
	connections map[string]pb.DataPlane_PushTupleClient
	mutex sync.RWMutex
}

func (cm *ConnectionManager) SendTuple(target string, tuple *pb.Tuple) {
	log.Printf("[ConnectionManager] Sending tuple to target %s: Key=%s, Value=%s", target, tuple.Key, tuple.Value)

	// First, check if we have a connection or need to create one
	cm.mutex.Lock()
	client, exists := cm.connections[target]
	cm.mutex.Unlock()

	if !exists {
		// Create new connection outside of lock
		log.Printf("[ConnectionManager] Creating new connection to target %s", target)
		conn, err := grpc.Dial(target, grpc.WithInsecure())
		if err != nil {
			log.Printf("[ConnectionManager] Failed to create gRPC connection to %s: %v", target, err)
			// Try alternative connection options for localhost addresses
			if target == "127.0.0.1:9092" || target == "localhost:9092" {
				log.Printf("[ConnectionManager] Retrying with different credentials for localhost")
				conn, err = grpc.Dial(target, grpc.WithInsecure(), grpc.WithBlock())
				if err != nil {
					log.Printf("[ConnectionManager] Alternative connection attempt also failed: %v", err)
					return
				}
			} else {
				return
			}
		}
		
		clientStream, err := pb.NewDataPlaneClient(conn).PushTuple(context.Background())
		if err != nil {
			log.Printf("[ConnectionManager] Failed to create data stream to %s: %v", target, err)
			conn.Close()
			return
		}
		
		// Store the connection in the map
		cm.mutex.Lock()
		// Double-check that we don't have a connection already (race condition)
		if existingClient, exists := cm.connections[target]; exists {
			client = existingClient
			// Close the new connection since we don't need it
			conn.Close()
		} else {
			client = clientStream
			cm.connections[target] = client
			go cm.monitorConnection(target, client)
			log.Printf("[ConnectionManager] Successfully established connection to %s", target)
		}
		cm.mutex.Unlock()
	}

	// Send the tuple with error handling (outside of lock for concurrency)
	if err := client.Send(tuple); err != nil {
		log.Printf("[ConnectionManager] Failed to send tuple to %s: %v", target, err)
		// Remove the broken connection
		cm.mutex.Lock()
		if cm.connections[target] == client {
			delete(cm.connections, target)
		}
		cm.mutex.Unlock()
		// The connection will be re-established on next send attempt
	} else {
		log.Printf("[ConnectionManager] Successfully sent tuple to %s", target)
	}
}

// monitorConnection monitors the health of a connection
func (cm *ConnectionManager) monitorConnection(target string, client pb.DataPlane_PushTupleClient) {
	log.Printf("[ConnectionManager] Starting connection monitor for %s", target)
	
	// This is a simplified monitor - in a production system you'd want more sophisticated health checking
	// For now, we'll just monitor for connection closure
	_, err := client.Recv()
	if err != nil {
		log.Printf("[ConnectionManager] Connection to %s closed or failed: %v", target, err)
		
		// Remove the broken connection
		cm.mutex.Lock()
		if cm.connections[target] == client {
			delete(cm.connections, target)
			log.Printf("[ConnectionManager] Removed broken connection to %s", target)
		}
		cm.mutex.Unlock()
	}
	
	log.Printf("[ConnectionManager] Connection monitor for %s exiting", target)
}
