package types

import (
	"encoding/json"
	"time"

	"mp4/internal/pb"
)

// JsonTuple represents a tuple in JSON format for operator communication
type JsonTuple struct {
	Key          string `json:"key"`
	Value        string `json:"value"`
	SourceTaskID string `json:"source_task_id"`
	TupleID      int64  `json:"tuple_id"`
}

// ProtoToJSON converts a protobuf Tuple to JSON bytes
func ProtoToJSON(protoTuple *pb.Tuple) ([]byte, error) {
	jsonTuple := JsonTuple{
		Key:          protoTuple.Key,
		Value:        protoTuple.Value,
		SourceTaskID: protoTuple.SourceTaskId,
		TupleID:      protoTuple.TupleId,
	}
	return json.Marshal(jsonTuple)
}

// JSONToProto converts JSON bytes to a protobuf Tuple
func JSONToProto(jsonData []byte) (*pb.Tuple, error) {
	var jsonTuple JsonTuple
	if err := json.Unmarshal(jsonData, &jsonTuple); err != nil {
		return nil, err
	}
	return &pb.Tuple{
		Key:          jsonTuple.Key,
		Value:        jsonTuple.Value,
		SourceTaskId: jsonTuple.SourceTaskID,
		TupleId:      jsonTuple.TupleID,
	}, nil
}

// TupleToJSON converts a types.Tuple to JSON bytes
func TupleToJSON(tuple *Tuple) ([]byte, error) {
	jsonTuple := JsonTuple{
		Key:   tuple.Key,
		Value: tuple.Value,
		// SourceTaskID and TupleID will be set by the source reader
		TupleID: time.Now().UnixNano(), // Default timestamp-based ID
	}
	return json.Marshal(jsonTuple)
}

// ParseJSONTuple parses a JSON line into a JsonTuple
func ParseJSONTuple(line string) (*JsonTuple, error) {
	var jsonTuple JsonTuple
	if err := json.Unmarshal([]byte(line), &jsonTuple); err != nil {
		return nil, err
	}
	return &jsonTuple, nil
}
