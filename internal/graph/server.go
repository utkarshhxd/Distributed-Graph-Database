package graph

import (
	"context"
	"fmt"
	"log"

	"distributed-graph-db/internal/replication"
	"distributed-graph-db/internal/storage"
	pb "distributed-graph-db/pkg/graph_v1"
	internal_pb "distributed-graph-db/pkg/internal_v1"
)

type Server struct {
	pb.UnimplementedGraphServiceServer
	internal_pb.UnimplementedInternalServiceServer

	Storage *storage.GraphStorage
	Repl    *replication.ReplicationManager
	ShardID string
}

func NewServer(s *storage.GraphStorage, r *replication.ReplicationManager, shardID string) *Server {
	return &Server{
		Storage: s,
		Repl:    r,
		ShardID: shardID,
	}
}

// --- GraphService Implementation ---

func (s *Server) AddNode(ctx context.Context, req *pb.AddNodeRequest) (*pb.AddNodeResponse, error) {
	err := s.Storage.SaveNode(req.Node)
	if err != nil {
		log.Printf("[Shard %s] Failed to save node %s: %v", s.ShardID, req.Node.Id, err)
		return &pb.AddNodeResponse{Success: false}, err
	}
	log.Printf("[Shard %s] Added Node: %s", s.ShardID, req.Node.Id)
	return &pb.AddNodeResponse{Success: true}, nil
}

func (s *Server) AddEdge(ctx context.Context, req *pb.AddEdgeRequest) (*pb.AddEdgeResponse, error) {
	// In a real distributed graph, we might need to check if From/To nodes exist.
	// We'll trust the router routed this correctly to the shard owning 'FromNodeId'.
	// We store the edge on the 'From' shard (Source-based partitioning).

	err := s.Storage.SaveEdge(req.Edge)
	if err != nil {
		log.Printf("[Shard %s] Failed to save edge %s->%s: %v", s.ShardID, req.Edge.FromNodeId, req.Edge.ToNodeId, err)
		return &pb.AddEdgeResponse{Success: false}, err
	}
	log.Printf("[Shard %s] Added Edge: %s -> %s", s.ShardID, req.Edge.FromNodeId, req.Edge.ToNodeId)
	return &pb.AddEdgeResponse{Success: true}, nil
}

func (s *Server) GetNode(ctx context.Context, req *pb.GetNodeRequest) (*pb.GetNodeResponse, error) {
	node, err := s.Storage.GetNode(req.NodeId)
	if err != nil {
		return nil, err
	}
	if node == nil {
		return &pb.GetNodeResponse{Found: false}, nil
	}
	return &pb.GetNodeResponse{Node: node, Found: true}, nil
}

func (s *Server) GetNeighbors(ctx context.Context, req *pb.GetNeighborsRequest) (*pb.GetNeighborsResponse, error) {
	neighbors, err := s.Storage.GetNeighbors(req.NodeId)
	if err != nil {
		return nil, err
	}
	return &pb.GetNeighborsResponse{NeighborIds: neighbors}, nil
}

func (s *Server) ShortestPath(ctx context.Context, req *pb.ShortestPathRequest) (*pb.ShortestPathResponse, error) {
	// Shard Server might participate in Distributed BFS/Dijkstra,
	// but usually the Router controls high-level logic or triggers a distributed traversal.
	// For now, return unimplemented or implementing basic local logic?
	// The prompt says "Custom implementations of BFS and Dijkstra for distributed path queries".
	// We'll implement this later in the Algorithms phase or coordinated by Router.
	// Returning error for now to encourage using Router logic or Internal calls.
	return nil, fmt.Errorf("direct client usage of ShortestPath on Shard Server not supported yet; use Query Router")
}

// --- InternalService Implementation ---

func (s *Server) GetShardNeighbors(ctx context.Context, req *internal_pb.GetShardNeighborsRequest) (*internal_pb.GetShardNeighborsResponse, error) {
	neighbors, err := s.Storage.GetNeighbors(req.NodeId)
	if err != nil {
		return nil, err
	}

	// If we need weights for Dijkstra, we need to fetch edges.
	// This is an optimization we can add.
	weights := make(map[string]float64)
	for _, neighborID := range neighbors {
		edge, err := s.Storage.GetEdge(req.NodeId, neighborID)
		if err == nil && edge != nil {
			weights[neighborID] = edge.Weight
		}
	}

	return &internal_pb.GetShardNeighborsResponse{
		NeighborIds: neighbors,
		Weights:     weights,
	}, nil
}

// Heartbeat and ReplicateLog will be implemented in the Replication task.
func (s *Server) Heartbeat(ctx context.Context, req *internal_pb.HeartbeatRequest) (*internal_pb.HeartbeatResponse, error) {
	s.Repl.HandleHeartbeat(req.LeaderId, req.Term)
	return &internal_pb.HeartbeatResponse{Success: true}, nil
}

func (s *Server) ReplicateLog(ctx context.Context, req *internal_pb.ReplicateLogRequest) (*internal_pb.ReplicateLogResponse, error) {
	// TODO: Implement WAL/Commit logic
	// For the initial "no-replication" verification, we can just apply Ops directly
	// or assume this is a follower applying changes.
	// We'll come back to this.
	return &internal_pb.ReplicateLogResponse{Success: true, LastIndex: req.Entries[len(req.Entries)-1].Index}, nil
}
