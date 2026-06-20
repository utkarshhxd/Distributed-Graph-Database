package router

import (
	"context"
	"fmt"
	"log"
	"sync"

	"distributed-graph-db/internal/algorithms"
	"distributed-graph-db/internal/config"
	pb "distributed-graph-db/pkg/graph_v1"
	internal_pb "distributed-graph-db/pkg/internal_v1"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type RouterService struct {
	pb.UnimplementedGraphServiceServer
	Config *config.ShardConfig

	// Connections to shards
	shardClients    map[string]pb.GraphServiceClient
	internalClients map[string]internal_pb.InternalServiceClient
	mu              sync.RWMutex
}

func NewRouterService(cfg *config.ShardConfig) *RouterService {
	r := &RouterService{
		Config:          cfg,
		shardClients:    make(map[string]pb.GraphServiceClient),
		internalClients: make(map[string]internal_pb.InternalServiceClient),
	}
	r.connectToShards()
	return r
}

func (r *RouterService) connectToShards() {
	for _, addr := range r.Config.GetAllShards() {
		conn, err := grpc.Dial(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			log.Printf("Failed to connect to shard %s: %v", addr, err)
			continue
		}
		r.shardClients[addr] = pb.NewGraphServiceClient(conn)
		r.internalClients[addr] = internal_pb.NewInternalServiceClient(conn)
		log.Printf("Connected to shard: %s", addr)
	}
}

func (r *RouterService) getShardClient(nodeID string) (pb.GraphServiceClient, error) {
	addr := r.Config.GetShardForNode(nodeID)
	r.mu.RLock()
	client, ok := r.shardClients[addr]
	r.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("shard connection not found for address: %s", addr)
	}
	return client, nil
}

// NeighborFetcher adapter for RouterService
func (r *RouterService) GetShardNeighbors(ctx context.Context, nodeID string) ([]string, map[string]float64, error) {
	shardReq := &internal_pb.GetShardNeighborsRequest{NodeId: nodeID}

	// Route to correct shard
	addr := r.Config.GetShardForNode(nodeID)
	r.mu.RLock()
	client, ok := r.internalClients[addr]
	r.mu.RUnlock()

	if !ok {
		return nil, nil, fmt.Errorf("shard connection not found for %s", addr)
	}

	resp, err := client.GetShardNeighbors(ctx, shardReq)
	if err != nil {
		return nil, nil, err
	}
	return resp.NeighborIds, resp.Weights, nil
}

// --- Graph API Public Methods ---

func (r *RouterService) AddNode(ctx context.Context, req *pb.AddNodeRequest) (*pb.AddNodeResponse, error) {
	client, err := r.getShardClient(req.Node.Id)
	if err != nil {
		return nil, err
	}
	return client.AddNode(ctx, req)
}

func (r *RouterService) AddEdge(ctx context.Context, req *pb.AddEdgeRequest) (*pb.AddEdgeResponse, error) {
	// Source-based partitioning: Edge stored where the 'From' node is.
	client, err := r.getShardClient(req.Edge.FromNodeId)
	if err != nil {
		return nil, err
	}
	// Note: Ideally we verify 'To' node existence too, but skipping for speed.
	return client.AddEdge(ctx, req)
}

func (r *RouterService) GetNode(ctx context.Context, req *pb.GetNodeRequest) (*pb.GetNodeResponse, error) {
	client, err := r.getShardClient(req.NodeId)
	if err != nil {
		return nil, err
	}
	return client.GetNode(ctx, req)
}

func (r *RouterService) GetNeighbors(ctx context.Context, req *pb.GetNeighborsRequest) (*pb.GetNeighborsResponse, error) {
	client, err := r.getShardClient(req.NodeId)
	if err != nil {
		return nil, err
	}
	return client.GetNeighbors(ctx, req)
}

// ShortestPath coordinates the distributed BFS/Dijkstra
func (r *RouterService) ShortestPath(ctx context.Context, req *pb.ShortestPathRequest) (*pb.ShortestPathResponse, error) {
	var path []string
	var distance float64
	var err error

	if req.Algorithm == "Dijkstra" {
		path, distance, err = algorithms.DistributedDijkstra(ctx, r, req.StartNodeId, req.EndNodeId)
	} else {
		// Default to BFS
		path, distance, err = algorithms.DistributedBFS(ctx, r, req.StartNodeId, req.EndNodeId)
	}

	if err != nil {
		return nil, err
	}

	return &pb.ShortestPathResponse{
		Path:     path,
		Distance: distance,
	}, nil
}
