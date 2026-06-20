package config

import (
	"hash/fnv"
)

// ShardConfig holds the mapping of shards to addresses.
type ShardConfig struct {
	Shards []string // List of shard addresses (e.g., "localhost:50051", "localhost:50052")
}

// NewShardConfig creates a simple static config.
func NewShardConfig(addresses []string) *ShardConfig {
	return &ShardConfig{
		Shards: addresses,
	}
}

// GetShardForNode returns the shard address responsible for a given node ID.
func (c *ShardConfig) GetShardForNode(nodeID string) string {
	h := fnv.New32a()
	h.Write([]byte(nodeID))
	idx := h.Sum32() % uint32(len(c.Shards))
	return c.Shards[idx]
}

// GetAllShards returns all shard addresses.
func (c *ShardConfig) GetAllShards() []string {
	return c.Shards
}
