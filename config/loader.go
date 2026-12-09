// package config

import (
	"errors"
	"strings"
	"time"

	"github.com/spf13/viper"
)

// Config contains the full runtime configuration for a D2OS node.
type Config struct {
	Node            NodeConfig            `mapstructure:"node"`
	Gossip          GossipConfig          `mapstructure:"gossip"`
	FailureDetector FailureDetectorConfig `mapstructure:"failure_detector"`
	HashRing        HashRingConfig        `mapstructure:"hash_ring"`
	Lease           LeaseConfig           `mapstructure:"lease"`
	Raft            RaftConfig            `mapstructure:"raft"`
	Ports           PortsConfig           `mapstructure:"ports"`
	Log             LogConfig             `mapstructure:"log"`
}

// NodeConfig describes node identity and bootstrap peers.
type NodeConfig struct {
	ID      string   `mapstructure:"id"`
	Address string   `mapstructure:"address"`
	Peers   []string `mapstructure:"peers"`
}

// GossipConfig configures gossip dissemination and anti-entropy.
type GossipConfig struct {
	Interval            time.Duration `mapstructure:"interval"`
	Fanout              int           `mapstructure:"fanout"`
	AntiEntropyInterval time.Duration `mapstructure:"antientropy_interval"`
	DedupWindow         int           `mapstructure:"dedup_window"`
}

// FailureDetectorConfig configures phi accrual behavior.
type FailureDetectorConfig struct {
	WindowSize    int     `mapstructure:"window_size"`
	BaseThreshold float64 `mapstructure:"base_threshold"`
	SensitivityK  float64 `mapstructure:"sensitivity_k"`
}

// HashRingConfig configures consistent hashing.
type HashRingConfig struct {
	VirtualNodes  int     `mapstructure:"virtual_nodes"`
	LoadThreshold float64 `mapstructure:"load_threshold"`
}

// LeaseConfig configures task lease behavior.
type LeaseConfig struct {
	TTL                time.Duration `mapstructure:"ttl"`
	ClockSkewTolerance time.Duration `mapstructure:"clock_skew_tolerance"`
}

// RaftConfig configures Raft timing.
type RaftConfig struct {
	HeartbeatTick        int `mapstructure:"heartbeat_tick"`
	ElectionTimeoutTicks int `mapstructure:"election_timeout_ticks"`
}

// PortsConfig defines service ports.
type PortsConfig struct {
	GRPC      int `mapstructure:"grpc"`
	Metrics   int `mapstructure:"metrics"`
	Dashboard int `mapstructure:"dashboard"`
}

// LogConfig configures logging behavior.
type LogConfig struct {
	Level string `mapstructure:"level"`
}

// Load reads config.yaml, binds D2OS_ env vars, and applies schema defaults.
func Load() (*Config, error) {
	v := viper.New()
	v.SetConfigType("yaml")
	v.SetConfigName("config")
	v.AddConfigPath(".")
	v.SetEnvPrefix("D2OS")
	v.SetEnvKeyReplacer(strings.NewReplacer(".", "_"))
	v.AutomaticEnv()

	v.SetDefault("node.id", "")
	v.SetDefault("node.address", "")
	v.SetDefault("node.peers", []string{})
	v.SetDefault("gossip.interval", "500ms")
	v.SetDefault("gossip.fanout", 3)
	v.SetDefault("gossip.antientropy_interval", "10s")
	v.SetDefault("gossip.dedup_window", 5)
	v.SetDefault("failure_detector.window_size", 20)
	v.SetDefault("failure_detector.base_threshold", 8.0)
	v.SetDefault("failure_detector.sensitivity_k", 1.0)
	v.SetDefault("hash_ring.virtual_nodes", 150)
	v.SetDefault("hash_ring.load_threshold", 0.8)
	v.SetDefault("lease.ttl", "30s")
	v.SetDefault("lease.clock_skew_tolerance", "500ms")
	v.SetDefault("raft.heartbeat_tick", 1)
	v.SetDefault("raft.election_timeout_ticks", 10)
	v.SetDefault("ports.grpc", 50051)
	v.SetDefault("ports.metrics", 9090)
	v.SetDefault("ports.dashboard", 8080)
	v.SetDefault("log.level", "info")

	if err := v.ReadInConfig(); err != nil {
		var nf viper.ConfigFileNotFoundError
		if !errors.As(err, &nf) {
			return nil, err
		}
	}

	cfg := &Config{}
	if err := v.Unmarshal(cfg); err != nil {
		return nil, err
	}
	return cfg, nil
}
