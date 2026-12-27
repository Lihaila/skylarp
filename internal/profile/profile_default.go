//go:build !with_low_memory

package profile

const (
	LowMemory           = false
	DefaultPaths        = 4
	DefaultConnWindow   = 32 << 20 // 32 MiB
	DefaultStreamWindow = 8 << 20  // 8 MiB
	MaxFECCacheGens     = 64
	MaxFECRecvGens      = 64
	PacketPoolSize      = 2048
)
