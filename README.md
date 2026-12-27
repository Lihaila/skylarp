# skylarp

A clean-room, multi-path, loss-resilient UDP tunnel protocol built in pure Go (zero external dependencies) for degraded, high-loss, and filtered international network paths — natively integrated into [Skylark](https://github.com/Lihaila/skylark) (`sing-box`).

## Key Features

- **Loss-Tolerant Paced Streams**: Terminates TCP at the tunnel edge into multiplexed, SACK-driven reliable streams with BBR-inspired delivery-rate pacing that does **not** collapse throughput on random packet loss.
- **Adaptive $GF(2^8)$ RLNC FEC + HARQ**: Systematic linear network coding (0 added send latency) that dynamically adjusts redundancy from peer-reported loss (0 overhead on clean links; <0.1% residual loss on degraded links), backed by targeted HARQ secondary repair for burst losses.
- **Single-Session Multipath UDP Bonding**: Spreads traffic across $N$ independent UDP sockets / port ranges / IPv4+IPv6 endpoints under one logical session, evading per-flow UDP QoS policers and seamlessly migrating across Wi-Fi ↔ 5G changes.
- **QUIC Mimicry & Active-Probe Fallback**: Opens sessions inside RFC 9000/9001 QUIC v1 Initial packets carrying a Chrome HTTP/3 TLS 1.3 ClientHello (configurable SNI) and transports data as QUIC 1-RTT Short Header packets. Unauthenticated prober traffic is transparently relayed to a real HTTP/3 site with RFC 9000 3x anti-amplification and SSRF protection. Also supports `tls` and `plain` zero-fixed-byte obfuscation modes.
- **Post-Quantum Hybrid Handshake**: 1-RTT X25519 + PSK establishment with non-blocking background `ML-KEM-768` (Go stdlib `crypto/mlkem`) Epoch 1 key upgrade, 4096-bit multipath replay filter, and constant-time multi-user authentication.
- **Auto PMTU & Drop-Window Shaping**: Probes path MTU and middlebox length-based drop windows, padding affected packets inside the AEAD envelope.
- **Mobile-Ready (`with_low_memory`)**: Built-in low-memory profile for iOS 50 MiB Network Extension limits and `ListenPacketFunc` socket injection for Android `VpnService.protect()`.

## Quick Start

### Server

```bash
go build ./cmd/skylarp-server

# Generate a strong password
PW=$(./skylarp-server -gen-password)

# Print a ready-to-import skylarp:// share link
./skylarp-server -listen :55001 -password "$PW" -link YOUR_SERVER_IP:55001 -sni www.bing.com -name MyNode

# Run the server
SKYLARP_PASSWORD="$PW" ./skylarp-server -listen :55001 -fallback www.bing.com:443
```

### Standalone Client (SOCKS5 + HTTP CONNECT)

```bash
go build ./cmd/skylarp-cli
./skylarp-cli -link 'skylarp://PASSWORD@YOUR_SERVER_IP:55001?look=quic&sni=www.bing.com&paths=4&fec=1&harq=1#MyNode' -socks 127.0.0.1:10808
```

### Share Link Format

```text
skylarp://PASSWORD@host:port?look=quic&sni=www.bing.com&paths=4&fec=1&harq=1&up=50&down=200#NodeName
```

## Verification & Weak-Network Benchmarks

```bash
go test -v -race ./...
go test -tags with_low_memory ./...
```

See [PROTOCOL.md](PROTOCOL.md) for the wire protocol specification.

## License

MIT License. Copyright (c) 2026 Lihai La LLC.
