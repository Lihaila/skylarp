# skylarp

**English** | [简体中文](README.zh-CN.md)

[![CI](https://github.com/Lihaila/skylarp/actions/workflows/ci.yml/badge.svg)](https://github.com/Lihaila/skylarp/actions/workflows/ci.yml)

A clean-room, multi-path, loss-resilient UDP tunnel protocol built in pure Go (**zero external dependencies**) for degraded, high-loss, and filtered international network paths — natively integrated into [Skylark](https://github.com/Lihaila/skylark) (`sing-box`).

![skylarp Weak-Network Benchmark](docs/images/benchmark-chart.png)

## Why skylarp?

Standard proxy protocols suffer severe throughput collapse and latency stalls on lossy cross-border links (5%–20% packet loss, jitter, UDP throttling, or middlebox packet-length drop windows). `skylarp` solves these at the transport layer:

- **Loss-Tolerant Paced Streams**: Terminates TCP at the tunnel edge into multiplexed, SACK-driven reliable streams with BBR-inspired delivery-rate pacing that **does not halve throughput on random packet loss**, plus dual-path selective retransmission under heavy loss.
- **Adaptive $GF(2^8)$ RLNC FEC + HARQ**: Systematic linear network coding (zero added send latency) that dynamically adjusts redundancy from peer-reported loss (0 overhead on clean links; **100% UDP delivery even at 15% each-way / 27.8% round-trip raw loss**), backed by targeted HARQ secondary repairs for burst losses.
- **Single-Session Multipath UDP Bonding**: Spreads traffic across $N$ independent UDP sockets / port ranges / IPv4+IPv6 endpoints under one logical session, evading per-flow UDP QoS policers and seamlessly migrating across Wi-Fi ↔ 5G handoffs without dropping active connections.
- **QUIC Mimicry & Active-Probe Fallback**: Opens sessions inside RFC 9000/9001 QUIC v1 Initial packets carrying a Chrome HTTP/3 TLS 1.3 ClientHello (configurable SNI) and transports data as QUIC 1-RTT Short Header packets. Unauthenticated prober traffic is transparently relayed to a real HTTP/3 site with RFC 9000 3x anti-amplification and SSRF protection. Also supports `tls` and `plain` zero-fixed-byte obfuscation modes.
- **Post-Quantum Hybrid Handshake**: 1-RTT `X25519 + PSK` establishment with non-blocking background **`ML-KEM-768`** (Go stdlib `crypto/mlkem`) Epoch 1 key upgrade, 4096-bit multipath replay filter, and constant-time multi-user authentication.
- **Auto PMTU & Drop-Window Shaping**: Probes path MTU and middlebox length-based drop windows, automatically padding affected packets inside the AEAD envelope to empirically proven-good sizes.
- **Mobile & `sing-box` Ready (`with_low_memory`)**: Built-in low-memory profile for iOS 50 MiB Network Extension limits and `ListenPacketFunc` socket injection for Android `VpnService.protect()`.

## Benchmark & Test Results

Measured on our controlled bidirectional impairment simulator (QUIC mimicry, 4-path multipath, ML-KEM-768 PQ active, 512 KiB bidirectional TCP echo + 100 UDP datagrams per scenario):

| Path Profile | One-Way Loss | Raw Round-Trip Loss | Base RTT (+Jitter) | TCP Stream Throughput | UDP Delivery (Raw → FEC+HARQ) | Post-Quantum |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| **Clean** | 0% | 0.0% | 40 ms (+4 ms) | **79.12 Mbps** (106 ms) | 100.0% → **100.0%** | `ML-KEM-768` ✓ |
| **Moderate** | 5% | 9.8% | 100 ms (+15 ms) | **19.04 Mbps** (440 ms) | 92.0% → **100.0%** | `ML-KEM-768` ✓ |
| **Harsh** | 10% | 19.0% | 140 ms (+25 ms) | **9.56 Mbps** (877 ms) | 85.0% → **100.0%** | `ML-KEM-768` ✓ |
| **Extreme** | 15% | 27.8% | 160 ms (+30 ms) | **7.72 Mbps** (1086 ms) | 73.0% → **100.0%** | `ML-KEM-768` ✓ |

![skylarp Test Results Terminal](docs/images/test-results-terminal.png)

Additional verified tests:
- **Mid-Stream Wi-Fi ↔ 5G Migration**: 100% intact across `quic`, `tls`, and `plain` modes.
- **Drop-Window Auto-Avoidance**: Automatically detects a `[320..420]` byte drop window (`drop=[261, 480]`) and delivers 10/10 packets cleanly via inside-AEAD padding.
- **RFC 9001 Appendix A.1 Vectors & Active-Probe Resistance**: Verified exact Initial IV vectors and 0-byte silent drop for unauthenticated non-QUIC probes.
- **`sing-box` v1.14.4 Integration**: End-to-end `inbound` + `outbound` + `experimental/libbox` (`with_low_memory`) passing.

## Quick Start

### 1. Server

```bash
go build -trimpath -ldflags "-s -w" ./cmd/skylarp-server

# Generate a strong random password
PW=$(./skylarp-server -gen-password)

# Print a ready-to-import skylarp:// share link (paste or scan QR in Skylark)
./skylarp-server -listen :55001 -password "$PW" -link YOUR_SERVER_IP:55001 -sni www.bing.com -name MyNode

# Start the server
SKYLARP_PASSWORD="$PW" ./skylarp-server -listen :55001 -fallback www.bing.com:443
```

### 2. Standalone Client (SOCKS5 + HTTP CONNECT)

```bash
go build -trimpath -ldflags "-s -w" ./cmd/skylarp-cli
./skylarp-cli -link 'skylarp://PASSWORD@YOUR_SERVER_IP:55001?look=quic&sni=www.bing.com&paths=4&fec=1&harq=1#MyNode' -socks 127.0.0.1:10808
```

### 3. Share Link Format

```text
skylarp://PASSWORD@host:port?look=quic&sni=www.bing.com&paths=4&fec=1&harq=1&up=50&down=200#NodeName
```

### 4. `sing-box` Outbound JSON (Skylark)

```json
{
  "type": "skylarp",
  "tag": "proxy",
  "server": "YOUR_SERVER_IP",
  "server_port": 55001,
  "password": "YOUR_PASSWORD",
  "look": "quic",
  "sni": "www.bing.com",
  "paths": 4,
  "fec": { "enabled": true, "harq": true },
  "up_mbps": 50,
  "down_mbps": 200
}
```

## Running Tests Locally

```bash
go test -v -race ./...
go test -tags with_low_memory ./...
```

See [PROTOCOL.md](PROTOCOL.md) for the complete wire protocol specification.

## License

[GNU GPLv3](COPYING). Copyright (C) 2026 Lihai La LLC. See [LICENSE](LICENSE).

For closed-source commercial integration without GPLv3 copyleft obligations, commercial dual-licensing is available from Lihai La LLC (`support@lihaila.com`).
