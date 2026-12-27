# skylarp

[English](README.md) | **简体中文**

[![CI](https://github.com/Lihaila/skylarp/actions/workflows/ci.yml/badge.svg)](https://github.com/Lihaila/skylarp/actions/workflows/ci.yml)

专为高丢包、高抖动及受限跨国网络环境打造的 **Clean-room 自研多路径抗丢包 UDP 隧道协议**。100% 纯 Go 标准库实现（**零外部第三方依赖**），已原生集成进 [Skylark](https://github.com/Lihaila/skylark)（`sing-box` 内核，覆盖 Android / iOS / macOS / Windows / Linux 全平台）。

![skylarp 弱网基准测试结果](docs/images/benchmark-chart.png)

## 核心特性

传统代理协议在跨国劣化链路（5%–20% 丢包、高抖动、单流 UDP 限速或中间盒特定包长静默丢弃）上极易出现吞吐雪崩与卡顿，`skylarp` 从传输层彻底解决这些痛点：

- **抗随机丢包多路复用流（Paced Streams）**：在隧道边缘终结 TCP，采用 SACK 驱动的多路复用可靠流 + 类 BBR Delivery-Rate Pacing 拥塞控制，**不因随机链路丢包而腰斩窗口**；高丢包时自动开启双路径选择性重传，大幅降低长尾延迟。
- **自适应 $GF(2^8)$ RLNC FEC + HARQ**：系统性线性网络编码（原始包 0 延迟发出），根据对端回传的实时丢包率动态计算最小冗余度（干净链路 0 额外开销；**双向 15% / 往返 27.8% 极端丢包下仍实现 100% UDP 交付**），并配合 HARQ 精准补救连续突发丢包。
- **单会话多路径 UDP 绑定（Multipath）**：单一逻辑会话同时调度 $N$ 条独立 UDP Socket（支持多端口范围与 IPv4/IPv6 双栈），规避运营商单五元组 UDP QoS 限速；支持手机 **Wi-Fi ↔ 5G 切网无感连接迁移**，不断开活跃连接。
- **QUIC 拟态与主动探测透明回落**：建连首包封装为合规 RFC 9000/9001 QUIC v1 Initial（内嵌模拟 Chrome HTTP/3 的 TLS 1.3 ClientHello 与可配置 SNI），数据包采用 QUIC 1-RTT Short Header 格式；非认证探测流量透明回落至真实 HTTP/3 站点（严格遵守 RFC 9000 3x 防放大限制并拦截内网 SSRF）。同时支持 `tls` 与 `plain` 零固定字节混淆模式。
- **后量子混合加密握手**：1-RTT `X25519 + PSK` 建连即用，后台无阻塞升级 **`ML-KEM-768`**（Go 标准库 `crypto/mlkem`）Epoch 1 会话密钥；4096-bit 多路径滑动防重放窗口，支持多用户常量时间鉴权与热重载。
- **PMTU 与 Drop-Window 自动整形**：自动探测链路 MTU 与中间盒静默丢包的特定包长区间，命中区间的包在 AEAD 密文内部自动填充至实测可靠包长，彻底规避长度黑洞。
- **移动端与 `sing-box` 深度适配**：支持 `with_low_memory` 构建标签严格控制内存占用（适配 iOS 50 MiB Network Extension 红线），并通过 `ListenPacketFunc` 无缝对接 Android `VpnService.protect()` 与各端路由保护。

## 弱网实测与基准结果

在可控双向劣化仿真链路下实测（QUIC 拟态 + 4 路多路径 + ML-KEM-768 后量子开启，每档运行 512 KiB 双向 TCP 回环与 100 个 UDP 数据报测试）：

| 链路场景 | 单向丢包率 | 往返原始丢包率 | 基础 RTT（+抖动） | TCP 流吞吐（512 KiB 回环） | UDP 交付率（原始 → FEC+HARQ） | 后量子加密 |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| **干净链路** | 0% | 0.0% | 40 ms (+4 ms) | **79.12 Mbps** (106 ms) | 100.0% → **100.0%** | `ML-KEM-768` ✓ |
| **中度劣化** | 5% | 9.8% | 100 ms (+15 ms) | **19.04 Mbps** (440 ms) | 92.0% → **100.0%** | `ML-KEM-768` ✓ |
| **重度跨国弱网** | 10% | 19.0% | 140 ms (+25 ms) | **9.56 Mbps** (877 ms) | 85.0% → **100.0%** | `ML-KEM-768` ✓ |
| **极端劣化链路** | 15% | 27.8% | 160 ms (+30 ms) | **7.72 Mbps** (1086 ms) | 73.0% → **100.0%** | `ML-KEM-768` ✓ |

![skylarp 终端测试完整输出](docs/images/test-results-terminal.png)

其他已通过验证的专项测试：
- **传输中 Wi-Fi ↔ 5G 切网迁移**：`quic`、`tls`、`plain` 三种模式全量通过，连接不中断、数据 100% 完整。
- **Drop-Window 自动规避**：在中间盒强制静默丢弃 `[320..420]` 字节数据包的环境下，自动校准识别出 `[261, 480]` 规避区间并完成 10/10 包无损交付。
- **RFC 9001 Appendix A.1 标准向量 & 主动探测防护**：精确匹配官方测试向量，非法非 QUIC 探测包静默回 0 字节。
- **`sing-box` v1.14.4 全链路集成**：`inbound` + `outbound` 端到端通过，`experimental/libbox`（含 `with_low_memory`）编译通过。

## 快速开始

### 1. 部署服务端

```bash
go build -trimpath -ldflags "-s -w" ./cmd/skylarp-server

# 生成高强度随机密码
PW=$(./skylarp-server -gen-password)

# 打印可直接导入 Skylark 的 skylarp:// 分享链接
./skylarp-server -listen :55001 -password "$PW" -link 你的服务器IP:55001 -sni www.bing.com -name MyNode

# 启动服务端
SKYLARP_PASSWORD="$PW" ./skylarp-server -listen :55001 -fallback www.bing.com:443
```

### 2. 独立命令行客户端（SOCKS5 + HTTP CONNECT）

```bash
go build -trimpath -ldflags "-s -w" ./cmd/skylarp-cli
./skylarp-cli -link 'skylarp://PASSWORD@你的服务器IP:55001?look=quic&sni=www.bing.com&paths=4&fec=1&harq=1#MyNode' -socks 127.0.0.1:10808
```

### 3. 分享链接格式

```text
skylarp://PASSWORD@host:port?look=quic&sni=www.bing.com&paths=4&fec=1&harq=1&up=50&down=200#节点名称
```

### 4. `sing-box` Outbound 配置示例（Skylark）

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

## 本地复现测试

```bash
go test -v -race ./...
go test -tags with_low_memory ./...
```

完整线协议帧格式与状态机请参阅 [PROTOCOL.md](PROTOCOL.md)。

## 许可证

采用 [GNU GPLv3](COPYING) 开源协议（与 Skylark 保持一致）。Copyright (C) 2026 Lihai La LLC，详见 [LICENSE](LICENSE)。

如需在闭源商业产品中集成（豁免 GPLv3 开源传染义务），可联系 Lihai La LLC（`support@lihaila.com`）获取商业双许可授权。
