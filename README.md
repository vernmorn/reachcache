# ReachCache

一个可嵌入 Go 进程的分布式缓存库：单机模式提供带字节预算、TTL 与淘汰策略的本地缓存；分布式模式以 **owner-only（归属节点独占缓存）+ 单跳转发** 为模型，把请求路由到一致性哈希选出的归属节点，只有归属节点缓存数据并执行回源。

v0.2.0 是一次完全重写，不保留 v0.1.x 的 API 兼容。

## 特性

- **两种本地存储策略**：`LRU` 与重写的 `LRU-2`（SLRU，probation + protected，抵御扫描污染），统一执行全局字节预算、TTL、过期清理与淘汰
- **接口驱动**：公开 `store.Store` 接口与自定义 `GroupConfig.NewStore` 工厂
- **并发安全**：回源防覆盖（按 key 版本 + Clear epoch）、singleflight 请求合并（等待者可独立取消）、锁外异步串行淘汰回调
- **owner-only 分布式模型**：非归属节点不保存副本，转发只有一跳，永不递归；拓扑稳定时不存在跨节点副本陈旧
- **一致性哈希**：确定性哈希环快照（固定 100 虚拟节点、CRC32、`self` 始终入环），节点间不再各自重平衡
- **gRPC + Protobuf**：标准 gRPC status 错误映射、`ttl_ns`、`ctx` 透传与默认 RPC 超时、消息大小限制、标准健康检查
- **默认安全的集群通信**：fail-closed（默认要求 TLS + Token）；明文/无认证必须显式 `AllowInsecure`；etcd 独立配置 TLS/账号密码
- **服务发现可替换**：公开 `Resolver` / `Registrar` 接口，内置 `StaticResolver` 与 `EtcdResolver`
- **可观测**：强类型 `Stats` 快照，可选 `slog.Logger`，无强制日志依赖

## 环境要求

- Go 1.26+

## 安装

```bash
go get github.com/vernmorn/reachcache@v0.2.0
```

## 快速开始

### 单机模式

```go
package main

import (
    "context"
    "fmt"
    "log"
    "time"

    "github.com/vernmorn/reachcache"
)

func main() {
    group, err := reachcache.NewGroup(reachcache.GroupConfig{
        Name:     "users",
        MaxBytes: 64 << 20,
        TTL:      10 * time.Minute,
        Getter: reachcache.GetterFunc(func(ctx context.Context, key string) ([]byte, error) {
            return loadUserFromDB(ctx, key)
        }),
    })
    if err != nil {
        log.Fatal(err)
    }
    defer group.Close()

    ctx := context.Background()

    // 第一次 Get 回源并缓存，第二次命中本地缓存。
    v, err := group.Get(ctx, "user:42")
    if err != nil {
        log.Fatal(err)
    }
    fmt.Println(v.String())

    // 主动写入，使用 Group 默认 TTL。
    if err := group.Set(ctx, "user:7", []byte(`{"name":"Alice"}`)); err != nil {
        log.Fatal(err)
    }
    // 单独指定 TTL：0 表示永不过期。
    if err := group.SetWithTTL(ctx, "user:8", []byte("v"), time.Minute); err != nil {
        log.Fatal(err)
    }

    st := group.Stats()
    fmt.Printf("hits=%d misses=%d loads=%d entries=%d bytes=%d\n",
        st.Hits, st.Misses, st.Loads, st.Entries, st.Bytes)
}
```

`Group.Get` 返回不可变的 `ByteView`：`ByteSlice()` 和 `String()` 都返回拷贝，不暴露内部切片。`Set` / `SetWithTTL` 会在入口拷贝传入的 `[]byte`。

### 分布式模式

```go
resolver := reachcache.NewStaticResolver(
    "10.0.0.1:8001",
    "10.0.0.2:8001",
)

node, err := reachcache.NewNode(reachcache.NodeConfig{
    ServiceName:   "users-cache",
    ListenAddr:    ":8001",
    AdvertiseAddr: "10.0.0.1:8001",
    Discovery:     resolver,
    TLS: &reachcache.TLSConfig{
        CertFile:   "node.crt",
        KeyFile:    "node.key",
        CAFile:     "ca.pem",
        ServerName: "cache.internal",
    },
    AuthToken: os.Getenv("REACHCACHE_TOKEN"),
})
if err != nil {
    log.Fatal(err)
}

group, err := node.NewGroup(reachcache.GroupConfig{
    Name:     "users",
    MaxBytes: 64 << 20,
    TTL:      10 * time.Minute,
    Getter:   getter,
})
if err != nil {
    log.Fatal(err)
}

startCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
defer cancel()
if err := node.Start(startCtx); err != nil {
    log.Fatal(err)
}
defer func() {
    closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
    defer closeCancel()
    _ = node.Close(closeCtx)
}()

// 任意节点通过同一个 Group 名称访问；非归属节点自动单跳转发到 owner。
v, err := group.Get(context.Background(), "user:42")
```

> `TLS` 与 `AuthToken` 同时配置为生产默认；如需明文/免认证开发模式必须显式设置 `AllowInsecure: true`（会记录警告）。etcd 发现配置见下文。

## 核心概念

### Group

`Group` 是带独立存储、默认 TTL、回源函数与统计的命名空间。

```go
type GroupConfig struct {
    Name     string        // 必填，匹配 [A-Za-z0-9._-]{1,128}
    MaxBytes int64         // 必填，> 0
    TTL      time.Duration // 0 表示永不过期，负值非法
    Getter   Getter        // 可为 nil，未命中直接返回 ErrNotFound
    Store    store.Config  // 淘汰策略等参数，零值取默认
    NewStore func(store.Options) (store.Store, error) // 可选自定义 Store 工厂
    Logger   *slog.Logger  // 可选
}
```

| 方法 | 说明 |
| --- | --- |
| `NewGroup(cfg GroupConfig) (*Group, error)` | 创建单机 Group；参数非法返回包装 `ErrInvalidConfig` 的错误 |
| `(*Group).Get(ctx, key) (ByteView, error)` | 本地命中或回源；集群中非归属节点单跳转发 |
| `(*Group).Set(ctx, key, value []byte) error` | 使用 Group 默认 TTL 写入；集群中转发给 owner |
| `(*Group).SetWithTTL(ctx, key, value []byte, ttl time.Duration) error` | 显式 TTL；`ttl < 0` 返回 `ErrInvalidTTL`，`0` 永不过期 |
| `(*Group).Delete(ctx, key) error` | 幂等删除；集群中转发给 owner |
| `(*Group).Clear()` | 清空**本节点该 Group** 的本地缓存并推进 epoch；不清理远端或数据源 |
| `(*Group).Stats() Stats` | 返回各字段独立原子读取的快照 |
| `(*Group).Close()` | 幂等关闭：拒绝新请求、取消回源、等待在途操作及已解耦的回源、排空回调队列 |

### Node

`Node` 是一个集群成员，持有一个节点独占的 gRPC 服务端、节点间客户端连接池、一致性哈希环、Group 表、发现组件。

```go
type NodeConfig struct {
    ServiceName     string        // 必填，匹配 [A-Za-z0-9._-]{1,128}
    ListenAddr      string        // 必填，如 ":8001"
    AdvertiseAddr   string        // 必填，"host:port"，其他节点访问本节点的地址
    Discovery       Resolver      // 必填
    TLS             *TLSConfig    // 生产默认必填
    AuthToken       string        // 生产默认必填
    AllowInsecure   bool          // 显式开启明文/免认证开发模式
    MaxMessageBytes int           // 默认 4 MiB
    RPCTimeout      time.Duration // 默认 5s，仅当调用方 ctx 无 deadline 时附加
    Logger          *slog.Logger
}
```

| 方法 | 说明 |
| --- | --- |
| `NewNode(cfg NodeConfig) (*Node, error)` | 校验并装配组件，不做网络 I/O |
| `(*Node).NewGroup(cfg GroupConfig) (*Group, error)` | 创建并注册 Group（RPC 按名称查找）；重名返回 `ErrGroupExists` |
| `(*Node).Start(ctx) error` | 开始监听、注册、发现并等待首份成员快照；失败自动回滚；成功后重复调用返回 nil |
| `(*Node).Close(ctx) error` | 幂等优雅关闭：注销、停止发现、优雅停 gRPC（ctx 超时强制停止）、关连接池、关 Group、关 Resolver |

所有节点应运行相同的一致性哈希算法版本（v0.2.0 固定为算法 v1）。

### Store

```go
type Store interface {
    Get(key string) (Value, bool)
    Set(key string, value Value, ttl time.Duration) error
    Delete(key string) bool
    Clear()
    Len() int
    Stats() Stats
    Close()
}

type Config struct {
    Policy          Policy                        // "lru" | "lru2"（零值 → "lru2"）
    Buckets         int                           // 分片数，2 的幂，1..1024（零值 → 16）
    ProtectedRatio  float64                       // 仅 LRU-2，protected 目标占比 (0,1)（零值 → 0.8）
    CleanupInterval time.Duration                 // 过期清理间隔（零值 → 1 分钟，不可为负）
    OnEvicted       func(key string, value Value) // 可选淘汰回调
    Logger          *slog.Logger                  // 可选
}
```

- 每个 key 在 Store 中只有唯一一份 entry，`Bytes = Σ(len(key) + value.Len())`，全局字节预算对 LRU/LRU-2 都生效；单条超过 `MaxBytes` 返回 `ErrValueTooLarge`。
- LRU：分片双向链表 + map；LRU-2：每分片 `probation`/`protected` 两级队列，命中 `probation` 晋升、`protected` 超出分片目标比例后降级到 `probation`，淘汰优先 `probation` 尾部。
- 过期采用惰性删除（`Get`/`Delete`）+ 定期清理 goroutine；`Len()` 只统计未过期条目。
- `OnEvicted` 在容量淘汰、`Delete`、`Clear`、过期移除时触发（`Close` 不触发），统一由每 Store 独立 goroutine 异步串行 FIFO 投递、完全脱离 Store/Group 锁，可安全重入缓存 API；`Close` 等待队列排空。慢回调会延迟后续回调与 `Close`，但不会阻塞缓存读写。

### ByteView 与错误

- `NewByteView(b)` 拷贝输入；`Len()` / `ByteSlice()` / `String()`；不再暴露内部切片的 `Bytes()`。
- 公开哨兵错误：`ErrGroupClosed`、`ErrGroupNotFound`、`ErrGroupExists`、`ErrKeyRequired`、`ErrInvalidTTL`、`ErrValueTooLarge`、`ErrNotFound`、`ErrGetterPanic`、`ErrPeerUnavailable`、`ErrInvalidConfig`。
- Getter 返回错误时 `Get` 返回 `reachcache: getter for "<key>": %w`，保留 `errors.Is/As` 链；Getter 返回 `ErrNotFound` 仍可用 `errors.Is(err, ErrNotFound)` 判断；Getter panic 转为包装 `ErrGetterPanic` 的错误并且可恢复。
- 跨节点错误包装为 `*reachcache.PeerError{Op, Addr, Group, Key, Code, Msg, Err}`：可用 `errors.As(err, &peerErr)` 读取 gRPC Code/Msg；对应场景可用 `errors.Is` 匹配本地哨兵错误（如远端 group 不存在 → `ErrGroupNotFound`、远端拒绝值超限 → `ErrValueTooLarge`、连接不可用 → `ErrPeerUnavailable`）。

## Stats

```go
type Stats struct {
    Name          string
    Closed        bool
    Hits          uint64        // 本地缓存命中次数
    Misses        uint64        // 本地缓存未命中次数
    Loads         uint64        // 实际调用 Getter 的次数
    LoadErrors    uint64        // Getter 错误或 panic 次数
    LoadDuration  time.Duration // Getter 累计耗时
    Forwards      uint64        // 本节点转发给远端 owner 的请求数
    ForwardErrors uint64        // 转发失败数
    Entries       int           // 有效条目数（不含已过期）
    Bytes         int64         // 当前占用字节（key + value）
    MaxBytes      int64
    Evictions     uint64        // 容量淘汰次数
    Expirations   uint64        // 过期移除次数
}
```

`Stats()` 是各字段的瞬时快照，不保证跨字段同一时刻一致。命中与转发的统计分别记在对应节点：被转发的请求不计入调用方的 `Hits/Misses`，在归属节点计入本地缓存命中/未命中与 `Loads`。

## 分布式模型与一致性边界

- **归属**: 每个 key 的 owner 由确定性哈希环从成员集合选出：`100` 个虚拟节点/成员，`crc32.ChecksumIEEE("reachcache-v1#"+addr+"#"+i)`，key 哈希为 `crc32.ChecksumIEEE(key)`，顺时针二分查找并回绕。成员集合使用发现快照，且始终并入本节点 `AdvertiseAddr`。
- **单跳**: 非 owner 转发 `Get` / `Set` / `SetWithTTL` / `Delete` 给 owner；owner 的 gRPC handler 只执行本地逻辑，永不二次转发。任何请求最多一次网络跳转，不出现 A→B→A 递归。
- **只有 owner 缓存**: 非 owner 不保存副本；远端节点失败时直接返回错误，**不会回退到本地 Getter**。
- **回源防覆盖**: 慢回源期间发生同 key `Set`/`Delete`/`Clear` 时，回源结果不会写回缓存（若已有新值则返回新值，否则返回加载值但不缓存）；`Clear` 通过 epoch 使进行中的回源失效。
- **Context**: 转发透传调用方 `ctx`（取消/截止时间）；调用方无 deadline 时附加 `RPCTimeout`。调用方提前取消不会取消已经启动的 Getter 回源（回源继续预热缓存，直到 Group/Node 关闭时由生命周期 ctx 取消）。
- **拓扑变更**: 拓扑稳定时无跨节点副本陈旧；成员变更/发现滞后/分区期间可能出现不同节点环视图不一致，本设计不保证该窗口内的强一致或写不丢失，拓扑稳定后以新 owner 的缓存/数据源为准。
- **逐出回调**: 所有回调异步、锁外、可重入；`Group.Close` / `Node.Close` 会排空已入队回调。

更完整的不变量、锁序与实现细节见 [docs/DESIGN.md](docs/DESIGN.md)。

## 服务发现

```go
type Resolver interface {
    Watch(ctx context.Context, service string) (<-chan []string, error)
    Close() error
}
type Registrar interface {
    Register(ctx context.Context, service, addr string) error
    Deregister(ctx context.Context, service, addr string) error
}
```

- `Node` 在 `Start` 时若 `Discovery` 实现 `Registrar` 则调用 `Register`，`Close` 时调用 `Deregister`；不实现时只读成员快照（如 `StaticResolver`）。
- 每个 `Node` 应独占自己的 `Resolver` 实例；`Node.Close` 会调用 `Resolver.Close`。

### StaticResolver

```go
resolver := reachcache.NewStaticResolver("10.0.0.1:8001", "10.0.0.2:8001")
resolver.SetMembers([]string{"10.0.0.1:8001", "10.0.0.2:8001", "10.0.0.3:8001"})
defer resolver.Close()
```

成员做去重排序；Watch 立即收到当前完整快照；`SetMembers` 对每个 watcher 使用容量 1 的 latest-wins 缓冲。适合测试、单进程多节点和固定拓扑。

### EtcdResolver

```go
discovery, err := reachcache.NewEtcdResolver(reachcache.EtcdResolverConfig{
    Endpoints: []string{"127.0.0.1:2379"},
    TLS: &reachcache.EtcdTLSConfig{
        CAFile:     "etcd-ca.pem",
        CertFile:   "etcd-client.crt",
        KeyFile:    "etcd-client.key",
        ServerName: "etcd.internal",
    },
    Username: "reachcache",
    Password: "secret",
    // LeaseTTL 默认 15s；DialTimeout 默认 5s；AllowInsecure 显式允许明文 etcd
})
```

- 默认 fail-closed：未配置 TLS 时必须显式 `AllowInsecure: true`；用户名/密码必须成对；TLS 最低 1.2，客户端证书与私钥成对。
- 键空间固定 `/reachcache/v1/services/{service}/members/{addr}`（前缀带结尾 `/`，`cache` 不会匹配 `cache-admin`）。
- `Register` 创建租约并写入成员键，后台 KeepAlive；keepalive 丢失时指数退避重建租约并重新注册；`Deregister` 幂等并撤销租约。
- `Watch` 先全量 Get 当前成员与 revision，再从 revision+1 开始 Watch；Watch 报错/压缩/断流时退避并全量重同步后重建 Watch；只有 ctx 取消或 `Close` 才关闭通道。

## 安全

- **默认 fail-closed**: `NewNode` 未同时提供 `TLS` 与 `AuthToken` 时返回 `ErrInvalidConfig`，除非显式 `AllowInsecure: true`（记录警告）。etcd 发现同理。
- **节点间 TLS**: 服务端加载 `CertFile/KeyFile`（TLS ≥ 1.2）；客户端使用 `CAFile`（空则系统根证书）与 `ServerName`（空则取目标 host）校验服务端证书。
- **Token**: 客户端每次 RPC 携带 `authorization: Bearer <token>`；服务端常量时间比对，缺失/错误返回 `Unauthenticated`；标准 gRPC 健康检查免认证。
- **消息限制**: `MaxMessageBytes` 同时限制收发；超限映射为 `ErrValueTooLarge`。
- 不内置 HTTP stats 管理接口；由业务层读取 `Group.Stats()` 自行暴露并做访问控制。

## 示例

- 单机：[examples/single](examples/single/README.md)（`go run ./examples/single`）
- 双节点静态发现：[examples/cluster](examples/cluster/README.md)（`go run ./examples/cluster`）

## 测试与基准

```bash
go test ./...
go test -race ./...
go vet ./...
go build ./...

# 可选：真实 etcd 集成测试（默认跳过）
REACHCACHE_ETCD_TEST=1 REACHCACHE_ETCD_ENDPOINTS=127.0.0.1:2379 \
  go test -run TestEtcdResolverIntegration .

# 基准
go test -run '^$' -bench . -benchtime=300ms ./store/... .
```

基准结果与环境见 [docs/BENCHMARKS.md](docs/BENCHMARKS.md)。

## 文档

- [设计文档](docs/DESIGN.md)
- [基准报告](docs/BENCHMARKS.md)
- [变更日志](CHANGELOG.md)

## 版本与兼容性

v0.2.0 是破坏性重写：无 v0.1.x 兼容层，旧版本停留在 tag `v0.1.1` / `v0.1.2`；迁移请直接按本文档 v2 API 重写调用方。v0.2.0 之前的历史分支已清理。

## Acknowledge

ReachCache 的设计参考了 [groupcache](https://github.com/golang/groupcache) 与 [KamaCache](https://github.com/youngyangyang04/KamaCache-Go)，在此致谢。

## License

Apache License 2.0
