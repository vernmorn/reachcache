# ReachCache v2 设计文档

- 状态：Phase 0 交付物（蓝图已确认，待实施）
- 日期：2026-12-30
- 适用：基于 v0.1.1 完全重写，模块路径保持 `github.com/vernmorn/reachcache`
- 兼容性：不保留旧 API；旧版本以 tag `v0.1.x` 形式留在 git 历史中

---

## 1. 背景与目标

### 1.1 为什么重写

v0.1.1 的核心功能完整、测试也能通过，但结构性问题无法靠局部修补解决：

- 默认存储策略 LRU-2 完全不使用 `MaxBytes`，`NewGroup` 的 `cacheBytes` 形同虚设；
- 分布式模型混合了"任意节点本地副本 + 异步单播同步 + 按节点视角自适应重平衡"，没有一致模型，存在路由递归、旧写覆盖新写、删除后复活、节点间环视图不一致；
- 回源结果无条件写回，会覆盖并发写/删除/清空；
- LRU-2 双层各自维护索引，更新后可能读回旧值；LRU 过期读会误删新值；
- gRPC/etcd 默认明文无认证；全局可变状态、panic 构造、锁内回调、非幂等关闭等 API 层面的问题。

### 1.2 目标

1. **正确性可证明**：存储字节预算、TTL、淘汰、并发读写、回源与写操作竞争都有明确不变量与测试。
2. **分布式模型简单**：owner-only、单跳 RPC、无跨节点副本与版本协议。
3. **API 显式可控**：无包级全局状态，构造校验失败返回 `error`，资源所有权与生命周期清晰。
4. **默认安全**：集群通信和 etcd 访问 fail-closed，不安全模式必须显式开启。
5. **可替换**：保留 `Store` 接口抽象，内置 LRU / LRU-2 两种策略；服务发现抽象为 `Resolver`。
6. **可观测**：强类型 `Stats` 快照，可注入 `slog.Logger`，核心不内置管理 HTTP 服务。

### 1.3 非目标（本期不做）

- 跨节点强一致（线性一致读、共识、故障切换不丢更新）；
- 副本复制、多写者冲突解决、跨节点失效广播；
- 磁盘持久化；
- 负缓存、跨节点请求合并；
- 内置 HTTP stats/admin 接口、Prometheus 指标导出；
- 节点配置热更新、滚动升级期间兼容旧协议（v0.1.x 与 v0.2 线协议不兼容）；
- 全局限流、多租户鉴权。

### 1.4 前提约束

- 同一集群的节点必须运行相同的哈希环算法版本（v2 固定算法与虚拟节点数）。
- 用户提供的 `Getter` 必须并发安全并尊重 `ctx` 取消。
- 所有节点时钟无需同步：TTL 以"时长"传输，由归属节点在应用时计时。

---

## 2. 总体架构

### 2.1 分层

| 层 | 组成 | 职责 |
| --- | --- | --- |
| 公开 API | 根包 `reachcache` | `Group`、`Node`、`ByteView`、配置与错误、`Stats` |
| 协调层 | 根包 `group.go` | 本地缓存 + singleflight 回源 + 回源防覆盖 + 路由决策 |
| 存储层 | `store`（公开子包） | 字节预算、TTL、淘汰策略、清理、回调、存储统计 |
| 集群层 | 根包 `node.go` + `internal/transport` | gRPC 服务端/客户端池、owner-only 路由、生命周期 |
| 发现层 | `internal/discovery` | `Resolver`/`Registrar` 接口、Static、etcd 实现 |
| 路由算法 | `internal/ring` | 确定性一致性哈希环（不可变快照） |
| 请求合并 | `internal/flight` | 支持调用方独立取消的 singleflight |
| 协议 | `internal/proto` | Protobuf 定义与生成代码（仅内部使用） |

### 2.2 包结构

```text
reachcache/
  byteview.go          # ByteView
  group.go             # Group、GroupConfig、Getter、回源与版本守卫
  node.go              # Node、NodeConfig、集群装配与生命周期
  errors.go            # 公开哨兵错误
  stats.go             # Stats 结构
  options.go           # 校验辅助与默认值
  resolver.go          # Resolver / Registrar 公开接口、StaticResolver、EtcdResolver 构造入口
  store/               # 公开：Store 接口、引擎、LRU、LRU-2
  internal/ring/       # 一致性哈希环
  internal/flight/     # singleflight
  internal/transport/  # gRPC server、client pool、拦截器、错误映射
  internal/discovery/  # static 与 etcd 的 Resolver/Registrar 实现
  internal/proto/      # reachcache.proto 与生成代码
  examples/            # 重写：单机示例、分布式示例
```

公开包只有根包 `reachcache` 和 `store`；其余均为 `internal`，后续可自由调整。

### 2.3 术语

- **Group**：命名空间，拥有独立存储、默认 TTL、Getter 与统计。
- **Node**：一个集群成员，持有 gRPC 服务端、节点间客户端池、路由环、`Group` 表、发现组件。
- **归属节点（owner）**：由一致性哈希根据 key 选出的节点。
- **本地路径 / owner 路径**：不经过路由、直接在该节点执行缓存/回源/写入的逻辑。
- **转发路径**：非归属节点把请求通过 gRPC 发给归属节点的路径。
- **loadGuard**：Group 内用于防止过期回源覆盖新写入的按 key 版本守卫（见 5.3）。

---

## 3. 公开 API

以下签名是设计契约，实施时可调整字段命名，但语义不得改变。

### 3.1 ByteView 与所有权

```go
type ByteView struct{ b []byte } // 字段未导出

func NewByteView(b []byte) ByteView // 拷贝 b
func (v ByteView) Len() int
func (v ByteView) ByteSlice() []byte // 返回拷贝
func (v ByteView) String() string    // 返回独立 string
```

- `ByteView` 不可变；构造时拷贝输入，`ByteSlice()` 返回拷贝，**不再提供** 暴露内部切片的 `Bytes()`。
- 包内零拷贝访问通过未导出的 helper 完成（如 RPC 序列化、写入存储时）。
- `Set` 在入口拷贝调用方传入的 `[]byte`，因此调用方可立即复用/修改原切片。
- 空值允许：`[]byte{}` 与 `nil` 均为合法的空值（区别仅是长度 0），缓存未命中由 `(ByteView, error)` 的 `error` 表达。

### 3.2 Group API

```go
type Getter interface {
    Get(ctx context.Context, key string) ([]byte, error)
}
type GetterFunc func(ctx context.Context, key string) ([]byte, error)

type GroupConfig struct {
    Name     string        // 必填，唯一；允许字符 [A-Za-z0-9._-]，长度 1..128
    MaxBytes int64         // 必填，> 0
    TTL      time.Duration // 默认 TTL；0=永不过期；负值非法
    Getter   Getter        // 可为 nil：未命中直接返回 ErrNotFound
    Store    store.Config  // 内置存储策略参数；零值取默认
    NewStore func(store.Options) (store.Store, error) // 可选，自定义 Store 工厂
    Logger   *slog.Logger  // 可选，nil 表示不输出日志
}

func NewGroup(cfg GroupConfig) (*Group, error) // 单机 Group
func (g *Group) Get(ctx context.Context, key string) (ByteView, error)
func (g *Group) Set(ctx context.Context, key string, value []byte) error
func (g *Group) SetWithTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error
func (g *Group) Delete(ctx context.Context, key string) error
func (g *Group) Clear()
func (g *Group) Stats() Stats
func (g *Group) Close()
```

- `Set` 使用 `GroupConfig.TTL`；`SetWithTTL` 的 `ttl` 覆盖之（0=永不过期，负值返回 `ErrInvalidTTL`）。
- `Delete` 幂等：key 不存在也返回 `nil`。
- `Clear` 仅清空本节点该 Group 的本地缓存，并推进 epoch（5.3）；不影响远端或数据源。
- `Close` 幂等；关闭后新请求返回 `ErrGroupClosed`。`Close` 会等待在途本地操作（含回源）结束，并排空存储回调队列。
- `NewGroup` 构造的 Group 无路由（单机）；集群 Group 通过 `Node.NewGroup` 构造（见 3.3）。

### 3.3 Node API

```go
type TLSConfig struct {
    CertFile   string // 服务端证书（Node 作为服务端时必填）
    KeyFile    string // 服务端私钥
    CAFile     string // 校验对端证书的 CA；空表示使用系统根证书
    ServerName string // 客户端校验服务端证书用的名称；空表示取目标地址的 host
}

type NodeConfig struct {
    ServiceName     string        // 必填，发现服务名
    ListenAddr      string        // 必填，如 ":8001"
    AdvertiseAddr   string        // 必填，其他节点访问本节点的地址 "host:port"
    Discovery       Resolver      // 必填
    TLS             *TLSConfig    // 未设置时要求 AllowInsecure=true
    AuthToken       string        // 未设置时要求 AllowInsecure=true
    AllowInsecure   bool          // 显式开启明文/免认证开发模式（会记录警告）
    MaxMessageBytes int           // 默认 4<<20；> 0
    RPCTimeout      time.Duration // 默认 5s；仅当调用方 ctx 无 deadline 时附加
    Logger          *slog.Logger
}

func NewNode(cfg NodeConfig) (*Node, error)
func (n *Node) NewGroup(cfg GroupConfig) (*Group, error) // 名字重复返回 ErrGroupExists
func (n *Node) Start(ctx context.Context) error          // 非阻塞；就绪后返回
func (n *Node) Close(ctx context.Context) error          // 幂等；优雅关闭，ctx 超时后强制停止
```

- `NewNode` 只做校验与组件装配，不监听端口、不访问网络。
- `Node.NewGroup` 注册到节点自己的 `Group` 表（供 gRPC 服务端按名字查找），该 Group 自动具备分布式能力。
- 单机使用直接 `NewGroup`；分布式使用 `NewNode` + `node.NewGroup`。

### 3.4 公开错误

```go
var (
    ErrGroupClosed     = errors.New("reachcache: group is closed")
    ErrGroupNotFound   = errors.New("reachcache: group not found")
    ErrGroupExists     = errors.New("reachcache: group already exists")
    ErrKeyRequired     = errors.New("reachcache: key is required")
    ErrInvalidTTL      = errors.New("reachcache: invalid ttl")
    ErrValueTooLarge   = errors.New("reachcache: value exceeds max bytes")
    ErrNotFound        = errors.New("reachcache: key not found")
    ErrGetterPanic     = errors.New("reachcache: getter panicked")
    ErrPeerUnavailable = errors.New("reachcache: peer unavailable")
    ErrInvalidConfig   = errors.New("reachcache: invalid config")
)
```

- `Getter` 返回错误时，`Get` 用 `fmt.Errorf("reachcache: getter for %q: %w", key, err)` 包装，保留 `errors.Is/As` 链；`Getter` 返回 `ErrNotFound` 时该错误可被 `errors.Is(err, ErrNotFound)` 识别。
- 远端错误也要能通过 `errors.Is` 匹配对应的本地哨兵错误（错误映射见 6.6）。
- `store` 包有自己的错误（`ErrClosed`、`ErrNilValue`、`ErrInvalidTTL`、`ErrValueTooLarge`、`ErrInvalidConfig`），Group 负责翻译成公开错误。

### 3.5 Stats

```go
type Stats struct {
    Name    string
    Closed  bool

    Hits           uint64        // 本地缓存命中次数
    Misses         uint64        // 本地缓存未命中次数
    Loads          uint64        // 实际执行 Getter 的次数
    LoadErrors     uint64        // Getter 返回错误或被 panic 恢复的次数
    LoadDuration   time.Duration // Getter 累计耗时
    Forwards       uint64        // 本节点转发给远端归属节点的请求数（Get/Set/Delete）
    ForwardErrors  uint64        // 转发失败的请求数

    Entries        int           // 有效条目数（不含已过期）
    Bytes          int64         // 当前占用字节（key + value）
    MaxBytes       int64
    Evictions      uint64        // 容量淘汰次数
    Expirations    uint64        // 过期移除次数
}
```

- 各计数器字段单独原子读取，`Stats()` 是**各字段的瞬时快照，不保证跨字段同一时刻一致**；文档明示，不承诺线性一致快照。
- 空字段不再用 `map[string]interface{}`；新增字段不破坏 API（结构体字段除外，v2 明确接受）。

### 3.6 store 公开接口

```go
package store

type Value interface{ Len() int }

type Store interface {
    Get(key string) (Value, bool)
    Set(key string, value Value, ttl time.Duration) error
    Delete(key string) bool
    Clear()
    Len() int
    Stats() Stats
    Close()
}

type Policy string

const (
    PolicyLRU  Policy = "lru"
    PolicyLRU2 Policy = "lru2"
)

type Config struct {
    Policy          Policy                        // 零值 → PolicyLRU2
    Buckets         int                           // 分片数，2 的幂；0 → 16；范围 1..1024
    ProtectedRatio  float64                       // 仅 LRU-2：L2 目标占比，0 → 0.8；范围 (0,1)
    CleanupInterval time.Duration                 // 0 → 1 分钟；负值非法
    OnEvicted       func(key string, value Value) // 可为 nil；语义见 4.5
    Logger          *slog.Logger                  // 可选；nil 不输出日志
}

type Options struct {
    MaxBytes        int64
    Policy          Policy
    Buckets         int
    ProtectedRatio  float64
    CleanupInterval time.Duration
    OnEvicted       func(key string, value Value)
    Logger          *slog.Logger
}

func New(opts Options) (Store, error)

type Stats struct {
    Entries     int
    Bytes       int64
    MaxBytes    int64
    Evictions   uint64
    Expirations uint64
}
```

- `Store` 实现必须并发安全；`Store.Set` 对 `nil` value、负 TTL 返回错误；`MaxBytes <= 0` 等非法配置在 `New` 处返回 `ErrInvalidConfig`。
- 自定义 `Store`（通过 `GroupConfig.NewStore` 注入）必须满足本接口的语义契约：字节预算生效、TTL 语义一致、回调异步串行锁外、`Close` 幂等且排空回调。Group 对 Store 的调用不依赖内部实现细节。Group 用 `GroupConfig.MaxBytes` + `GroupConfig.Store` 各字段（及 Logger）组装 `store.Options` 调用 `NewStore`，未设置时用 `store.New`。
- `struct` 字段名保持与 `GroupConfig.Store` 一致，便于组合；`store.Options` 是 `Config` + `MaxBytes` 的展开版本。

### 3.7 校验与默认值汇总

| 配置项 | 规则 | 零值/默认 |
| --- | --- | --- |
| `GroupConfig.Name` | 非空，`[A-Za-z0-9._-]{1,128}` | 无默认，非法返回 `ErrInvalidConfig` |
| `GroupConfig.MaxBytes` | > 0 | 无默认，非法返回 `ErrInvalidConfig` |
| `GroupConfig.TTL` | >= 0 | 0 = 永不过期 |
| `store.Policy` | `lru` / `lru2` / 空 | 空 → `lru2` |
| `store.Buckets` | 2 的幂，1..1024 | 0 → 16 |
| `store.ProtectedRatio` | (0,1) | 0 → 0.8（仅 LRU-2） |
| `store.CleanupInterval` | > 0 或 0 | 0 → 1m |
| `NodeConfig.ServiceName` | 非空，`[A-Za-z0-9._-]{1,128}` | 无默认 |
| `NodeConfig.ListenAddr` | 非空 | 无默认 |
| `NodeConfig.AdvertiseAddr` | 非空 `host:port` | 无默认（不再自动探测本机 IP） |
| `NodeConfig.Discovery` | 非 nil | 无默认 |
| `NodeConfig.MaxMessageBytes` | > 0 | 0 → 4 MiB |
| `NodeConfig.RPCTimeout` | > 0 | 0 → 5s |
| 安全配置 | `TLS != nil && AuthToken != ""`，或 `AllowInsecure` | 否则 `ErrInvalidConfig` |

所有校验失败都在构造函数返回 `ErrInvalidConfig` 包装的具体原因，不 panic。

---

## 4. 存储引擎

### 4.1 数据模型与不变量

- 引擎由 **共享框架**（分片锁、map 索引、字节记账、TTL、过期清理、回调分发、统计）和 **淘汰策略**（只负责顺序：访问、插入、删除、选 victim）组成。
- 每个 key 在整个 Store 中只有**唯一一份 entry**，无论 LRU 还是 LRU-2；不存在 L1/L2 各存一份副本的情况。
- entry 大小 = `len(key) + value.Len()`；`usedBytes` 是各 entry 大小之和。
- 不变量（任何时刻对已发布状态成立）：
  1. `usedBytes == Σ entry.size`（由同一分片锁保护的本地记账汇总）；
  2. `usedBytes <= MaxBytes`，并发写入期间允许短暂超出，但每次插入/更新返回前必须完成该次预算收敛（4.2）；
  3. 每个 entry 在 map 与策略链表中恰好出现一次；
  4. 已过期 entry 对 `Get` 不可见，且 `Len()` 不统计；
  5. 回调不持有任何 Store 锁，异步串行执行；
  6. `Close` 后所有修改类方法失败或为空操作，不再启动新后台任务。

### 4.2 分片、锁与字节预算

- `Buckets` 个分片（2 的幂），`bucket = int(fnv1a64(key) & uint64(Buckets-1))`；哈希固定为 FNV-1a 64-bit（包内实现并单测），同一 key 始终同一分片。
- 每分片：`sync.Mutex` + `map[string]*entry` + 策略链表 + 分片字节计数；无全局大锁。
- 全局 `usedBytes` 用原子计数；容量强制流程：
  1. 写入前校验：单条 `size > MaxBytes` 直接返回 `ErrValueTooLarge`（不插入）；
  2. 在分片锁内完成插入/更新与记账，释放分片锁；
  3. 释放锁后循环：若 `atomic.Load(usedBytes) > MaxBytes`，从当前分片开始轮询各非空分片，锁一个分片、按策略取 victim、删除并记账、解锁、投递回调事件，直到满足预算或所有分片为空；
  4. 每个写操作返回前都要跑自己的收敛循环（包括更新已有 key 使体积变大）。
- 并发写期间允许瞬时超限（其他写还未完成收敛），但不会有写操作"逃逸"预算检查；所有写都返回后系统回到 `usedBytes <= MaxBytes`（在无新写入的前提下）。
- 更新已有 key：只计算 `newSize - oldSize` 的差额；若 key 已存在，不改变其唯一性；更新后同样执行预算收敛。
- 分片只锁一个、用完即放，锁有固定顺序需求时按分片下标递增；不存在跨分片同时持锁路径。

### 4.3 淘汰策略

**PolicyLRU（标准 LRU）**

- 每分片一条双向链表 + map；`Get` 命中移到表头（最近使用），`Set` 新 entry 放表头，`Delete`/过期移除；victim = 表尾最久未使用。
- 更新已有 key：更新值、大小、过期时间并移到表头。

**PolicyLRU2（重写的 LRU-2 = SLRU，分段 LRU）**

- 每分片两条链表：`probation`（新数据 / L1）与 `protected`（二次访问 / L2）。
- 新 key 进入 `probation` 表头；更新已有 key 保持其所在队列并移到该队列表头；
- `Get` 命中 `probation`：晋升到 `protected` 表头；命中 `protected`：移到表头；
- 预算约束（分片内闭环，不跨分片加锁）：每分片本地维护 `protectedBytes`；分片目标 `protectedTarget = floor(ProtectedRatio × MaxBytes / Buckets)`（可为 0）。在分片锁内进入 `protected` 后若 `protectedBytes > protectedTarget`，循环把该分片 `protected` 表尾降级到 `probation` 表头，直到不超过目标；降级不改变 entry 身份与过期时间；
- 淘汰 victim：优先 `probation` 表尾，`probation` 空则 `protected` 表尾；
- 删除/过期：直接从所在队列移除并清空 entry 引用（**不是逻辑删除**，map 中 key 立即移除，key/value 立即解除引用可被 GC）。
- 这一策略保留了原 LRU-2 "新数据必须二次访问才能留在热区"的防扫描污染特性，但通过共享引擎保证：单 key 单 entry、字节预算生效、更新永远不读旧值、删除不残留引用。

### 4.4 TTL 与过期

- `ttl == 0`：永不过期（entry 的 `expireAt` 保持零值）；`ttl < 0`：`ErrInvalidTTL`。
- `Set`/更新时在分片锁内计算 `expireAt = time.Now().Add(ttl)`，entry 保存 `expireAt time.Time`（零值表示永不过期）；判断使用 `time.Now()` 比较。`time.Time` 自带单调时钟读数，系统墙钟被调整不影响已设置 TTL 的计时。
- 过期两种清理：
  - **惰性**：`Get` 命中过期 entry 时在分片锁内移除、计入 `Expirations`、释放锁后投递回调事件，然后返回 miss；
  - **定期**：每个 Store 一个清理 goroutine + ticker（`CleanupInterval`），轮询分片、每次锁一片扫描并移除过期项；调度上避免长时间持锁（每片一次加锁）。
- `Len()`：遍历分片，在锁内统计未过期 entry；不要求顺带删除过期项（可以顺手删，但语义只保证计数正确）。
- `Delete`：仅当 entry 存在且未过期返回 `true`；若命中已过期 entry，则物理移除、计入 `Expirations`、投递回调事件并返回 `false`（逻辑上它早已不可见）。不存在的 key 返回 `false` 且无事件。

### 4.5 回调语义

- `OnEvicted(key, value)` 在以下移除事件触发：容量淘汰、`Delete`、`Clear`、过期移除（惰性/定期）；**`Close` 不触发**（需要回调请先 `Clear`）。
- 回调**不在任何 Store 锁内执行**，且统一为**异步、每 Store 单 goroutine 串行 FIFO** 投递：存储操作只把事件追加到内部队列并唤醒分发器；分发器串行调用用户回调。
- 因此回调可以安全重入 Store / Group 的任何方法（包括 `Close`），不会死锁；慢回调不会阻塞缓存读写，但会延迟后续回调和 `Close`。
- `Close` 幂等：标记关闭、停止清理 goroutine、清空内部引用，并**等待回调队列排空**后返回；回调可能很慢或永不返回时由调用方负责（文档明示 `Close` 会等待回调完成）。
- 回调 panic 被分发器 recover 并记录到 `Logger`（未配置则忽略），不影响后续事件与 Store 状态。
- 事件中携带的 `value` 引用在回调执行前由队列持有（因此该 value 对象在回调前不会被 GC）。

### 4.6 统计与关闭

- `Stats()` 字段：`Entries`, `Bytes`, `MaxBytes`, `Evictions`（容量淘汰累计）, `Expirations`（过期累计）；`Clear`/`Delete` 不计入二者。
- `Close` 幂等（`sync.Once`）；关闭后：
  - `Get` → `nil, false`；`Set` → `ErrClosed`；`Delete` → `false`；`Clear` 空操作；`Len` → 0；`Stats` 返回最后值。
- `Clear` 清空所有 entry（包含未过期项，触发回调事件）、重置 `usedBytes`、保留累计统计计数（不重置 `Evictions/Expirations`；文档明确口径）。

---

## 5. Group 本地逻辑

### 5.1 Get 路径（本地/owner 路径）

```text
Group.Get
  ├─ closed 检查（ErrGroupClosed）
  ├─ key 为空（ErrKeyRequired）
  ├─ 无路由或 owner==self：
  │    getLocal:
  │      1. store.Get 命中 → Hits++ → 返回 ByteView
  │      2. 未命中 → Misses++ → flight.Do(key, loadFn)
  │           loadFn（仅 leader 执行）:
  │             a. loadGuard.begin(key) 取 (epoch, keyVersion)
  │             b. 重查 store：命中 → 直接返回该值（关闭 miss 与 begin 之间的写入窗口，不调用 Getter）
  │             c. Getter == nil → return ErrNotFound
  │             d. bytes, err := Getter.Get(loadCtx, key)（Loads++ / 计时 / 错误计数）
  │             e. err != nil → return 包装后的 error
  │             f. loadGuard.commit 判定（5.3）：
  │                  - 版本未变：写入 store（TTL=GroupConfig.TTL），返回该值
  │                  - 已变更：若缓存当前有值返回缓存值；否则直接返回加载值但不写入缓存
  │           waiters 与 leader 共享同一最终结果/错误
  └─ owner!=self：transport 转发 Get（见第 6 章）
```

- 本地命中不做拷贝（ByteView 不可变，返回给调用方的是只读视图；跨出 API 时 `ByteSlice/String` 拷贝）。
- `Getter` panic 由 flight 统一 recover 成 error（`ErrGetterPanic` 包装具体信息），所有等待者收到该错误，进程不崩溃。
- `ctx` 已取消/超时：`Get` 在等待 singleflight 的 `select` 中返回 `ctx.Err()`；发起方取消不会取消已启动的回源（回源使用与首个调用方取消解耦的 loadCtx，见 5.2）。

### 5.2 SingleFlight（`internal/flight`）

接口：

```go
type Group struct{ /* ... */ }
func (g *Group) Do(ctx context.Context, key string, fn func(ctx context.Context) (any, error)) (any, error)
```

语义与实现要求：

1. **原子注册**：使用 mutex 保护的 map（或 `LoadOrStore`），保证同 key 并发首次调用只有一个 leader 执行 `fn`，其余成为 waiter。
2. **正确清理**：完成时仅当 map 中仍是本次 call 时才删除（同实例比较），绝不允许旧 call 删除新 call；清理与唤醒在锁内一次性完成，值/错误对等待者可安全发布（happens-before 由 channel 或 WaitGroup 保证）。
3. **调用方独立取消**：`fn` 在独立 goroutine 中执行；每个调用方（含 leader）在 `select { case <-call.done: ; case <-ctx.Done(): return ctx.Err() }` 上等待。一个调用方取消不影响其他等待者与回源本身。
4. **fn 的 context**：`fn` 收到的 `loadCtx` 由 Group 生命周期 context 与 `context.WithoutCancel(leaderCtx)` 组合（保留 leader ctx 的 values，但不随其取消）；Group.Close 会取消之，让 Getter 得以退出。`fn` 执行必须尊重该 ctx。
5. **panic 恢复**：`fn` 内 panic 恢复为 error，写入 call 结果后关闭 `done`，不向外重新 panic。
6. 完成后的 call 保留至所有等待者读取完结果（由 call 自身引用维持，不依赖 map）；map 中在完成时立即删除，后续同 key 调用发起新 call。
7. 空 key 已在 Group 层拒绝；flight 本身允许任意字符串 key。

### 5.3 回源防覆盖：loadGuard 与 epoch

目标：回源（可能慢）完成时，如果期间发生过该 key 的 `Set`/`Delete`/`Clear`，绝不能把旧结果写回缓存，也不能把已删除的 key "复活"。

结构（全部在 Group 内，受 `metaMu` 保护）：

```go
type loadState struct {
    version uint64 // 该 key 在本次回源期间经历的变更次数
    loads   int    // 引用计数：正在进行的回源数（通常 0/1）
}
states map[string]*loadState // 仅包含 loads > 0 的 key，回源结束后删除 → 大小有界
epoch  uint64                // 每次 Clear 递增
```

- **begin(key)**（leader 在调用 Getter 前）：若 `states[key]` 不存在则创建 `{version: 0, loads: 1}`；否则 `loads++`；快照 `snap = {epoch, version}`。返回的 snap 仅本 leader 使用。begin 之后必须重查一次 store（5.1 步骤 b）：若命中则直接返回缓存值并 `end`，不调用 Getter——这覆盖了"初次 miss 到 begin 之间已有新写入"的窗口。
- **mutation(key)**（每次本地 `Set`/`SetWithTTL`/`Delete` 在修改 store 之前）：若 `states[key]` 存在则 `version++`；不存在则不创建任何条目（没有在途回源，无需记录）。
- **Clear**：`epoch++`，随后清空 store。
- **commit(key, snap, loaded)**：
  1. 版本检查与 store 写入在同一临界区内完成（见下面的锁协议）；
  2. 若 `epoch != snap.epoch` 或 `states[key].version != snap.version`：判定被更新/删除/清空打断，不写 store；
  3. 未被打断：按 `GroupConfig.TTL` 写入 store（若此时 store 返回错误，向调用方返回该错误）；
  4. 被打断时不写缓存：在锁内读一次 store 当前值——有值则返回该新值，无值则返回本次 loaded（不缓存）；本次 Get 的结果语义为"返回了回源时的数据，但未污染缓存"；
- **end(key)**：`loads--`，为 0 时从 `states` 删除该 key。无论如何（成功/失败/panic）都执行。

锁协议（固定顺序，不可逆）：

```text
clearMu (sync.RWMutex)        // Clear 独占；Set/SetWithTTL/Delete/commit 共享
  → stripe[hash(key)%N] (sync.Mutex)  // N=64 固定分片；同 key 串行化：写与写、写与 commit
    → metaMu (sync.Mutex)     // states / epoch 的极短临界区
      → store 内部锁（叶子锁）
```

- `Set/SetWithTTL/Delete`：`clearMu.RLock` → 拿 key 分片锁 → `metaMu` 中 `mutation(key)` → 释放 `metaMu` → 调 `store.Set/Delete`（仍持有分片锁，防止同 key 的 commit 插入）→ 释放分片锁 → `clearMu.RUnlock`。
- **commit**：`clearMu.RLock` → 分片锁 → `metaMu` 检查 epoch/version → 释放 `metaMu` → 调 `store.Set`（仍持有分片锁）或 `store.Get`；→ `metaMu` 中 `end(key)` → 释放锁。
- **Clear**：`clearMu.Lock` → `metaMu` 中 `epoch++` → 释放 `metaMu` → `store.Clear` → `clearMu.Unlock`。
- 锁内不调用用户代码与网络：Getter 在锁外运行；存储回调是异步分发（4.5），不会在持有上述锁时重入用户代码；`store.Get/Set` 是内存操作、可能触发异步回调只做入队。
- 同一 key 的 `Set` 与 `Delete` 通过分片锁串行，配合 `clearMu` 保证与 `Clear` 的先后也线性化。
- 说明：`Clear` 不会取消进行中的 Getter，但会让其 commit 失败（epoch 变化），保证 `Clear` 返回后旧回源不会把数据写回。

### 5.4 Set / SetWithTTL / Delete（本地语义）

- 入口校验：`closed` → `ErrGroupClosed`；空 key → `ErrKeyRequired`；负 TTL → `ErrInvalidTTL`（`Set` 用 Group TTL，配置期已校验非负）。
- `Set` 拷贝 value（`ByteView` 构造）后按 5.3 锁协议调用 store；store 返回错误（如 `ErrValueTooLarge`）原样翻译返回；成功后不返回写入的值。
- 本地 `Set` 不触发回源；若同 key 有在途回源，其 commit 会因 version 变化而被拒绝。
- `Delete` 幂等：store 中不存在也返回 `nil`；有在途回源时同样推进 version 使其失效。
- 已关闭 Group 的 `Clear` 为空操作（`Get/Set/SetWithTTL/Delete` 返回 `ErrGroupClosed`）。

### 5.5 生命周期与关闭

- `Group` 字段：`closed atomic.Bool`、`lifeMu sync.RWMutex`（操作门闩）、`baseCtx/baseCancel`（取消在途 Getter 与后台任务）。
- 公共方法模式：`if closed.Load() → ErrGroupClosed`；`lifeMu.RLock()`；再次检查 `closed`（双重检查避免与 Close 竞态）；执行整个调用（含等待回源）；`lifeMu.RUnlock()`。`Clear` 也走同一门闩。
- `Close` 流程（`sync.Once`）：`closed.Store(true)` → `baseCancel()`（让在途 Getter 得以退出，Getter 必须尊重 ctx）→ `lifeMu.Lock` 等待全部在途操作结束（此时所有新请求已在入口被拒）→ `store.Close()`（内部排空回调队列）→ 解锁。并发的第二次 `Close` 由 `sync.Once` 阻塞到首次完成，后续直接返回。关闭后 `Stats()` 仍可读取最后值（`Closed=true`）。
- Group 关闭不"清空数据触发回调"（与 v0.1.1 不同）：要触发 `OnEvicted` 请显式 `Clear()`；`Close` 只停止并释放引用。这一语义写入文档与测试。

### 5.6 统计口径（Group）

- `Hits`/`Misses` 以一次本地 `getLocal` 的 store 查找结果计；走转发路径的调用不计入本节点（在被转发的归属节点计）。
- `Loads` 只计真正调用了 Getter 的 leader 次数（begin 后重查缓存命中、Getter 为 nil 均不计；Getter panic 计 `LoadErrors`）；waiter 不重复计。
- `Forwards` 计本节点作为非归属节点发起 RPC 的次数（Get/Set/Delete/SetWithTTL 均各计 1 次）；`ForwardErrors` 计这些 RPC 失败的次数。
- `Entries/Bytes/MaxBytes/Evictions/Expirations` 直接来自 store.Stats()。
- `LoadDuration` 累计每次 Getter 执行耗时（纳秒累加，输出 `time.Duration`）。

---

## 6. 分布式设计（Owner-only）

### 6.1 模型

- 集群成员集合来自服务发现（快照），每个节点根据同一快照 + 固定环算法算出相同的 `key → owner(addr)` 映射。
- 只有 owner 节点对该 key 执行缓存读写与 Getter 回源；非 owner 节点**不保存该 key 的任何副本**。
- 非 owner 收到请求时把它转发给 owner；owner 的 RPC 处理器只执行 **本地路径**（`getLocal/setLocal/deleteLocal`），**永不再转发**。
- 不存在跨节点写同步、异步队列、`from_peer` 标记、跨节点版本号/墓碑、副本失效广播。

### 6.2 路由

- 每个节点维护 `ringSnapshot`（不可变）：成员地址排序去重后构造虚拟节点环；读取用 `atomic.Pointer[ringSnapshot]`，无锁。
- 环算法（v1 固定，节点间必须一致）：
  - 虚拟节点数 `Replicas = 100`（固定常量，不提供配置）；
  - 成员虚拟节点哈希：`crc32.ChecksumIEEE("reachcache-v1#" + addr + "#" + itoa(i))`，`i ∈ [0,100)`；
  - key 哈希：`crc32.ChecksumIEEE(key)`；在按 `(hash, addr)` 排序的虚拟节点数组中二分查找第一个 `hash >= keyHash`，越界回绕到下标 0；
  - 冲突（相同 hash）按 addr 字典序决出唯一条目，保证确定性。
- 成员集合 = 发现返回的地址集合 ∪ `{self.AdvertiseAddr}`（self 永远在环中，即使发现结果暂时为空或遗漏自己）。
- 拓扑更新：每次收到新成员快照重建并原子替换；旧快照的读路径继续安全使用。
- `Pick` 未命中（理论上不会发生：self 必在环中）时视为本地处理，保证任何情况下都有明确归属。

### 6.3 请求流程与单跳规则

`Group` 持有 `router`（由 `Node` 注入，可为 nil）：

```text
Get:
  if router == nil || router.Pick(key) == self:
      return getLocal(ctx, key)
  else:
      Forwards++
      value, err := transport.Get(ctx, owner, group, key)
      if err != nil { ForwardErrors++; return err（含 ErrPeerUnavailable 等映射） }
      return ByteView(value), nil        // 不缓存到本节点
Set / SetWithTTL:
  if router == nil || owner == self: return setLocal(...)
  else: Forwards++; return transport.Set(ctx, owner, group, key, value, ttl)
Delete:
  if router == nil || owner == self: return deleteLocal(...)
  else: Forwards++; return transport.Delete(ctx, owner, group, key)
```

- 目标节点不可达、超时、返回错误时**直接返回错误，不回退到本地 Getter**（避免破坏归属语义和两份不一致的数据；可用性交给调用方重试/上层降级）。
- `transport.Get` 返回的切片由 RPC 反序列化新分配，Group 用它构造 `ByteView`（拷贝或接管自有内存，二者均可，但必须保证不可变）。
- 转发带 `ctx`：deadline/cancel 原样透传给 gRPC；若 `ctx` 没有 deadline，则附加 `NodeConfig.RPCTimeout`。
- **单跳规则**：服务端 handler 对每个 RPC 只调用目标 Group 的 `getLocal/setLocal/deleteLocal`，这些方法不读取 router、不发起 RPC。因此任何请求最多一次网络跳转，拓扑视图暂时不一致时不会产生转发循环；最坏情况是同一 key 在两个节点各自缓存（由 TTL/淘汰收敛）。

### 6.4 一致性边界（明确声明）

- **拓扑稳定时**：每个 key 只有一个 owner，读写在 owner 串行化，删除后不会再被旧回源复活（loadGuard），不存在节点间副本陈旧。
- **拓扑变更期间**（成员加入/离开、节点发现滞后、网络分区导致环视图不同）：
  - 不同节点可能把同一 key 路由到不同 owner，出现短时双写/双缓存；
  - 旧 owner 上的残留缓存不再被路由访问，随 TTL/淘汰释放；
  - 本设计**不保证**变更窗口内的强一致或写不丢失；语义为"拓扑稳定后最终以新 owner 上的缓存/数据源为准"。
- 如果未来需要更强一致性，可在不改变 owner-only 模型的前提下引入成员版本协商，但不在本期范围。

### 6.5 RPC 协议（`internal/proto/reachcache.proto`）

```proto
syntax = "proto3";
package reachcache.v1;
option go_package = "github.com/vernmorn/reachcache/internal/proto;proto";

service ReachCache {
  rpc Get(GetRequest) returns (GetResponse);
  rpc Set(SetRequest) returns (SetResponse);
  rpc Delete(DeleteRequest) returns (DeleteResponse);
}

message GetRequest    { string group = 1; string key = 2; }
message GetResponse   { bytes value = 1; }
message SetRequest    { string group = 1; string key = 2; bytes value = 3; int64 ttl_ns = 4; }
message SetResponse   {}
message DeleteRequest { string group = 1; string key = 2; }
message DeleteResponse{}
```

- `ttl_ns`：`< 0` → `InvalidArgument`；`0` → 永不过期；`> 0` → 由 owner 在应用时计时（`time.Duration(ttl_ns)`）。
- 错误只用标准 gRPC status，不再使用自定义 `code/msg` 字段；成功响应不携带冗余消息。
- 消息大小：服务端 `MaxRecvMsgSize` 与 `MaxSendMsgSize`、客户端 `MaxCallRecvMsgSize` 与 `MaxCallSendMsgSize` 均设为 `MaxMessageBytes`（默认 4 MiB）；超限由 gRPC 返回 `ResourceExhausted`。
- 健康检查使用标准 `grpc.health.v1.Health`，服务名填 `ServiceName`。
- 转发不再需要 hop count/request ID/from_peer 元数据；如需排障可在日志里记录 RPC 目标与耗时。

### 6.6 错误映射

| 场景 | 服务端 status | 客户端映射（`errors.Is`） |
| --- | --- | --- |
| 空 key、非法 group 名 | `InvalidArgument` | `ErrKeyRequired` / `ErrInvalidConfig` 包装 |
| group 不存在 | `NotFound` | `ErrGroupNotFound` |
| group 已关闭 | `FailedPrecondition` | `ErrGroupClosed` |
| 负 TTL | `InvalidArgument` | `ErrInvalidTTL` |
| Getter 返回 `ErrNotFound` | `NotFound` | `ErrNotFound` |
| Getter 返回其他错误/panic | `Internal`（服务端记日志细节，客户端收到通用信息） | `*PeerError{Code: codes.Internal, ...}`，`errors.As` 可取，`Msg` 为通用信息 |
| value 超过 Group `MaxBytes`（owner 本地校验） | `InvalidArgument` | `ErrValueTooLarge` |
| 消息超过 `MaxMessageBytes` | gRPC `ResourceExhausted` | `ErrValueTooLarge`（包装） |
| 无 token / token 错误 | `Unauthenticated` | 远端调用错误（包装 `codes.Unauthenticated`） |
| 连接失败/超时/取消 | gRPC `Unavailable`/`DeadlineExceeded`/`Canceled` | `ErrPeerUnavailable`（连接类）/ `ctx.Err()` 保留 |
| 认证拦截器之外的其他未知错误 | `Internal` | 包装的远端错误 |

- 定义 `type PeerError struct { Op, Addr, Group, Key string; Code codes.Code; Msg string; Err error }`，实现 `Error()` 与 `Unwrap() error`：`Unwrap` 返回映射后的本地哨兵错误（上表左列可 `errors.Is` 匹配的项），无对应哨兵时返回底层 gRPC status error；上层可用 `errors.As(&PeerError{})` 读取 Code/Msg。上表映射在 transport 包内统一实现。
- 不自动重试（尤其写操作），避免重复与语义不确定；gRPC 自身的连接重连由 `grpc.NewClient` 管理。

---

## 7. 节点生命周期与服务发现

### 7.1 Resolver / Registrar 接口（根包公开）

```go
type Resolver interface {
    // Watch 返回成员地址（advertise 地址）的完整快照流。
    // 第一个值必须是当前完整成员集合；之后每次成员变化发送新的完整快照。
    // ctx 取消或 Close 时关闭通道。调用方负责重试（Watch 返回错误或通道意外关闭时）。
    Watch(ctx context.Context, service string) (<-chan []string, error)
    Close() error
}

type Registrar interface {
    // Register 将 addr 注册到 service 名下并保持心跳，Register 返回 nil 表示已对发现后端可见。
    // 心跳丢失由实现内部重试/重注册，直到 Deregister 或 ctx 取消。
    Register(ctx context.Context, service, addr string) error
    // Deregister 撤销注册（幂等）。
    Deregister(ctx context.Context, service, addr string) error
}
```

- `Node` 检测 `Discovery` 是否同时实现 `Registrar`，是则 `Start` 时调用 `Register`、`Close` 时调用 `Deregister`；否则视为只读成员来源（如 Static）。
- `Resolver.Watch` 的实现应保证快照内部 self 是否包含不影响正确性（Node 侧强制并入 self），但推荐包含 self。
- 实现方保证发送值为只读副本，调用方可直接持有。

**StaticResolver（公开）**

```go
func NewStaticResolver(members ...string) *StaticResolver
func (s *StaticResolver) SetMembers(members []string) // 触发新快照（拷贝）
func (s *StaticResolver) Close() error
```

- 用于测试、单进程多节点（bufconn/本地端口）与固定拓扑部署。Watch 立即发送当前集合，之后 SetMembers 发送新快照；消费者慢时采用"最新值覆盖"缓冲（容量 1 的 latest-wins），不丢最终状态。

**EtcdResolver（公开构造，内部实现）**

```go
type EtcdTLSConfig struct {
    CAFile     string
    CertFile   string
    KeyFile    string
    ServerName string
}

type EtcdResolverConfig struct {
    Endpoints   []string      // 必填
    DialTimeout time.Duration // 0 → 5s
    TLS         *EtcdTLSConfig
    Username    string        // 与 Password 必须同时提供/同时为空
    Password    string
    AllowInsecure bool        // 显式允许明文 etcd（记录警告）
    LeaseTTL    time.Duration // 0 → 15s
    Logger      *slog.Logger  // 可选；nil 不输出日志
}

func NewEtcdResolver(cfg EtcdResolverConfig) (*EtcdResolver, error)
```

- **安全**：`TLS == nil && !AllowInsecure` → `ErrInvalidConfig`；TLS 最低 1.2；CA/客户端证书校验严格；用户名密码不成对 → 错误。etcd 安全配置与节点间 gRPC 安全配置相互独立。
- **键空间**：成员键 `/reachcache/v1/services/{service}/members/{addr}`，值 = `addr`；Watch/Get 前缀固定以 `/reachcache/v1/services/{service}/members/` 结尾（**必须带结尾斜杠**，避免 `cache` 匹配到 `cache-admin`）。
- **注册**：`Register`：创建租约（TTL `LeaseTTL`）+ `Put`（带租约）均受 ctx/`DialTimeout` 约束，成功才返回 nil；后台 KeepAlive 协程；keepalive 通道关闭或响应异常时指数退避重新创建租约并 Put（直到 Deregister/ctx 取消）。`Deregister`：用独立短超时 ctx 撤销租约（幂等，删除键）。
- **监听**：
  1. 全量 `Get(prefix, WithPrefix())` 得到当前成员与 `resp.Header.Revision` 记为 `rev`，发送第一份快照；
  2. `Watch(ctx, prefix, WithPrefix(), WithRev(rev+1))`；按响应批次把 PUT/DELETE 事件应用到本地集合，每批发送完整新快照（值取 `Kv.Value` 或键后缀，一致即可）；
  3. 若 Watch 响应 `resp.Err() != nil`、通道关闭或压缩错误（`ErrCompacted`）：退避（如 100ms 起指数退避到 5s）后回到第 1 步重新全量 + 新 revision 监听，并发送快照；
  4. 只有 `ctx.Done()` 或 `Close()` 才终止 Watch 通道（关闭前关闭 watcher）。节点侧仍有监督重试兜底。
- 成员集合本地维护为 `map[addr]struct{}`，快照输出排序后的切片，保证同一集合多次发送顺序一致（环构建仍是确定性排序）。
- `Close` 幂等：取消内部 ctx、关闭 watcher、关闭 etcd client；`Register` 的 keepalive 协程随 ctx/Deregister 退出。

### 7.2 Node 启动与关闭

**NewNode(cfg)**：

1. 校验配置（3.7），返回 `ErrInvalidConfig` 包装；
2. 初始化空路由环（仅含 self）；
3. 构造 gRPC server 选项：TLS（若配置）、认证拦截器（若 token 非空）、消息大小；注册 proto 服务与健康检查服务；服务实现持有 `*Node` 引用以查 Group 表；
4. 构造客户端池（`map[addr]*grpc.ClientConn` + mutex；`grpc.NewClient` 懒连接，TLS 凭据/ token 拦截器与 server 同源）；
5. 返回 Node。**不**发起网络 IO。

**Start(ctx)**（只允许成功启动一次；成功后重复调用直接返回 nil；失败时已回滚内部状态，可直接 `Close`）：

1. `net.Listen("tcp", ListenAddr)`（失败立即返回错误）；
2. 启动 `grpcServer.Serve(lis)` goroutine（运行时错误发到内部 errCh 并记录日志）；
3. 若 `Discovery` 实现 `Registrar`：调用 `Register(ctx, ServiceName, AdvertiseAddr)`（同步等待，失败则关闭 listener/grpc 并返回错误）；
4. 启动发现监督循环（见下文）并等待第一份成员快照应用完成（受 ctx 约束；超时/取消则回滚关闭并返回错误）；
5. 设置健康状态 `SERVING`，返回 nil。

**Close(ctx)**：

1. `sync.Once` 保护；重复调用等待第一次完成或 ctx 到期；
2. 健康状态置 `NOT_SERVING`；从 discovery 注销（若有 Registrar，使用带超时的独立 context，失败仅记日志）；
3. 取消发现循环 ctx，等待循环退出；
4. 优雅停止 gRPC：goroutine 调 `GracefulStop`，`select` 等完成或 `ctx.Done()`；超时则 `Stop()` 强制断开；
5. 关闭客户端连接池（所有 conn.Close）；
6. 依次 `Close` 所有 Group（关闭本地操作、等待在途回源、store.Close 排空回调）；
7. 关闭 Resolver；
8. 返回错误（聚合注销/关闭失败；ctx 超时的返回 `ctx.Err()`）。

**发现监督循环**：循环调用 `resolver.Watch(ctx, ServiceName)`；对每个快照：去重排序 + 并入 `AdvertiseAddr` → 重建环 → `atomic.Store` 新快照；通道意外关闭/`Watch` 返回错误时：日志 + 指数退避（100ms 起，上限 5s）重试，除非 ctx 已取消。节点关闭不等待客户端池以外的后台 RPC 状态（gRPC 自己管理）。

### 7.3 健康检查

- 标准 `grpc.health.v1.Health`：`Start` 成功置 `SERVING`，`Close` 开始置 `NOT_SERVING`；服务名用 `ServiceName`。
- 健康检查 RPC **豁免 token 认证**（供探针使用）；其余 RPC 一律要求 token（若配置）。

---

## 8. 安全

### 8.1 fail-closed 规则

- 集群模式（`NewNode`）：未同时提供 `TLS` 与 `AuthToken` 时，必须显式 `AllowInsecure=true`，否则 `ErrInvalidConfig`；`AllowInsecure` 生效时通过 Logger 输出 `WARN`（无 Logger 则丢弃，但文档建议配置）。
- `EtcdResolver`：TLS 未配置时同样必须 `AllowInsecure=true`。
- 不存在可变的全局默认配置（`DefaultServerOptions` 等全部删除）；所有默认值在构造函数内生成副本。

### 8.2 gRPC 传输安全

- **TLS**：服务端加载 `CertFile/KeyFile`，`MinVersion = TLS1.2`；客户端用 `CAFile`（空则系统根）和 `ServerName`（空则取目标 host）校验服务端证书。当前不强制 mTLS（单向 TLS + token）；如需客户端证书，可通过后续扩展字段提供。
- **Token**：客户端每次 RPC 在 metadata 写入 `authorization: Bearer <token>`（一元拦截器或 PerRPCCredentials 实现，需兼容明文 dev 模式）；服务端一元拦截器取出并 `subtle.ConstantTimeCompare` 比对；缺失或错误返回 `codes.Unauthenticated`；健康检查路径跳过。空 token 且 `AllowInsecure=true` 时不启用拦截器。
- `MaxMessageBytes` 同时限制收发；错误不返回内部堆栈/路径信息（服务端记日志，客户端收到通用消息）。

### 8.3 etcd 安全

- 同 7.1：TLS（可选 CA/客户端证书、ServerName）、用户名密码（必须成对）、`AllowInsecure` 显式开启明文。
- etcd 凭据与节点间 token 独立配置，互不复用默认值。

### 8.4 从核心移除的暴露面

- 不再内置 HTTP `/stats` 服务（原 `WithStatsAddr` 及 `server.go` 的 HTTP 逻辑删除）；调用方用 `Group.Stats()` 自行暴露并加访问控制。
- 不再使用可被业务方伪造的 `context.WithValue(ctx, "from_peer", ...)`（单跳规则下不存在该概念）。
- 示例代码中的硬编码密钥、无认证接口全部清理重写。

---

## 9. 可观测性与日志

- 日志统一 `*slog.Logger`，经 `NodeConfig.Logger` / `GroupConfig.Logger` 注入；nil 表示不输出。核心包不再依赖 logrus。
- 关键日志事件：服务启动/关闭、注册/注销失败、发现重连/重同步、回源错误（含 group/key/耗时）、gRPC 运行时错误、安全模式警告、回调 panic。
- 热路径（Get 命中、store 操作）不打印日志。
- `Stats()` 按 3.5 口径；性能敏感的计数器用 `atomic.Uint64/Int64`，`LoadDuration` 用 `atomic.Int64` 累加纳秒。
- 不引入 OpenTelemetry/Prometheus 依赖；接口保持纯净，用户可在自己的指标层读取 `Stats()`。

---

## 10. 并发不变量与规则清单

实施与评审时逐条对照：

1. **无全局可变状态**：根包、store、internal 包中不存在包级可写变量（只读常量、编译期表除外）。
2. **锁层级**：`Group.clearMu → Group.stripe[i] → Group.metaMu → store.bucket.mu`；不接受反向获取；`Group.lifeMu` 在进入上述锁之前获取，不嵌套在它们内部。
3. **锁内零用户代码**：任何锁内不调用 `Getter`、`OnEvicted`、网络、etcd、日志之外的未知回调；日志避免在叶子锁内。
4. **回调异步串行**：所有 Store 回调经每 Store 分发 goroutine 执行，锁外，可重入；`Close` 排空。
5. **写预算收敛**：每次 Set/更新（含自定义 Store 契约）返回前完成容量收敛；单条超限拒绝；`usedBytes` 不变量 4.1。
6. **单 key 单 entry**：任何策略下 map 与链表一一对应；过期/删除物理移除并解除引用。
7. **回源不覆盖**：`Set/SetWithTTL/Delete/Clear` 与 commit 按 5.3 协议串行化；被打断的回源不写缓存；`loadGuard.states` 仅保留在途 key，结束后清理。
8. **SingleFlight**：同 key 至多一个 leader 执行 fn；清理按实例校验；调用方取消互不影响；fn panic 转 error 并唤醒全部等待者。
9. **单跳路由**：RPC handler 永不调用会转发的方法；无递归可能。
10. **环快照不可变**：读无锁，写原子替换；成员计算确定性；self 永远在环中；节点间不各自做非确定性重平衡。
11. **关闭幂等有序**：Store/Group/Node/Resolver 的 Close 幂等；Node 注销 → 停止接收 → 等在途 → 关连接 → 关 Group → 关 Resolver；`Close` 不会造成新请求进入已释放资源。
12. **有界资源**：无"每请求同步 goroutine"；gRPC 请求由 gRPC 框架管理并发；后台 goroutine 仅限：每 Store 1 清理 + 1 回调分发、每 Group 生命周期、每 Node 发现循环 + gRPC Serve、etcd keepalive/watch 各 1；加入测试断言 goroutine 不泄漏。

---

## 11. 测试策略与验收

### 11.1 测试分层

- **单元测试**：store、flight、ring、Group（本地）、transport 错误映射、Resolver（fake watch）。
- **集成测试**：用 `bufconn` 或 127.0.0.1 随机端口起 2–3 个 Node（StaticResolver）验证 owner-only 路由、单跳、认证/TLS、关闭；不依赖 etcd。
- **etcd 集成测试**：通过环境变量（如 `REACHCACHE_ETCD_TEST=1`）控制，默认跳过；测试注册/发现/租约过期/重连重同步。
- 每个阶段门槛：`go test -race ./...` 与 `go vet ./...` 全绿；不用 `time.Sleep` 做时序断言（用 channel/barrier 同步）。
- 基准：store 并行 Get/Set（LRU vs LRU-2，读写 9:1 与批量扫描两种负载），Group 本地命中路径（allocs/op），记录对比数据。
- Fuzz（可选加分项）：store 随机操作序列与参考模型对照不变量；proto TTL 边界。

### 11.2 必须覆盖的回归场景（对应旧风险清单）

| 类别 | 场景 |
| --- | --- |
| 路由/拓扑 | self 在环中；两节点不递归；所有节点环一致；成员增删后有限键迁移（确定性）；Watch 重连/快照覆盖最终一致 |
| 内存/预算 | LRU 与 LRU-2 插入/更新/晋升/删除后 `Bytes <= MaxBytes`；超大 value 拒绝；更新变大触发淘汰；LRU-2 更新后不读回旧值；删除/过期后 value 可被 GC（弱引用/终结器验证） |
| 并发正确性 | LRU 过期 Get 与并发 Set 不误删新值；LRU-2 晋升→更新→淘汰→读不返回旧值；回源与 Set/Delete/Clear 的 barrier 交错不复活/不覆盖；singleflight 并发首调仅一次 Getter；waiter ctx 取消；panic 转 error |
| 锁/生命周期 | 回调内重入 Get/Set/Delete/Clear/Close 无死锁（带超时断言）；慢回调不阻塞读写；Clear/Close 幂等；Close 等回调排空；Group 关闭等回源退出（Getter 尊重 ctx） |
| 安全 | 缺 TLS/token 且未 AllowInsecure 构造失败；明文 dev 模式显式开启并告警；错 token/缺 token → Unauthenticated；TLS 证书不匹配失败；etcd 明文未显式允许失败 |
| 协议/上下文 | 错误码映射到哨兵错误；`ttl_ns<0` 拒绝；最大消息限制；上游 ctx 取消/超时传到远端并尽快返回；无 deadline 时应用 RPC 超时；远端错误不回退本地 Getter |
| 发现 | 前缀 `cache` 不匹配 `cache-admin`；revision 连续监听与压缩后全量重同步；租约续期失败后重注册；Register 失败导致 Start 失败；Close 注销并退出 goroutine |
| 兼容性清理 | 旧 `NewGroup/WithPeers/NewServer/NewClientPicker/Client/Peer` 等 API 全部移除或有明确替换（见 13） |

---

## 12. 实施阶段与交付门槛

| 阶段 | 内容 | 交付物 | 退出条件 |
| --- | --- | --- | --- |
| Phase 0 | 设计定型（本文档） | `docs/DESIGN.md` | 用户确认 |
| Phase 1 | 地基包：`store` 引擎 + LRU/LRU-2、`internal/flight`、`internal/ring` | 代码 + 单测 + benchmark | `go test -race ./...`、vet 全绿；穷举并发交错测试通过；基准达标 |
| Phase 2 | 单机 `Group`：ByteView、校验、loadGuard、回调分发、Stats、生命周期 | 根包单机 API、单测 | 单机场景回归测试全绿；race 通过；`examples/single` 可运行 |
| Phase 3 | 分布式核心：proto、transport、Node、owner-only 路由、安全、优雅关闭 | 可运行的静态发现多节点集群 | bufconn/本地端口 2–3 节点集成测试（路由/安全/ctx/关闭）全绿 |
| Phase 4 | 服务发现：`Resolver`/`Registrar`、Static、etcd（TLS/认证/键空间/revision watch/重连/注销） | 发现组件 + 测试 | 假 watch 状态机测试 + 可选真实 etcd 集成测试通过；服务名前缀隔离测试通过 |
| Phase 5 | 收尾发布：文档/README、示例重写、基准报告、CI（race+vet+test）、CHANGELOG | 发布提交 | 全量 `go test -race ./...`、`go vet ./...`、示例构建运行通过；打 tag `v0.2.0` |

实施在独立分支 `rewrite/v2` 进行；旧代码可从 tag `v0.1.1` / `v0.1.2` 查看；原 `temp/risk-remediation` 分支的 44 项风险清单已吸收进 11.2，该分支及其 WIP 代码已清理，不续写。Phase 1 开工时即可删除旧生产文件与旧测试（保持模块路径不变），避免两套 API 并存。

---

## 13. 与 v0.1.1 的决策对照

| 主题 | v0.1.1 | v2 |
| --- | --- | --- |
| 分布式模型 | 本地副本 + 异步单播同步 + `from_peer` | owner-only：仅归属节点缓存，非归属节点单跳转发 |
| 跨节点一致性 | 无版本，无乱序保护，TTL 重置，副本等 TTL 过期 | 无跨节点副本/同步；拓扑稳定时无陈旧；变更窗口明示边界 |
| 回源竞争 | 回源完成无条件写回，覆盖 Set/Delete/Clear | loadGuard（按 key 版本）+ Clear epoch，打断则不写回 |
| 字节预算 | LRU-2 忽略 `MaxBytes`；默认策略就是 LRU-2 | 两种策略都执行统一字节预算；单条超限拒绝 |
| LRU-2 | L1/L2 各自 map；更新只写 L1 可读旧值；逻辑删除残留引用 | 共享引擎单 key 单 entry + SLRU（probation/protected，目标比例降级），物理删除 |
| LRU 过期读 | 释放读锁后按 key 删除，可误删新值 | 分片锁内按 entry 处理，与写串行 |
| 回调 | 锁内同步（LRU）；LRU-2 锁外同步但被 Cache 外层锁包住 | 每 Store 异步串行分发，锁外，可重入，Close 排空 |
| SingleFlight | Load+Store 竞态；等待者无法取消 | 原子注册/按实例清理；独立 goroutine；等待者各自 ctx 取消；panic 转 error |
| 一致性哈希 | 每节点按本节点计数自适应重平衡（节点间不一致）；持锁调 Remove 死锁；环不含 self | 成员快照确定性建环（固定 100 虚拟节点、CRC32），self 强制入环，无自适应重平衡；原子快照不可变 |
| 服务发现 | 内嵌 etcd，前缀无 `/`，无 revision，Watch 断了不恢复 | `Resolver`/`Registrar` 接口；Static + etcd；前缀带 `/`、revision+1、压缩/断线全量重同步、租约重注册 |
| API/全局状态 | 包级 `groups` map、全局可变默认配置、panic 构造、同名覆盖 | 显式 `Node`/`Group` 所有权，校验返回 error，同名 `NewGroup` 在节点内返回 `ErrGroupExists` |
| 值类型 | `ByteView` 无构造函数、暴露 `Bytes()` 内部切片 | `NewByteView` 拷贝构造，只提供拷贝访问；空值合法；包内零拷贝 |
| 协议 | 自定 `code/msg` + 常返回 gRPC error；`Peer.Get` 无 ctx 固定 3s | 纯 gRPC status；ctx 透传/默认超时；`ttl_ns`；标准健康检查 |
| 异步与资源 | 每次同步一个 goroutine，无上限 | 无异步同步；固定后台 goroutine 集合；有界 key 状态表 |
| 安全 | gRPC/etcd 默认明文无认证；`from_peer` 可伪造；HTTP stats 无认证 | fail-closed 默认；显式 `AllowInsecure`；TLS1.2+ + Token 常量时间比对；移除内置 HTTP stats |
| 观测/日志 | `map[string]interface{}`；强制 logrus | 强类型 `Stats`；可选 `slog.Logger`；无强制日志依赖 |
| 关闭/生命周期 | 非幂等 Close、注册失败不影响启动、Stop 不等注销 | 全部幂等；Node.Start 注册/首份快照失败即返回错误；Close 有序优雅并支持 ctx 超时 |
| 代码布局 | 根包扁平 + 公开子包 store/consistenthash/singleflight/registry | 公开仅根包 + `store`；其余 internal；移除 registry/consistenthash/singleflight 公开包 |

---

## 14. 发布与分支

- 从 `main` 拉出 `rewrite/v2` 分支实施；完成 Phase 5 后合并回 `main` 并打 tag `v0.2.0`（破坏性版本，当前无外部使用者，无需兼容层）。
- `v0.1.1` / `v0.1.2` tag 保留可回溯；`dev`、`temp/risk-remediation`、`hotfix/rename2lowercase` 等历史分支已清理，风险清单内容已吸收进本文档 11.2。
- `README.md`、`DevFlow.md`、`store/README.md` 等文档在 Phase 5 按 v2 实际 API 与结构重写；旧文档不提前维护。
- go.mod：保持 `go 1.26` 与模块路径；依赖保留 grpc、protobuf、etcd client v3；移除 `github.com/sirupsen/logrus`。
