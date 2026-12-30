# ReachCache v0.2.0 基准报告

- 日期：2026-12-30
- 环境：Windows amd64，Go 1.26.5，Intel Core i5-12500H（16 逻辑线程），`GOMAXPROCS=16`
- 命令：

```bash
go test -run '^$' -bench . -benchtime=300ms ./store/... .
```

## 结果

### Store 并行读写（4096 个 key，128 B value，64 MiB 预算，16 线程）

| benchmark | ns/op | allocs/op |
| --- | ---: | ---: |
| `BenchmarkStoreParallel/lru/Get-16` | 82.27 | 0 |
| `BenchmarkStoreParallel/lru/Set-16` | 128.7 | 0 |
| `BenchmarkStoreParallel/lru2/Get-16` | 82.87 | 0 |
| `BenchmarkStoreParallel/lru2/Set-16` | 129.7 | 0 |

### Store 读写 9:1 混合（`BenchmarkStoreReadHeavy`，16 线程）

| benchmark | ns/op | allocs/op |
| --- | ---: | ---: |
| `BenchmarkStoreReadHeavy/lru-16` | 87.47 | 0 |
| `BenchmarkStoreReadHeavy/lru2-16` | 88.20 | 0 |

### Group 本地命中路径

| benchmark | ns/op | allocs/op |
| --- | ---: | ---: |
| `BenchmarkGroupLocalHit-16` | 171.3 | 0 |

说明：`Group.Get` 本地命中路径返回不可变 `ByteView`（只读视图，不在热路径拷贝值），
包含一次 store 查找、策略位置更新与统计计数，基准下为 0 allocs/op。

## 解读与注意事项

- LRU 与 LRU-2（SLRU）在纯吞吐基准下接近；LRU-2 的收益体现在存在批量冷数据扫描的场景（保护 protected 队列中的热数据），代价是额外的队列状态与晋升/降级逻辑。
- 以上为共享 16 逻辑线程的短时长（300ms）采样，结果会随负载、CPU 与 Go 版本波动；用于回归对比基线，而非绝对性能承诺。
- 可按需延长 `-benchtime`、增加 `-count` 或用 `-cpu` 指定并行度复现。
- 分布式转发与 etcd 发现未包含在本基准中；可选真实 etcd 集成测试通过 `REACHCACHE_ETCD_TEST=1` 启用。
