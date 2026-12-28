# go-etcd-storage

## 能做什么

- `CapabilityCAS` — 单 key 线性一致条件写（建锁前提）
- `CapabilityReliableTime` — 可信、跨节点可协调的时间源（建锁前提）
- `CapabilityAtomicDelete` — 原子条件删除
- `CapabilityWatch` — 状态变更通知（仅优化等待，不是互斥前提）

`GetName()` 返回 `etcd-storage`。

## 构造函数

```go
func NewEtcdConnectionManagerFromEndpoints(endpoints []string)
func NewEtcdConnectionManagerFromClient(client *clientv3.Client)
func NewEtcdStorage(ctx context.Context, options *EtcdStorageOptions)
```

包名：`etcd_storage`

## 分布式锁的前提

锁的正确性依赖两件事：同一个 `lockId` 上有**线性一致的 CAS**，以及
**可靠、单调且跨节点可协调的时间源**。能力标志是接口自述，不是证明；
具体约束与故障模型见
[go-storage-lock 的 README](https://github.com/storage-lock/go-storage-lock#能力边界)。

## 记录级服务端租约（`LeaseBinder`）

本包实现 `storage.LeaseBinder`（`BindRecordLease()` 为 true）：`CreateWithVersion` /
`UpdateWithVersion` / `DeleteWithVersion` / `CompareAndSwapBatch` 会把记录挂到 etcd 的
`clientv3.Lease` 上，`Put WithLease` 与 CAS 在同一个 `Txn` 里提交。处理者崩溃、被长暂停
且没人续租时，记录由 etcd 自己删掉，其它参与者不必再靠自己的壁钟判断它是否失效。

- **TTL 按整租期算**：`TTL = max(LeaseExpireTime-now, LeaseExpireTime-LockBeginTime) + LeaseTTLSlack`
  （默认 slack 10s，最小 5s），即"距这一次写入至少再活一个完整租期"。已存在的租约剩余秒数
  足够就复用，不够就 `Grant` 新租约并在 Put 里把 key 原子迁过去，所以删除点永远晚于
  记录自己声明的到期点，不会更早删。
- **默认只挂 `LockCount > 0` 的记录**（`LeaseTTL` 未设/0）：墓碑必须活过租约点，用来保证
  fencing 版本严格递增；`SetLeaseTTL(>0)` 对所有记录挂租约，`SetLeaseTTL(<0)` 完全关闭。
  即使是 `>0` 模式，删除点也是"最后一次写入 + 整租期 + slack"，不会把到期后紧接着被别人
  接管的记录抢先删掉。
- **不做权威**：etcd 没有服务端时间 API（`LeaseTimeToLive` 响应不含集群时钟），
  记录的租约边界仍由 `GetTime` 决定（默认为本机时间，可 `SetTimeProvider` 注入）。
  细节见 [go-storage-lock 的 CURRENT_CAPABILITIES.md](https://github.com/storage-lock/go-storage-lock/blob/main/CURRENT_CAPABILITIES.md)。

## 用法

```go
store, err := etcd_storage.NewEtcdConnectionManagerFromEndpoints(...)
lock, err := storage_lock.NewStorageLock(store, "my-lock-key")
owner := lock.NewOwnerId()
err = lock.Lock(ctx, owner)
```

同一套 `构造 Storage → NewStorageLock → Lock(ctx, ownerId)` 在
[go-storage-lock-example](https://github.com/storage-lock/go-storage-lock-example) 里有
各后端的完整示例。

## License

MIT
