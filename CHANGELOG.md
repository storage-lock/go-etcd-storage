# Changelog

## v0.2.2
_发布日期：2027-01-01_

- feat: 实现可选接口 `storage.HealthCheckable`（`Health(ctx) error`），供 HTTP 服务的
  `/health` 做真实存储级探活（P1-4）。对锁 key 前缀做一次 `WithCountOnly` 的 Range 请求，验证客户端与集群可达。

## v0.2.1
_发布日期：2026-12-30_


### 修复

- 升到 go-storage v0.2.0 / go-storage-lock v0.3.8。`etcd_lease_test.go` 用到的
  `storage.LeaseBinder` 与 `BindRecordLease` 在 go-storage v0.2.0 引入，
  v0.1.1 下 `GOWORK=off`（下游视角）会 `undefined`。

## v0.2.0
_发布日期：2026-12-30_

### 新增

- 实现 `storage.AtomicBatchStorage.CompareAndSwapBatch`：多个 key 的条件写放进同一次线性一致提交，
  并声明 `CapabilityAtomicBatch`，核心 `MultiLock`（多 key 全有全无）首次可在本介质上使用。
  参数非法（空 LockID / nil Information / NewVersion=0 / 重复 LockID）在任何存储访问前返回；
  任一前提不成立时一个 key 都不写。
- chore: 补 MIT LICENSE


### 修复

- etcd client 升级到 v3.7.3，与工作区/集成测试保持一致。v3.7 的 `KV` 接口
  新增 `GetStream` 方法，测试 fake 补齐实现（放在独立文件里），
  否则在 go.work 工作区模式下本包测试无法编译。

## v0.0.3
_发布日期：2026-10-24_

- build: use published go-events v0.0.5

## v0.0.2
_发布日期：2026-10-12_

- fix: Watch 在通知被阻塞时也能被 ctx 取消打断

## v0.0.1
_发布日期：2026-10-12_

- build: 依赖改为已发布版本，移除本地 replace
