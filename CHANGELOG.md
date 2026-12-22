# Changelog

## v0.2.0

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

## Unreleased

- chore: 补 MIT LICENSE
- build: 升级依赖到 go-storage/go-storage-lock v0.1.0
