package etcd_storage

import (
	"context"
	"os"
	"testing"

	"github.com/storage-lock/go-storage"
	storage_lock "github.com/storage-lock/go-storage-lock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// These tests pin the AtomicBatchStorage contract that MultiLock relies on.
// Errors are checked against a fake client (no etcd needed); the all-or-nothing
// behaviour needs a real etcd backend, so it is env gated like the existing
// TestEtcdStorage.

func etcdBatchOptions(t *testing.T) *EtcdStorageOptions {
	t.Helper()
	endpoints := os.Getenv("STORAGE_LOCK_ETCD_ENDPOINTS")
	if endpoints == "" {
		t.Skip("STORAGE_LOCK_ETCD_ENDPOINTS not set, skipping etcd batch test")
	}
	return NewEtcdStorageOptionsWithEndpoints([]string{endpoints}).SetKeyPrefix("atomic-batch-test")
}

func newBatchStorage(t *testing.T) *EtcdStorage {
	t.Helper()
	s, err := NewEtcdStorage(context.Background(), etcdBatchOptions(t))
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close(context.Background()) })
	return s
}

func batchInfo(id, owner string, version storage.Version) *storage.LockInformation {
	return &storage.LockInformation{LockId: id, OwnerId: owner, Version: version, LockCount: 1}
}

// TestEtcdStorageDeclaresAtomicBatch 声明能力位是上层 NewMultiLock 放行的唯一依据。
func TestEtcdStorageDeclaresAtomicBatch(t *testing.T) {
	s := newTestEtcd(t, &fakeKV{getResp: &clientv3.GetResponse{}}, &fakeWatcher{})
	assert.True(t, storage.HasCapability(s, storage.CapabilityAtomicBatch))
	var _ storage.AtomicBatchStorage = s
}

// TestCompareAndSwapBatchRejectsBadOps 参数非法时不写任何 key：
// 空 LockID、nil Information、NewVersion=0（0 是"不存在"哨兵）、重复 LockID。
func TestCompareAndSwapBatchRejectsBadOps(t *testing.T) {
	ctx := context.Background()
	store := newTestEtcd(t, &fakeKV{getResp: &clientv3.GetResponse{}}, &fakeWatcher{})

	err := store.CompareAndSwapBatch(ctx, []storage.CASOp{
		{LockID: "", NewVersion: 1, Information: batchInfo("", "o", 1)},
	})
	assert.ErrorIs(t, err, storage_lock.ErrInvalidOptions)

	err = store.CompareAndSwapBatch(ctx, []storage.CASOp{
		{LockID: "a", NewVersion: 1},
	})
	assert.ErrorIs(t, err, storage_lock.ErrInvalidOptions)

	err = store.CompareAndSwapBatch(ctx, []storage.CASOp{
		{LockID: "a", NewVersion: 0, Information: batchInfo("a", "o", 0)},
	})
	assert.ErrorIs(t, err, storage_lock.ErrInvalidOptions)

	err = store.CompareAndSwapBatch(ctx, []storage.CASOp{
		{LockID: "a", NewVersion: 1, Information: batchInfo("a", "o", 1)},
		{LockID: "a", NewVersion: 2, Information: batchInfo("a", "o", 2)},
	})
	assert.ErrorIs(t, err, storage_lock.ErrInvalidOptions)

	require.NoError(t, store.CompareAndSwapBatch(ctx, nil))
	require.NoError(t, store.CompareAndSwapBatch(ctx, []storage.CASOp{}))
}

// TestCompareAndSwapBatchMapsFailedTxn 一次失败的 Txn 必须映射成 ErrVersionMiss，不能静默成功。
// 假客户端让 Get 返回一条版本为 1 的记录（前提成立），再让 Txn 回 Succeeded=false，
// 模拟"前提在 Commit 那一刻被别人改掉"。
func TestCompareAndSwapBatchMapsFailedTxn(t *testing.T) {
	kv := &fakeKV{
		getResp: kvOf("/locks/lock/a", 7, encodeEtcd("1", lockJSON("o"))),
		txn:     &fakeTxn{resp: txnResp(false)},
	}
	store := newTestEtcd(t, kv, &fakeWatcher{})
	err := store.CompareAndSwapBatch(context.Background(), []storage.CASOp{
		{LockID: "a", ExpectedVersion: 1, NewVersion: 2, Information: batchInfo("a", "o", 2)},
	})
	assert.ErrorIs(t, err, storage_lock.ErrVersionMiss)
}

// TestCompareAndSwapBatchAllOrNothing 是 MultiLock 依赖的核心语义：
// 任一 key 的前提不成立时，整批一个 key 都不写。
func TestCompareAndSwapBatchAllOrNothing(t *testing.T) {
	ctx := context.Background()
	store := newBatchStorage(t)
	prefixIDs := []string{"batch-a", "batch-b"}
	for _, id := range prefixIDs {
		_ = store.DeleteWithVersion(ctx, id, 0, nil)
	}
	t.Cleanup(func() {
		for _, id := range prefixIDs {
			_, _ = store.client.Delete(context.Background(), store.lockKey(id))
		}
	})

	// 预先放一条版本 3 的记录，让批次里的 ExpectedVersion 对不上。
	require.NoError(t, store.CreateWithVersion(ctx, "batch-b", 3, batchInfo("batch-b", "other", 3)))

	err := store.CompareAndSwapBatch(ctx, []storage.CASOp{
		{LockID: "batch-a", NewVersion: 1, Information: batchInfo("batch-a", "me", 1)},
		{LockID: "batch-b", ExpectedVersion: 9, NewVersion: 4, Information: batchInfo("batch-b", "me", 4)},
	})
	require.ErrorIs(t, err, storage_lock.ErrVersionMiss)
	// 整批没生效：batch-a 仍未创建，batch-b 内容未变。
	_, err = store.Get(ctx, "batch-a")
	require.ErrorIs(t, err, storage_lock.ErrLockNotFound)
	raw, err := store.Get(ctx, "batch-b")
	require.NoError(t, err)
	require.Equal(t, batchInfo("batch-b", "other", 3).ToJsonString(), raw)

	// 条件成立时全部生效。
	require.NoError(t, store.CompareAndSwapBatch(ctx, []storage.CASOp{
		{LockID: "batch-a", NewVersion: 1, Information: batchInfo("batch-a", "me", 1)},
		{LockID: "batch-b", ExpectedVersion: 3, NewVersion: 4, Information: batchInfo("batch-b", "me", 4)},
	}))
	_, err = store.Get(ctx, "batch-a")
	require.NoError(t, err)
	raw, err = store.Get(ctx, "batch-b")
	require.NoError(t, err)
	require.Equal(t, batchInfo("batch-b", "me", 4).ToJsonString(), raw)

	// ExpectedVersion=0 的语义是"必须不存在"；已存在时整批失败，且一个 key 都不写。
	err = store.CompareAndSwapBatch(ctx, []storage.CASOp{
		{LockID: "batch-a", ExpectedVersion: 0, NewVersion: 2, Information: batchInfo("batch-a", "x", 2)},
	})
	require.Error(t, err)
	raw, err = store.Get(ctx, "batch-a")
	require.NoError(t, err)
	require.Equal(t, batchInfo("batch-a", "me", 1).ToJsonString(), raw, "rejected create still overwrote batch-a")
}

// TestMultiLockAllOrNothingOnEtcd 让核心 MultiLock 在真实 etcd 上跑一遍全有全无。
func TestMultiLockAllOrNothingOnEtcd(t *testing.T) {
	ctx := context.Background()
	store := newBatchStorage(t)
	ids := []string{"ml-a", "ml-b"}
	for _, id := range ids {
		_, _ = store.client.Delete(ctx, store.lockKey(id))
	}
	t.Cleanup(func() {
		for _, id := range ids {
			_, _ = store.client.Delete(context.Background(), store.lockKey(id))
		}
	})

	first, err := storage_lock.NewStorageLock(store, "ml-b")
	require.NoError(t, err)
	require.NoError(t, first.Lock(ctx, "other"))
	defer func() { _ = first.UnLock(context.Background(), "other") }()

	left, err := storage_lock.NewStorageLock(store, "ml-a")
	require.NoError(t, err)
	right, err := storage_lock.NewStorageLock(store, "ml-b")
	require.NoError(t, err)
	multi, err := storage_lock.NewMultiLock("me", right, left)
	require.NoError(t, err)

	err = multi.Lock(ctx)
	require.ErrorIs(t, err, storage_lock.ErrLockBusy)
	_, err = store.Get(ctx, "ml-a")
	require.ErrorIs(t, err, storage_lock.ErrLockNotFound, "rejected batch still created ml-a")

	require.NoError(t, first.UnLock(ctx, "other"))
	require.NoError(t, multi.Lock(ctx))
	require.Equal(t, 2, multi.HeldCount())
	sibling, err := storage_lock.NewStorageLock(store, "ml-a")
	require.NoError(t, err)
	require.ErrorIs(t, sibling.TryLock(ctx, "third"), storage_lock.ErrLockBusy)
	require.NoError(t, multi.UnLock(ctx))
	require.NoError(t, sibling.TryLock(ctx, "third"))
}
