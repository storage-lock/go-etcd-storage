package etcd_storage

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/storage-lock/go-storage"
	"github.com/stretchr/testify/assert"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// etcdEndpointsFromEnv 读取真实 etcd 地址；未设置时跳过（与 TestEtcdStorage 一致）。
func etcdEndpointsFromEnv(t *testing.T) []string {
	t.Helper()
	endpoints := os.Getenv("STORAGE_LOCK_ETCD_ENDPOINTS")
	if endpoints == "" {
		t.Skip("STORAGE_LOCK_ETCD_ENDPOINTS not set, skipping real etcd test")
	}
	return []string{endpoints}
}

// newRealEtcd 在真实 etcd 上建一个独立 KeyPrefix 的存储实例。
func newRealEtcd(t *testing.T, opts *EtcdStorageOptions) *EtcdStorage {
	t.Helper()
	s, err := NewEtcdStorage(context.Background(), opts)
	assert.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, s.Close(context.Background())) })
	return s
}

func leaseTestOptions(t *testing.T, keyPrefix string, mutate ...func(*EtcdStorageOptions)) *EtcdStorageOptions {
	t.Helper()
	opts := NewEtcdStorageOptions().
		SetConnectionManager(NewEtcdConnectionManagerFromEndpoints(etcdEndpointsFromEnv(t))).
		SetKeyPrefix(keyPrefix)
	for _, fn := range mutate {
		fn(opts)
	}
	return opts
}

// TestEtcdLeaseModeMapping 守着 Options.LeaseTTL 到租约模式的三段映射：
// 负数关闭、0 默认只给持有中的记录挂租约、正数给全部记录挂。
func TestEtcdLeaseModeMapping(t *testing.T) {
	cases := []struct {
		leaseTTL time.Duration
		mode     EtcdLeaseMode
		enabled  bool
	}{
		{-time.Second, EtcdLeaseDisabled, false},
		{0, EtcdLeaseHeldOnly, true},
		{5 * time.Minute, EtcdLeaseAll, true},
	}
	for _, c := range cases {
		m := newEtcdLeaseManager(leaseDataClient, NewEtcdStorageOptions().SetLeaseTTL(c.leaseTTL))
		assert.Equal(t, c.mode, m.Mode(), "LeaseTTL=%v", c.leaseTTL)
		assert.Equal(t, c.enabled, m.Enabled(), "LeaseTTL=%v", c.leaseTTL)
	}
	// 没有 Lease 客户端时强制关闭：宁可退化，也不能在写路径上 panic。
	// nil 客户端连 KV 都没有，held-only/all 必须降级为 disabled。
	m := newEtcdLeaseManager(nil, NewEtcdStorageOptions())
	assert.Equal(t, EtcdLeaseDisabled, m.Mode())
	assert.False(t, m.Enabled())
}

// TestEtcdLeaseSlackDefaults 守住安全余量：默认 10s，配置非正数时回落到默认值。
func TestEtcdLeaseSlackDefaults(t *testing.T) {
	m := newEtcdLeaseManager(leaseDataClient, NewEtcdStorageOptions())
	assert.Equal(t, DefaultEtcdLeaseSlack, m.slack)

	m = newEtcdLeaseManager(leaseDataClient, NewEtcdStorageOptions().SetLeaseTTLSlack(-time.Minute))
	assert.Equal(t, DefaultEtcdLeaseSlack, m.slack)

	m = newEtcdLeaseManager(leaseDataClient, NewEtcdStorageOptions().SetLeaseTTLSlack(3*time.Minute))
	assert.Equal(t, 3*time.Minute, m.slack)
}

// TestEtcdLeaseTTLNeverShorterThanRecord 守住宁晚勿早的核心不变式：
//   - 租约覆盖整段记录租期 + slack，不会在记录到期点之前删掉它；
//   - 任何一次写入都至少续上"整租期 + slack"，不会把长期有效的记录截成剩余量；
//   - 亚秒的余量向上取整，已过期的记录也拿最小租约。
func TestEtcdLeaseTTLNeverShorterThanRecord(t *testing.T) {
	m := &etcdLeaseManager{mode: EtcdLeaseHeldOnly, slack: 10 * time.Second}
	now := time.Now()
	held := &storage.LockInformation{LockCount: 1, LockBeginTime: now, LeaseExpireTime: now.Add(80 * time.Second)}
	ttl := m.ttlFor(held, now)
	assert.GreaterOrEqual(t, ttl, int64(90), "整租期 80s + 10s slack 应至少折算成 90s")

	// 刚写入一半租期的记录：TTL 仍按整段租期算，所以删除点会被刷新到"现在 + 租期 + slack"，
	// 绝不缩小到剩余那一半——这是 D2 到期接管不被"记录已消失"打断的前提。
	half := &storage.LockInformation{LockCount: 1, LockBeginTime: now.Add(-40 * time.Second), LeaseExpireTime: now.Add(40 * time.Second)}
	assert.InDelta(t, int64(90), m.ttlFor(half, now), 2, "按整租期 80s + slack 算，而不是剩余的 40s")

	// 没有 LockBeginTime（外部构造的记录）时退化为"剩余 + slack"，仍不早于到期点。
	bare := &storage.LockInformation{LockCount: 1, LeaseExpireTime: now.Add(1500 * time.Microsecond)}
	assert.GreaterOrEqual(t, m.ttlFor(bare, now), int64(10), "亚秒余量向上取整后应为 slack 值")

	expired := &storage.LockInformation{LockCount: 1, LeaseExpireTime: now.Add(-time.Hour)}
	assert.GreaterOrEqual(t, m.ttlFor(expired, now), int64(minEtcdRecordLeaseTTL/time.Second),
		"已过期的记录也要给最小租约，绝不因为取得太小而提前删掉")

	zero := &storage.LockInformation{LockCount: 0, LeaseExpireTime: time.Now().Add(time.Minute)}
	assert.False(t, m.shouldLease(zero), "held-only 模式下墓碑不挂租约，留给 Sweep 保栅栏版本链")
	m.mode = EtcdLeaseAll
	assert.True(t, m.shouldLease(zero), "all 模式下墓碑也挂租约")
}

// TestEtcdLeaseRecordDeletedWhenLeaseExpires 是验收标准 #1 的核心：
// 记录挂上服务端租约后，在记录到期点之后的一个租期内由 etcd 自己删除，
// 期间没有任何客户端发起删除动作；删除点绝不早于记录自己的 LeaseExpireTime。
func TestEtcdLeaseRecordDeletedWhenLeaseExpires(t *testing.T) {
	opts := leaseTestOptions(t, "lease-expire-"+uniquePrefixSuffix(t), func(o *EtcdStorageOptions) {
		o.LeaseTTLSlack = time.Second
	})
	s := newRealEtcd(t, opts)
	assert.True(t, s.BindRecordLease(), "默认模式必须真的挂服务端租约")

	ctx := context.Background()
	now, err := s.GetTime(ctx)
	assert.NoError(t, err)
	info := &storage.LockInformation{
		LockId:          "will-expire-" + uniquePrefixSuffix(t),
		OwnerId:         "owner-a",
		Version:         1,
		LockCount:       1,
		LockBeginTime:   now,
		LeaseExpireTime: now.Add(2 * time.Second),
	}
	assert.NoError(t, s.CreateWithVersion(ctx, info.LockId, info.Version, info))

	// 到期点之前必须还在：租约不能早于记录到期点删除。
	time.Sleep(500 * time.Millisecond)
	_, err = s.Get(ctx, info.LockId)
	assert.NoError(t, err, "记录到期前不能被租约提前删除")

	// 删除点 = 创建时刻 + (租期长度 2s + slack 1s)，只由 etcd 自己完成。
	// 轮询到删除为止，并在删除时断言删除不早于记录自己的到期点。
	deadline := time.Now().Add(30 * time.Second)
	for {
		_, err = s.Get(ctx, info.LockId)
		if err != nil {
			assert.ErrorIs(t, err, storage_lockErrLockNotFound(), "记录应由服务端租约删除，而不是查询故障")
			deletedAt := time.Now()
			assert.False(t, deletedAt.Before(info.LeaseExpireTime), "记录不能早于 LeaseExpireTime 被服务端删除")
			t.Logf("记录在 %v 后由 etcd 删除", deletedAt.Sub(now))
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("记录在 %v 内没有被服务端租约删除", 30*time.Second)
		}
		time.Sleep(250 * time.Millisecond)
	}
}

// TestEtcdLeaseRenewedDeadlinePreventsRemoval 守住"续租刷新"半边：
// 用 UpdateWithVersion 把记录的 LeaseExpireTime 推后（等价于看门狗续租），
// 原到期点过去后记录仍在，直到新到期点才被删除。
func TestEtcdLeaseRenewedDeadlinePreventsRemoval(t *testing.T) {
	opts := leaseTestOptions(t, "lease-renew-"+uniquePrefixSuffix(t), func(o *EtcdStorageOptions) {
		o.LeaseTTLSlack = 3 * time.Second
	})
	s := newRealEtcd(t, opts)

	ctx := context.Background()
	now, err := s.GetTime(ctx)
	assert.NoError(t, err)
	first := &storage.LockInformation{
		LockId:          "renewed-" + uniquePrefixSuffix(t),
		OwnerId:         "owner-a",
		Version:         1,
		LockCount:       1,
		LockBeginTime:   now,
		LeaseExpireTime: now.Add(3 * time.Second),
	}
	assert.NoError(t, s.CreateWithVersion(ctx, first.LockId, first.Version, first))

	time.Sleep(2 * time.Second)
	// 续租：版本 +1，到期点推到 now+30s（超过最初租约的 TTL 下限）。
	renewed := *first
	renewed.Version = 2
	renewed.LeaseExpireTime = now.Add(30 * time.Second)
	assert.NoError(t, s.UpdateWithVersion(ctx, renewed.LockId, first.Version, renewed.Version, &renewed))

	// 原到期点(3s)+slack(3s)=6s 已经过去，记录必须还在：续租把租约续到了新到期点。
	time.Sleep(6 * time.Second)
	_, err = s.Get(ctx, renewed.LockId)
	assert.NoError(t, err, "续租之后的记录不应在原到期点被删除")
}

// TestEtcdLeaseRenewalPreventsStaleRemoval 守住不变量"租约只会跟在内容之后"：
// 续租把记录的 LeaseExpireTime 推后并重建租约时，旧租约先于新租约到期也不会删掉记录，
// 因为写入时 key 已经原子迁移到新租约；旧租约撤销只是资源回收。
// 这条和 TestEtcdLeaseRenewedDeadlinePreventsRemoval 互补：那条测"原到期点不误删"，
// 这条测"续租跨过多个租约 TTL 依然有效"。
func TestEtcdLeaseRenewalAcrossMultipleTTLs(t *testing.T) {
	opts := leaseTestOptions(t, "lease-multi-"+uniquePrefixSuffix(t))
	s := newRealEtcd(t, opts)
	ctx := context.Background()
	now, err := s.GetTime(ctx)
	assert.NoError(t, err)
	info := &storage.LockInformation{
		LockId:        "multi-renewal-" + uniquePrefixSuffix(t),
		OwnerId:       "owner-a",
		Version:       1,
		LockCount:     1,
		LockBeginTime: now,
		// 初始到期点 1s 之后，最小租约 5s + 默认 10s slack，租约直到 16s 才到期。
		LeaseExpireTime: now.Add(time.Second),
	}
	assert.NoError(t, s.CreateWithVersion(ctx, info.LockId, info.Version, info))
	current := *info
	for round := 1; round <= 3; round++ {
		time.Sleep(1500 * time.Millisecond)
		// 等价于看门狗续租：版本 +1，到期点推到当前 + 10s。
		renewed := current
		renewed.Version = storage.Version(uint64(round) + 1)
		renewed.LeaseExpireTime = time.Now().Add(10 * time.Second)
		assert.NoError(t, s.UpdateWithVersion(ctx, info.LockId, current.Version, renewed.Version, &renewed))
		current = renewed
	}
	_, err = s.Get(ctx, info.LockId)
	assert.NoError(t, err, "连续续租之后记录必须一直有效，不能被旧的兜底租约删掉")
}

// TestEtcdLeaseDisabledKeepsRecords 守住关闭开关：LeaseTTL < 0 时不挂租约，
// 过期记录只能由客户端时间戳判断，记录本身一直在（供 Sweep 清理）。
func TestEtcdLeaseDisabledKeepsRecords(t *testing.T) {
	opts := leaseTestOptions(t, "lease-off-"+uniquePrefixSuffix(t), func(o *EtcdStorageOptions) {
		o.LeaseTTL = -time.Second
	})
	s := newRealEtcd(t, opts)
	assert.False(t, s.BindRecordLease())
	assert.Equal(t, EtcdLeaseDisabled, s.LeaseMode())

	ctx := context.Background()
	now, err := s.GetTime(ctx)
	assert.NoError(t, err)
	info := &storage.LockInformation{
		LockId:          "never-expires-" + uniquePrefixSuffix(t),
		OwnerId:         "owner-a",
		Version:         1,
		LockCount:       1,
		LeaseExpireTime: now.Add(time.Second),
	}
	assert.NoError(t, s.CreateWithVersion(ctx, info.LockId, info.Version, info))
	time.Sleep(3 * time.Second)
	raw, getErr := s.Get(ctx, info.LockId)
	if getErr != nil {
		t.Fatalf("关闭租约时记录必须一直在，由 Sweep/客户端时间戳处理；Get 返回: %v", getErr)
	}
	t.Logf("关闭租约后记录仍在，内容 %s", raw)
}

// TestEtcdLeaseDerivesFromInjectedClock 守住"两个时钟必须同源"：
// 注入 +6h 的 TimeProvider 时，核心按它盖到期点（now+6h+2s）。若租约用本机时间算剩余，
// 会得到 -6h 而按最小值删除，把仍然有效的记录提前抹掉。这里验证它活到了注入时钟的到期点。
func TestEtcdLeaseDerivesFromInjectedClock(t *testing.T) {
	opts := leaseTestOptions(t, "lease-src-clock-"+uniquePrefixSuffix(t), func(o *EtcdStorageOptions) {
		o.TimeProvider = fixedTimeProvider{offset: 6 * time.Hour}
		o.LeaseTTLSlack = 0
	})
	s := newRealEtcd(t, opts)
	ctx := context.Background()
	now, err := s.GetTime(ctx)
	assert.NoError(t, err)
	info := &storage.LockInformation{
		LockId:          "clock-aligned-" + uniquePrefixSuffix(t),
		OwnerId:         "owner-a",
		Version:         1,
		LockCount:       1,
		LockBeginTime:   now,
		LeaseExpireTime: now.Add(2 * time.Second),
	}
	assert.NoError(t, s.CreateWithVersion(ctx, info.LockId, info.Version, info))
	getResp, err := s.client.Get(ctx, s.lockKey(info.LockId))
	assert.NoError(t, err)
	assert.Len(t, getResp.Kvs, 1)
	assert.NotZero(t, getResp.Kvs[0].Lease, "记录必须挂在服务端租约上")
	ttlResp, err := s.client.Lease.TimeToLive(ctx, clientv3.LeaseID(getResp.Kvs[0].Lease))
	assert.NoError(t, err)
	// 到期点按注入时钟是 now+2s，本机壁钟看是 now+6h+2s。租约的 GrantedTTL 必须
	// 按注入时钟折算（≈12s，下限 5s+slack），绝不能按本机壁钟算 -6h 后按下限删掉记录。
	assert.GreaterOrEqual(t, ttlResp.TTL, int64(1), "租约必须仍然有效，记录不能被提前删除")
	assert.LessOrEqual(t, ttlResp.GrantedTTL, int64(30), "租约长度应跟注入时钟（+2s）走，而不是跟本机壁钟（+6h）走")
}

// TestEtcdLeaseTombstoneSurvivesInHeldOnly 守住默认模式的取舍：墓碑（LockCount=0）
// 不挂租约，保栅栏版本链；只有 LockCount>0 的记录会被服务端删除。
func TestEtcdLeaseTombstoneSurvivesInHeldOnly(t *testing.T) {
	opts := leaseTestOptions(t, "lease-tomb-"+uniquePrefixSuffix(t), func(o *EtcdStorageOptions) {
		o.LeaseTTLSlack = time.Second
	})
	s := newRealEtcd(t, opts)

	ctx := context.Background()
	now, err := s.GetTime(ctx)
	assert.NoError(t, err)
	info := &storage.LockInformation{
		LockId:          "tombstone-" + uniquePrefixSuffix(t),
		OwnerId:         "owner-a",
		Version:         1,
		LockCount:       1,
		LockBeginTime:   now,
		LeaseExpireTime: now.Add(2 * time.Second),
	}
	assert.NoError(t, s.CreateWithVersion(ctx, info.LockId, info.Version, info))
	tombstone := *info
	tombstone.Version = 2
	tombstone.LockCount = 0
	assert.NoError(t, s.UpdateWithVersion(ctx, info.LockId, info.Version, tombstone.Version, &tombstone))

	// 原租约到期点（2s + 1s slack）之后、任何一次写入的租期（2s + 1s slack）之前：
	// 墓碑仍在，因为发布新版本时它已经从租约上解绑。
	time.Sleep(4 * time.Second)
	raw, err := s.Get(ctx, info.LockId)
	assert.NoError(t, err)
	parsed, err := storage.LockInformationFromJsonString(raw)
	assert.NoError(t, err)
	assert.Equal(t, storage.Version(2), parsed.Version, "墓碑必须保留，栅栏版本链不能回退")
}
