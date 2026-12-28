package etcd_storage

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/storage-lock/go-storage"
	storage_lock "github.com/storage-lock/go-storage-lock"
	clientv3 "go.etcd.io/etcd/client/v3"
)

func storage_lockErrLockNotFound() error { return storage_lock.ErrLockNotFound }

// fixedTimeProvider 是带固定偏移的时间源，用来模拟客户机墙钟被拨快/拨慢。
// 只在显式注入 Options.TimeProvider 时生效，因此不会干扰"默认走服务端时间"的路径。
type fixedTimeProvider struct{ offset time.Duration }

func (f fixedTimeProvider) GetTime(context.Context) (time.Time, error) {
	return time.Now().Add(f.offset), nil
}

// timeProviderWithWallClock 是一个"故意落后/领先的真实墙钟"：
// 用来验证写路径完全避开本机绝对时间。机器时钟被直接拨动的场景
// 无法在本机可靠地测试，这里用这个替代物把所有时间计算的输入换掉。
type timeProviderWithWallClock struct{ offset time.Duration }

func (p *timeProviderWithWallClock) GetTime(context.Context) (time.Time, error) {
	return time.Now().Add(p.offset), nil
}

var _ storage.TimeProvider = (*timeProviderWithWallClock)(nil)

// fakeClientWithNoLease 是"有客户端但没有 Lease API"的代表：
// CtxClient 手工拼装、不赋 Lease 字段。租约管理器必须据此自动降级为 disabled。
// leaseDataClient 是"有 Lease 客户端但 KV 不可用"的代表：租约管理器把它当成可用，
// 不访问 KV。用 Connect 成的真客户端保证 Lease 字段被正确赋值。
var leaseDataClient = newLeaseDataClient()

func newLeaseDataClient() *clientv3.Client {
	c, err := clientv3.New(clientv3.Config{Endpoints: []string{"127.0.0.1:1"}, DialTimeout: time.Second})
	if err != nil {
		panic(err)
	}
	return c
}

// leaseSeq 每次进程启动从当前时间纳秒起跳：etcd 是持久化的，
// 若序号每次从 1 开始，重跑测试会撞上上一轮残留的 key（Create 拿到"已存在"）。
var leaseSeq = func() *atomic.Int64 {
	v := atomic.Int64{}
	v.Store(time.Now().UnixNano())
	return &v
}()

func uniquePrefixSuffix(t interface{ Helper() }) string {
	_ = t
	return fmt.Sprintf("%d", leaseSeq.Add(1))
}

var _ storage.TimeProvider = fixedTimeProvider{}
