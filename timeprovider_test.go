package etcd_storage

import (
	"context"
	"testing"
	"time"

	"github.com/storage-lock/go-storage"
	"github.com/stretchr/testify/assert"
)

// fixedTimeProviderT3 是测试用固定时间源，用来证明注入的 TimeProvider 真的被 GetTime 使用。
type fixedTimeProviderT3 struct{ t time.Time }

func (f *fixedTimeProviderT3) GetTime(context.Context) (time.Time, error) { return f.t, nil }

// TestGetTimeUsesInjectedProvider 守着 T3 新增的时间源注入点。
// 此前 EtcdStorageOptions 根本没有 TimeProvider 字段，GetTime 硬编码 time.Now()，
// 时钟未对齐的跨地域部署无处注入 NTP —— 注释写着"可注入 go-ntp-time-provider"，
// 实际没有注入入口。
func TestGetTimeUsesInjectedProvider(t *testing.T) {
	fixed := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	s, err := NewEtcdStorage(context.Background(), &EtcdStorageOptions{
		ConnectionManager: NewEtcdConnectionManagerFromClient(newFakeClient(&fakeKV{}, &fakeWatcher{})),
		KeyPrefix:         "locks",
		TimeProvider:      &fixedTimeProviderT3{t: fixed},
	})
	assert.NoError(t, err)

	got, err := s.GetTime(context.Background())
	assert.NoError(t, err)
	assert.True(t, got.Equal(fixed), "GetTime 应使用注入的时间源，got %v", got)

	// 不注入时回退本机时间（etcd 生产集群普遍有 NTP 同步）
	plain := newTestEtcd(t, &fakeKV{}, &fakeWatcher{})
	got2, err := plain.GetTime(context.Background())
	assert.NoError(t, err)
	assert.WithinDuration(t, time.Now(), got2, time.Second)
}

// TestOptionsTimeProviderInterface 确认注入点满足 Storage 的 TimeProvider 契约。
func TestOptionsTimeProviderInterface(t *testing.T) {
	var _ storage.TimeProvider = (&fixedTimeProviderT3{})

	opts := NewEtcdStorageOptions().SetTimeProvider(&fixedTimeProviderT3{t: time.Now()})
	assert.NotNil(t, opts.TimeProvider)

	opts.SetTimeProvider(nil)
	assert.Nil(t, opts.TimeProvider)
}
