package etcd_storage

import (
	"github.com/storage-lock/go-storage"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// EtcdStorageOptions etcd 的存储选项
type EtcdStorageOptions struct {

	// 获取连接
	ConnectionManager storage.ConnectionManager[*clientv3.Client]

	// KeyPrefix etcd 中 key 的前缀，用于隔离不同的锁实例
	// 实际的 key 格式为：<KeyPrefix>/lock/<lockId>
	KeyPrefix string

	// TimeProvider 可选的时间源。etcd 没有服务端时间 API，默认用本机时间；
	// 跨机房部署且各节点时钟未对齐时，应注入 NTP 等外部时间源，
	// 否则租约过期判断会受时钟偏差影响（虽然 etcd 自身 CAS 不受影响）。
	TimeProvider storage.TimeProvider
}

func NewEtcdStorageOptions() *EtcdStorageOptions {
	return &EtcdStorageOptions{
		KeyPrefix: storage.DefaultStorageTableName,
	}
}

func NewEtcdStorageOptionsWithEndpoints(endpoints []string) *EtcdStorageOptions {
	return NewEtcdStorageOptions().SetConnectionManager(NewEtcdConnectionManagerFromEndpoints(endpoints))
}

func (x *EtcdStorageOptions) SetKeyPrefix(keyPrefix string) *EtcdStorageOptions {
	x.KeyPrefix = keyPrefix
	return x
}

func (x *EtcdStorageOptions) SetConnectionManager(connectionManager storage.ConnectionManager[*clientv3.Client]) *EtcdStorageOptions {
	x.ConnectionManager = connectionManager
	return x
}

// SetTimeProvider 设置外部时间源，用于 GetTime。
func (x *EtcdStorageOptions) SetTimeProvider(timeProvider storage.TimeProvider) *EtcdStorageOptions {
	x.TimeProvider = timeProvider
	return x
}

func (x *EtcdStorageOptions) Check() error {
	if x.KeyPrefix == "" {
		return ErrKeyPrefixEmpty
	}
	if x.ConnectionManager == nil {
		return ErrConnectionManagerNil
	}
	return nil
}
