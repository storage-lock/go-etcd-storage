package etcd_storage

import (
	"time"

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

	// LeaseTTL 决定是否给记录挂 etcd 服务端租约（clientv3.Lease），
	// 使记录在到期后由 etcd 自己删除，而不是永远等客户端来清理。
	//
	// 租约长度按记录自己的租期派生：max(剩余租期, 记录租期长度) + LeaseTTLSlack。
	// 即"距上一次写入至少再活一个完整租期"——任何一次写入都会刷新这条租约，
	// 所以删除点永远是"最后一次写入之后一个租期"，既不早于记录声明的到期点，
	// 也不会把仍在被处理的记录（队列元素、续租中的锁）提前抹掉。
	//
	// 语义：
	//   - 0（默认）：只为"仍被持有"的记录（LockCount > 0 且 LeaseExpireTime 非零）
	//     挂租约；墓碑、已释放记录不挂（普通 Put 即解绑），由 Sweep 按保留期清理，
	//     保证栅栏版本链完整。
	//   - > 0：所有 LeaseExpireTime 非零的记录都挂租约，包括墓碑。适合不需要长期保留
	//     墓碑、可接受"记录消失导致版本链重置"的部署。
	//   - < 0：关闭，完全不使用 Lease；记录只能由客户端按时间戳判断过期。
	//
	// 记住租约只是兜底：持有者崩溃、被长暂停、或客户端时钟停摆时，由 etcd 替它清理；
	// 有效期判断仍由 LeaseExpireTime 与 GetTime 决定。
	LeaseTTL time.Duration

	// LeaseTTLSlack 是租约时长在"整租期"之外额外保留的安全余量，默认 10s。
	// 它保证删除点至少比记录自己声明的到期点晚这么多（在持有者一直续租的情况下）
	// ——宁可让记录多活一会儿，也不能因为传输抖动或一次迟到的写入把仍然有效的记录删掉。
	LeaseTTLSlack time.Duration
}

func NewEtcdStorageOptions() *EtcdStorageOptions {
	return &EtcdStorageOptions{
		KeyPrefix:     storage.DefaultStorageTableName,
		LeaseTTLSlack: DefaultEtcdLeaseSlack,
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

// SetLeaseTTL 配置服务端租约模式（0 = 仅持有者，> 0 = 全部记录，< 0 = 关闭）。
func (x *EtcdStorageOptions) SetLeaseTTL(leaseTTL time.Duration) *EtcdStorageOptions {
	x.LeaseTTL = leaseTTL
	return x
}

// SetLeaseTTLSlack 配置租约相对记录到期点的额外保留余量。
func (x *EtcdStorageOptions) SetLeaseTTLSlack(slack time.Duration) *EtcdStorageOptions {
	x.LeaseTTLSlack = slack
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
