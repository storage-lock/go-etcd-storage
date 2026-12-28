package etcd_storage

import "fmt"

var (

	// ErrKeyPrefixEmpty 参数中 KeyPrefix 为空
	ErrKeyPrefixEmpty = fmt.Errorf("KeyPrefix can not empty")

	// ErrConnectionManagerNil 连接管理器没有指定
	ErrConnectionManagerNil = fmt.Errorf("ConnectionManager can not nil")
)

var (
	// ErrEtcdLeaseUnavailable 表示配置要求使用服务端租约，但连接到的客户端没有 Lease 能力。
	// 正常情况下 clientv3.Client 总是带 Lease，这里只是防御性错误，
	// 避免"配置了租约却静默不生效"。
	ErrEtcdLeaseUnavailable = fmt.Errorf("etcd client lease is unavailable")
)
