//go:build !etcd35

package etcd_storage

// etcd client v3.7 的 KV 接口新增了 GetStream。
// fakeKV 必须实现它才能满足接口；3.5 没有这个方法，所以在单独文件里补齐。
import (
	"context"
	"errors"

	"go.etcd.io/etcd/client/v3"
)

func (k *fakeKV) GetStream(context.Context, string, ...clientv3.OpOption) (clientv3.GetStreamChan, error) {
	return nil, errors.New("unused")
}
