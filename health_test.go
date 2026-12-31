package etcd_storage

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"
)

// Health 是 v0.4.0 新接线的能力（P1-4）：对锁前缀做一次只取计数的 Range。
func TestEtcdStorage_Health(t *testing.T) {
	kv := &fakeKV{}
	s := &EtcdStorage{options: &EtcdStorageOptions{KeyPrefix: "locks"}, client: newFakeClient(kv, &fakeWatcher{})}
	// fakeKV 返回空响应 + 无错误 → 健康
	if err := s.Health(context.Background()); err != nil {
		t.Fatalf("Range 成功时 Health 应返回 nil，实际 %v", err)
	}
}

func TestEtcdStorage_Health_RangeFails(t *testing.T) {
	kv := &fakeKV{getErr: errors.New("etcd unavailable")}
	s := &EtcdStorage{options: &EtcdStorageOptions{KeyPrefix: "locks"}, client: newFakeClient(kv, &fakeWatcher{})}
	if err := s.Health(context.Background()); err == nil {
		t.Fatal("Range 失败时 Health 必须返回错误")
	}
}

func TestEtcdStorage_Health_ClientNil(t *testing.T) {
	s := &EtcdStorage{options: &EtcdStorageOptions{KeyPrefix: "locks"}}
	if err := s.Health(context.Background()); err == nil {
		t.Fatal("client 为 nil 时 Health 应返回错误")
	}
}

// TestEtcdStorage_Health_RealServer 跑真实 etcd（本机 docker-etcd-1:2379），
// 验证 Health 走的是真 Range 而不是 fake 分支。
func TestEtcdStorage_Health_RealServer(t *testing.T) {
	env := os.Getenv("STORAGE_LOCK_ETCD_ENDPOINTS")
	if env == "" {
		t.Skip("STORAGE_LOCK_ETCD_ENDPOINTS 未设置，跳过真实 etcd 健康检查")
	}
	s, err := NewEtcdStorage(context.Background(), &EtcdStorageOptions{
		ConnectionManager: NewEtcdConnectionManagerFromEndpoints(strings.Split(env, ",")),
		KeyPrefix:         "health-test",
	})
	if err != nil {
		t.Fatalf("创建 etcd storage 失败: %v", err)
	}
	if err := s.Health(context.Background()); err != nil {
		t.Fatalf("etcd 可达时 Health 应返回 nil，实际 %v", err)
	}
	// 关闭客户端后必须翻成错误。探针请求一定要带超时：etcd 客户端在连接关闭后
	// 会按内部重试策略反复重试（实测不带超时要 ~2.5s 才返回），探针超时上限必须小于
	// 负载均衡器的摘除窗口，否则探针自己先超时、health_storage 的 error 就带不回来。
	if err := s.client.Close(); err != nil {
		t.Fatalf("关闭 etcd 客户端失败: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if err := s.Health(ctx); err == nil {
		t.Fatal("etcd 客户端已关闭时 Health 应返回错误")
	}
}
