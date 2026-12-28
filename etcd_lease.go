package etcd_storage

import (
	"context"
	"fmt"
	"reflect"
	"sync"
	"time"

	"github.com/storage-lock/go-storage"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// DefaultEtcdLeaseSlack 是记录级租约在记录到期点之后额外保留的默认安全余量。
// 配合宁晚勿早的不变式：租约只会在记录内容过期之后才把 key 删掉。
const DefaultEtcdLeaseSlack = 10 * time.Second

// minEtcdRecordLeaseTTL 是记录级租约的最小秒数。5s 让兜底删除及时、
// 又不至于每次写入都重建租约；与默认 10s slack 叠加后实际都更长。
// 它只约束"最短时长"，不改变"删除点不早于记录到期点 + slack"这条不变式。
const minEtcdRecordLeaseTTL = 5 * time.Second

// EtcdLeaseMode 是记录级服务端租约的工作模式，由 Options.LeaseTTL 推导。
type EtcdLeaseMode int

const (
	// EtcdLeaseDisabled 不使用服务端租约：记录只能由客户端写的时间戳判过期。
	EtcdLeaseDisabled EtcdLeaseMode = iota
	// EtcdLeaseHeldOnly（默认）：只为仍被持有的记录（LockCount > 0）挂租约。
	// 墓碑与已释放记录不挂租约，由 Sweep 按保留期清理，保住栅栏版本链。
	EtcdLeaseHeldOnly
	// EtcdLeaseAll：给所有带 LeaseExpireTime 的记录挂租约，包括墓碑，
	// 到期由服务端删除。适合不需要保留墓碑、能接受更高 CAS 冲突率的部署。
	EtcdLeaseAll
)

func (m EtcdLeaseMode) String() string {
	switch m {
	case EtcdLeaseDisabled:
		return "disabled"
	case EtcdLeaseHeldOnly:
		return "held-only"
	case EtcdLeaseAll:
		return "all"
	default:
		return fmt.Sprintf("unknown(%d)", int(m))
	}
}

// leasePlan 是一次写入前对 key 的租约安排。
// 两个阶段：prepare 在组装 Txn 之前跑，确认写成功后才把租约登记进映射；
// 写失败时只撤销本次新建的租约，不动既有映射。
//
// 宁晚勿早的不变式：租约的删除点 = 最后一次写入 + TTL ≥ 记录的 LeaseExpireTime + slack
// （TTL 按记录租期长度派生，见 ttlFor）。所以租约删除只会发生在记录自己声明的到期点
// 之后；有效期仍由 LeaseExpireTime 与 GetTime 决定，租约只是服务端兜底，
// 绝不会因为一台机器的壁钟快了就把仍然有效的记录删掉。
type leasePlan struct {
	// putLease 是本次 Put 附着的租约；NoLease 表示普通 Put（同时把 key 从任何旧租约上解绑）。
	putLease clientv3.LeaseID
	// newLease 表示 putLease 是本次新 Grant 的，写失败要 Revoke 回收。
	newLease bool
	// until 是这条租约覆盖到的最晚删除时刻。
	until time.Time
	// revokeIDs 是写成功后可以撤销的旧租约（同 key 的更早绑定）。
	revokeIDs []clientv3.LeaseID
}

type keyLease struct {
	id    clientv3.LeaseID
	until time.Time
}

// etcdLeaseManager 管理记录到 etcd 租约的映射。
//
// 记录级租约按记录内容派生，不由锁语义层下达：写路径里的 LockInformation
// 自带 LeaseExpireTime，管理器据此决定这条记录该活到什么时候。
// 一次写入给记录续上"整租期 + slack"的寿命，续租只会把删除点推得更远；
// 租约不会被缩短到这里算出的 TTL 以下，因此绝不会早于记录的到期点。
type etcdLeaseManager struct {
	client *clientv3.Client
	mode   EtcdLeaseMode
	slack  time.Duration

	mu    sync.Mutex
	byKey map[string]keyLease
}

func newEtcdLeaseManager(client *clientv3.Client, opts *EtcdStorageOptions) *etcdLeaseManager {
	mode := EtcdLeaseDisabled
	slack := DefaultEtcdLeaseSlack
	if opts != nil {
		switch {
		case opts.LeaseTTL < 0:
			mode = EtcdLeaseDisabled
		case opts.LeaseTTL == 0:
			mode = EtcdLeaseHeldOnly
		default:
			mode = EtcdLeaseAll
		}
		if opts.LeaseTTLSlack > 0 {
			slack = opts.LeaseTTLSlack
		}
	}
	if client == nil || !hasLeaseAPI(client) {
		// 没有 Lease 客户端（例如测试里手工拼的 CtxClient）时租约不可用，
		// 宁可退化为"不挂服务端租约"，也不能在写路径上 panic。
		mode = EtcdLeaseDisabled
	}
	return &etcdLeaseManager{client: client, mode: mode, slack: slack, byKey: map[string]keyLease{}}
}

// leaseAPI 返回可用的 Lease 客户端，不可用时返回 nil。
func (m *etcdLeaseManager) leaseAPI() clientv3.Lease {
	if m == nil || m.client == nil || !hasLeaseAPI(m.client) {
		return nil
	}
	return m.client.Lease
}

// hasLeaseAPI 判断客户端是否真的挂了 Lease 接口。
//
// 不能用 client.Lease == nil：clientv3.Lease 是接口，用 go.mod replace 换成本地
// go.etcd.io/etcd/client/v3 时（本工作区正是这样），包的绝对路径不同而方法集相同，
// 接口值比较会得到 false —— 客户端明明有 Lease，却被判成没有，租约静默失效。
// 反射只看方法集，不受包路径影响。
func hasLeaseAPI(client *clientv3.Client) bool {
	if client == nil {
		return false
	}
	field := reflect.ValueOf(client).Elem().FieldByName("Lease")
	if !field.IsValid() {
		return false
	}
	switch field.Kind() {
	case reflect.Interface:
		return !field.IsNil()
	case reflect.Pointer:
		return !field.IsNil()
	default:
		return false
	}
}

func (m *etcdLeaseManager) Mode() EtcdLeaseMode {
	if m == nil {
		return EtcdLeaseDisabled
	}
	return m.mode
}

// Enabled 报告是否会给记录挂服务端租约（held-only 模式下也算启用，只是按持有状态选择性挂载）。
func (m *etcdLeaseManager) Enabled() bool { return m != nil && m.mode != EtcdLeaseDisabled }

func (m *etcdLeaseManager) shouldLease(info *storage.LockInformation) bool {
	if !m.Enabled() || info == nil || info.LeaseExpireTime.IsZero() {
		return false
	}
	if m.mode == EtcdLeaseAll {
		return true
	}
	return info.LockCount > 0
}

// ttlFor 折算这条记录的服务端租约长度（整数秒）。
//
// 规则是"距上一次写入至少再活一个完整租期，外加 slack"：
//
//	TTL = max(记录的剩余租期, 记录的租期长度) + slack
//
// 为什么不能只用"剩余租期"（即 LeaseExpireTime - now）：那样任何一次写入都会把
// 记录的生命周期截到它自己的到期点。到期那一刻，别人的接管写在租约删除之后
// 落库，记录就不存在了——核心走 lockNotExists 把版本号写回 1，fencing 令牌回退；
// 队列元素被认领后若超过一个租期没有重写，记录连同 payload 一起消失。
// 而按"租期长度"派生时，删除点 = 最后一次写入 + 租期 + slack ≥ 记录到期点 + slack，
// 永远晚于记录自己声明的到期点，是宁晚勿早的严格形式。
//
// 取 max 而不是只取租期长度：LockBeginTime 缺失（外部构造的记录）时退化为
// "剩余 + slack"，保证仍然不早于到期点。
func (m *etcdLeaseManager) ttlFor(info *storage.LockInformation, now time.Time) int64 {
	window := info.LeaseExpireTime.Sub(now)
	if !info.LockBeginTime.IsZero() {
		if d := info.LeaseExpireTime.Sub(info.LockBeginTime); d > window {
			window = d
		}
	}
	if window <= 0 {
		return int64(minEtcdRecordLeaseTTL / time.Second)
	}
	window += m.slack
	// 秒级向上取整：取整只能让删除更晚。
	seconds := int64((window + time.Second - 1) / time.Second)
	if seconds < int64(minEtcdRecordLeaseTTL/time.Second) {
		seconds = int64(minEtcdRecordLeaseTTL / time.Second)
	}
	return seconds
}

// prepare 为一次写入安排租约。必须在组装 Txn 之前调用。
// err 非空表示无法使用租约，但写本身不应该因此失败：返回普通 Put 的 plan（NoLease）。
func (m *etcdLeaseManager) prepare(ctx context.Context, key string, info *storage.LockInformation, now time.Time) (*leasePlan, error) {
	plan := &leasePlan{}
	if !m.Enabled() {
		return plan, nil
	}

	if !m.shouldLease(info) {
		// 墓碑/已释放/无到期点：普通 Put 会自然把 key 从旧租约解绑；
		// 写成功后再回收旧租约，避免空租约一直占着集群资源。
		m.mu.Lock()
		if old, ok := m.byKey[key]; ok {
			delete(m.byKey, key)
			plan.revokeIDs = []clientv3.LeaseID{old.id}
		}
		m.mu.Unlock()
		return plan, nil
	}

	// 必须用与写入 LeaseExpireTime 相同的时钟计算剩余量：注入 TimeProvider 的部署里，
	// 核心按那个时间源盖到期点，这里若用本机壁钟，两边差几小时就会算出租约过短，
	// 把仍然有效的记录提前删掉。
	desired := m.ttlFor(info, now)

	m.mu.Lock()
	cached, ok := m.byKey[key]
	m.mu.Unlock()

	// 已有的租约优先复用：只有它剩余的秒数还不够本记录该有的 TTL 时才重建。
	// 复用同一枚租约时 Put 不会改动它，删除点仍是 Grant 时刻 + GrantedTTL，
	// 与"写入时再算一次"的结果一致；重建是 Grant 一枚新租约、把 key 迁过去
	// （迁移在 Put WithLease 里原子完成），旧的写成功后再撤销。
	if ok {
		if remaining := m.remainingTTL(ctx, cached.id); remaining >= desired {
			plan.putLease = cached.id
			plan.until = now.Add(time.Duration(remaining) * time.Second)
			m.mu.Lock()
			m.byKey[key] = keyLease{id: cached.id, until: plan.until}
			m.mu.Unlock()
			return plan, nil
		}
		// 剩余不够（续租把记录推得更远，或租约已在服务端消失）：重建。
		// 若租约已消失，key 通常也一并消失了；这时 Put 会在 Txn 里失败，
		// 由上层拿到 ErrVersionMiss 重试。
		revoked := cached.id
		m.mu.Lock()
		delete(m.byKey, key)
		m.mu.Unlock()
		plan.revokeIDs = append(plan.revokeIDs, revoked)
	}

	lease, err := m.leaseAPI().Grant(ctx, desired)
	if err != nil || lease == nil {
		if err == nil {
			err = ErrEtcdLeaseUnavailable
		}
		// 没有租约也要把写完成：记录的有效性仍由 LeaseExpireTime 决定，
		// 这里放弃的只是服务端兜底删除。把错误交回调用方记录，便于观测。
		return plan, err
	}
	plan.putLease = lease.ID
	plan.newLease = true
	plan.until = now.Add(time.Duration(desired) * time.Second)
	return plan, nil
}

// remainingTTL 查询一枚租约还剩多少秒（-1 表示不存在或查询失败）。
// 只做覆盖判断，不用它算时间：etcd 的 TimeToLive 没有集群时钟，
// 剩余秒数本身是服务端自己数的，不受本机/注入时钟影响。
func (m *etcdLeaseManager) remainingTTL(ctx context.Context, id clientv3.LeaseID) int64 {
	if id == clientv3.NoLease {
		return -1
	}
	resp, err := m.leaseAPI().TimeToLive(ctx, id)
	if err != nil || resp == nil {
		return -1
	}
	return resp.TTL
}

// abandon 在写失败（CAS 未命中或出错）时回收本次新建的租约。
// 已经被 Txn 接受并挂上 key 的租约不会被撤销：只有 Txn 成功才会调用 into，失败时 key 没被新租约覆盖。
func (m *etcdLeaseManager) abandon(plan *leasePlan) {
	if m == nil || plan == nil || !plan.newLease || plan.putLease == clientv3.NoLease {
		return
	}
	_, _ = m.leaseAPI().Revoke(context.Background(), plan.putLease)
}

// into 在写成功后登记租约，并回收不再需要的旧租约。
// 先登记再 Revoke：撤销旧租约时 key 已经挂在新租约上（Put WithLease 原子迁移），不会被误删。
// 登记失败（info 不带到期点）时同样回收旧租约，避免空租约续命。
func (m *etcdLeaseManager) into(key string, plan *leasePlan, info *storage.LockInformation) {
	if m == nil || plan == nil {
		return
	}
	if plan.putLease != clientv3.NoLease && (info == nil || !info.LeaseExpireTime.IsZero()) {
		m.mu.Lock()
		m.byKey[key] = keyLease{id: plan.putLease, until: plan.until}
		m.mu.Unlock()
	}
	for _, id := range plan.revokeIDs {
		if id != clientv3.NoLease {
			_, _ = m.leaseAPI().Revoke(context.Background(), id)
		}
	}
}

// forDelete 在删除成功后撤销 key 的租约绑定。
// 删除已经让 key 消失，空租约留着只会白占资源；撤销失败也无害（到期自然回收）。
func (m *etcdLeaseManager) forDelete(key string) {
	if m == nil || !m.Enabled() {
		return
	}
	m.mu.Lock()
	old, ok := m.byKey[key]
	delete(m.byKey, key)
	m.mu.Unlock()
	if ok {
		_, _ = m.leaseAPI().Revoke(context.Background(), old.id)
	}
}

// forget 在关闭时撤销本进程持有的全部记录级租约与时钟租约。
func (m *etcdLeaseManager) forget() {
	if m == nil {
		return
	}
	m.mu.Lock()
	ids := make([]clientv3.LeaseID, 0, len(m.byKey))
	for _, k := range m.byKey {
		ids = append(ids, k.id)
	}
	m.byKey = map[string]keyLease{}
	m.mu.Unlock()
	for _, id := range ids {
		_, _ = m.leaseAPI().Revoke(context.Background(), id)
	}
}
