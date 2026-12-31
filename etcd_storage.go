package etcd_storage

import (
	"context"
	"encoding/json"
	"fmt"
	go_iterator "github.com/golang-infrastructure/go-iterator"
	"github.com/storage-lock/go-storage"
	storage_lock "github.com/storage-lock/go-storage-lock"
	clientv3 "go.etcd.io/etcd/client/v3"
	"strconv"
	"strings"
	"time"
)

// ------------------------------------------------ ---------------------------------------------------------------------

// EtcdStorage 基于 etcd 的存储引擎实现
//
// etcd 是分布式共识 KV 存储，原生支持 CAS（Txn API 的 Compare+Op），
// 是分布式锁最自然的存储后端之一。CAS 由 etcd 服务端 Raft 共识保证原子性，
// 无需 Lua 脚本或进程内互斥锁。
type EtcdStorage struct {
	options *EtcdStorageOptions
	client  *clientv3.Client
	lease   *etcdLeaseManager
}

var _ storage.Storage = &EtcdStorage{}
var _ storage.HealthCheckable = &EtcdStorage{}

// NewEtcdStorage 创建一个基于 etcd 的存储引擎
func NewEtcdStorage(ctx context.Context, options *EtcdStorageOptions) (*EtcdStorage, error) {

	if err := options.Check(); err != nil {
		return nil, err
	}

	s := &EtcdStorage{
		options: options,
	}

	err := s.Init(ctx)
	if err != nil {
		return nil, err
	}

	return s, nil
}

const EtcdStorageName = "etcd-storage"

// etcdBeforeNotify 在向监听方发送前调用，默认空操作，测试用来卡住发送。
var etcdBeforeNotify = func(context.Context) {}

func (x *EtcdStorage) GetName() string {
	return EtcdStorageName
}

// Capabilities 声明 etcd 存储支持的能力
// etcd 通过 Txn API（CreateRevision / ModRevision 比较）提供原生 CAS，
// 通过 Delete 的 revision 条件提供原子条件删除，且原生支持 Watch。
//
// ReliableTime 的口径要说清楚：etcd 没有服务端时间 API，GetTime 默认返回本机时间。
// 声明它是因为 etcd 生产集群普遍有 NTP 同步、同机房部署下本机时钟即足够可靠；
// 时钟未对齐的部署必须通过 EtcdStorageOptions.SetTimeProvider 注入外部时间源。
// CAS 本身完全不依赖这个时间（revision 是服务端单调分配的），
// 所以时间偏差只影响租约过期判断的精度，不影响互斥性。
func (x *EtcdStorage) Capabilities() []storage.StorageCapability {
	return []storage.StorageCapability{
		storage.CapabilityCAS,
		storage.CapabilityReliableTime,
		storage.CapabilityAtomicDelete,
		storage.CapabilityWatch,
		storage.CapabilityAtomicBatch,
	}
}

func (x *EtcdStorage) Init(ctx context.Context) error {
	client, err := x.options.ConnectionManager.Take(ctx)
	if err != nil {
		return err
	}
	x.client = client
	x.lease = newEtcdLeaseManager(client, x.options)
	return nil
}

// BindRecordLease 声明本存储会在写路径上按记录租期给 key 挂 etcd 服务端租约。
// 租约模式由 EtcdStorageOptions.LeaseTTL 控制；关闭时返回 false，
// 让上层文档把"过期只能靠客户端时间戳"如实标成已知限制。
func (x *EtcdStorage) BindRecordLease() bool {
	return x.lease.Enabled()
}

// LeaseMode 返回记录级服务端租约的当前模式（disabled / held-only / all）。
func (x *EtcdStorage) LeaseMode() EtcdLeaseMode {
	return x.lease.Mode()
}

// lockKey 返回 etcd 中存储锁信息的 key
func (x *EtcdStorage) lockKey(lockId string) string {
	return fmt.Sprintf("%s/lock/%s", x.options.KeyPrefix, lockId)
}

// lockPrefix 返回锁 key 的前缀，用于 List 扫描
func (x *EtcdStorage) lockPrefix() string {
	return fmt.Sprintf("%s/lock/", x.options.KeyPrefix)
}

// etcdLockValue 存储在 etcd value 中的结构
type etcdLockValue struct {
	Version string `json:"version"`
	Json    string `json:"json"`
}

// CreateWithVersion 原子创建锁记录
// etcd Txn API：如果 key 不存在（CreateRevision==0）则 Put，否则返回 VersionMiss
func (x *EtcdStorage) CreateWithVersion(ctx context.Context, lockId string, version storage.Version, lockInformation *storage.LockInformation) error {
	key := x.lockKey(lockId)
	value := &etcdLockValue{
		Version: strconv.FormatUint(uint64(version), 10),
		Json:    lockInformation.ToJsonString(),
	}
	// etcdLockValue 只含字符串，序列化不会失败。
	valueBytes, _ := json.Marshal(value)

	// 租约在 Txn 之前安排好：Put 附着租约是同一次 Txn 里的原子动作，
	// 记录从创建那一刻起就挂在服务端计时器上。
	plan, _ := x.lease.prepare(ctx, key, lockInformation, x.recordNow(ctx))
	// 租约挂不上（如 etcd 拒绝 Grant）不影响这次写入：记录本身仍按 LeaseExpireTime 生效，
	// 失去的只是服务端兜底删除。写入成功不因租约错误而回报失败。

	// Txn: 如果 key 的 CreateRevision == 0（不存在），则 Put
	txn := x.client.Txn(ctx).
		If(clientv3.Compare(clientv3.CreateRevision(key), "=", 0)).
		Then(clientv3.OpPut(key, string(valueBytes), x.putOpts(plan)...)).
		Else()

	resp, err := txn.Commit()
	if err != nil {
		x.lease.abandon(plan)
		return err
	}
	if !resp.Succeeded {
		x.lease.abandon(plan)
		return storage_lock.ErrVersionMiss
	}
	// 摘掉租约不影响记录内容：挂载失败只是失去服务端兜底删除，
	// 记录的有效性判定仍由 LeaseExpireTime 与 GetTime 决定。
	x.lease.into(key, plan, lockInformation)
	return nil
}

// recordNow 返回与 GetTime 同源的时间，供租约派生使用；失败退回本机时间。
// 租约只能在记录"按这枚时钟已过期"之后才删除，两处必须共用同一枚时钟。
func (x *EtcdStorage) recordNow(ctx context.Context) time.Time {
	if now, err := x.GetTime(ctx); err == nil {
		return now
	}
	return time.Now()
}

// putOpts 把租约计划翻译成 Put 的选项。没有租约时是普通 Put：
// 普通 Put 会让 key 从它原先所在的租约上解绑，语义上等价于"清掉原来的兜底租约"。
func (x *EtcdStorage) putOpts(plan *leasePlan) []clientv3.OpOption {
	if plan == nil || plan.putLease == clientv3.NoLease {
		return nil
	}
	return []clientv3.OpOption{clientv3.WithLease(plan.putLease)}
}

// UpdateWithVersion 原子更新锁记录
// etcd Txn API：如果当前 value 中的 version 匹配，则 Put 新值
func (x *EtcdStorage) UpdateWithVersion(ctx context.Context, lockId string, exceptedVersion, newVersion storage.Version, lockInformation *storage.LockInformation) error {
	key := x.lockKey(lockId)

	// 先读取当前值获取 version
	getResp, err := x.client.Get(ctx, key)
	if err != nil {
		return err
	}
	// 注意：key 不存在时映射为 ErrVersionMiss 而不是 ErrLockNotFound——core 的
	// lockExpired/rlockReclaim 等抢占路径只把 ErrVersionMiss 当作"CAS 失败，可重试"，
	// 其它错误会被当作硬错误直接返回。若真正的持有者恰好在这中间 DeleteWithVersion
	// 真删了记录（与本次抢占竞态），"记录不存在"和"版本不匹配"对调用方而言是同一件事，
	// 期望的前提已经不成立，应该重试而不是硬失败。
	if len(getResp.Kvs) == 0 {
		return storage_lock.ErrVersionMiss
	}

	// 解析当前版本号
	currentValue := &etcdLockValue{}
	if err := json.Unmarshal(getResp.Kvs[0].Value, currentValue); err != nil {
		return err
	}
	currentVersion, err := strconv.ParseUint(currentValue.Version, 10, 64)
	if err != nil {
		return err
	}
	if storage.Version(currentVersion) != exceptedVersion {
		return storage_lock.ErrVersionMiss
	}

	// 构建新值
	newValue := &etcdLockValue{
		Version: strconv.FormatUint(uint64(newVersion), 10),
		Json:    lockInformation.ToJsonString(),
	}
	// etcdLockValue 只含字符串，序列化不会失败。
	newValueBytes, _ := json.Marshal(newValue)

	// 租约按"本次要落盘的记录内容"派生。续租时记录的 LeaseExpireTime 会被推后，
	// 这里会把租约续满到新的到期点。
	plan, _ := x.lease.prepare(ctx, key, lockInformation, x.recordNow(ctx))
	// 租约挂不上（如 etcd 拒绝 Grant）不影响这次写入：记录本身仍按 LeaseExpireTime 生效，
	// 失去的只是服务端兜底删除。写入成功不因租约错误而回报失败。

	// Txn: 如果 value 中的 version 仍为 exceptedVersion，则 Put
	// 使用 ModRevision 作为乐观锁保护并发更新
	txn := x.client.Txn(ctx).
		If(clientv3.Compare(clientv3.ModRevision(key), "=", getResp.Kvs[0].ModRevision)).
		Then(clientv3.OpPut(key, string(newValueBytes), x.putOpts(plan)...)).
		Else()

	resp, err := txn.Commit()
	if err != nil {
		x.lease.abandon(plan)
		return err
	}
	if !resp.Succeeded {
		x.lease.abandon(plan)
		return storage_lock.ErrVersionMiss
	}
	// 摘掉租约不影响记录内容：挂载失败只是失去服务端兜底删除，
	// 记录的有效性判定仍由 LeaseExpireTime 与 GetTime 决定。
	x.lease.into(key, plan, lockInformation)
	return nil
}

// DeleteWithVersion 原子删除锁记录
// etcd Txn API：如果当前 value 中的 version 匹配，则 Delete
func (x *EtcdStorage) DeleteWithVersion(ctx context.Context, lockId string, exceptedVersion storage.Version, lockInformation *storage.LockInformation) error {
	key := x.lockKey(lockId)

	// 先读取当前值
	getResp, err := x.client.Get(ctx, key)
	if err != nil {
		return err
	}
	if len(getResp.Kvs) == 0 {
		return storage_lock.ErrVersionMiss
	}

	// 解析当前版本号
	currentValue := &etcdLockValue{}
	if err := json.Unmarshal(getResp.Kvs[0].Value, currentValue); err != nil {
		return err
	}
	currentVersion, err := strconv.ParseUint(currentValue.Version, 10, 64)
	if err != nil {
		return err
	}
	if storage.Version(currentVersion) != exceptedVersion {
		return storage_lock.ErrVersionMiss
	}

	// Txn: 如果 ModRevision 未变（没人并发修改），则 Delete
	txn := x.client.Txn(ctx).
		If(clientv3.Compare(clientv3.ModRevision(key), "=", getResp.Kvs[0].ModRevision)).
		Then(clientv3.OpDelete(key)).
		Else()

	resp, err := txn.Commit()
	if err != nil {
		return err
	}
	if !resp.Succeeded {
		return storage_lock.ErrVersionMiss
	}
	// 记录已经删除，撤销它对应的租约；失败只影响资源回收，不影响语义。
	x.lease.forDelete(key)
	return nil
}

// Get 获取锁信息
func (x *EtcdStorage) Get(ctx context.Context, lockId string) (string, error) {
	key := x.lockKey(lockId)
	resp, err := x.client.Get(ctx, key)
	if err != nil {
		return "", err
	}
	if len(resp.Kvs) == 0 {
		return "", storage_lock.ErrLockNotFound
	}

	value := &etcdLockValue{}
	if err := json.Unmarshal(resp.Kvs[0].Value, value); err != nil {
		return "", err
	}
	return value.Json, nil
}

// GetTime 获取当前时间。
//
// etcd 的公开 API 没有服务端时间接口（LeaseTimeToLive 响应不含集群时钟，
// 只能由 GrantedTTL 与剩余 TTL 反推出一个误差约 1s 的估计，实测偏差可达 1s，
// 不适合作为锁边界判断的时钟源）。租约边界因此仍由这里的时间决定：
// etcd 集群自身通常有 NTP 同步，默认返回本机时间；跨地域/未对齐时钟的部署下，
// 应通过 EtcdStorageOptions.SetTimeProvider 注入外部时间源（如 NTP）。
//
// 服务端租约（LeaseTTL）不与本时钟冲突：租约的到期点按同一枚时钟派生，
// 它的作用是让"持有者崩溃且无人续租"的记录由 etcd 自己清掉，
// 其它参与者不必再依赖自己的壁钟去判断这条记录是否失效。
func (x *EtcdStorage) GetTime(ctx context.Context) (time.Time, error) {
	if x.options != nil && x.options.TimeProvider != nil {
		return x.options.TimeProvider.GetTime(ctx)
	}
	return time.Now(), nil
}

// Close 关闭存储引擎
// 连接由 ConnectionManager 管理，Storage 只清空引用
func (x *EtcdStorage) Close(ctx context.Context) error {
	// 撤销本进程持有的记录级租约：进程退出后没人续保，留着只会是孤儿租约。
	// 撤销失败无害（TTL 到点由 etcd 自行回收），不影响 Close 的语义。
	if x.lease != nil {
		x.lease.forget()
	}
	x.client = nil
	return nil
}

// List 列出当前所有的锁信息
// 使用 etcd 的前缀查询功能
func (x *EtcdStorage) List(ctx context.Context) (go_iterator.Iterator[*storage.LockInformation], error) {
	prefix := x.lockPrefix()
	resp, err := x.client.Get(ctx, prefix, clientv3.WithPrefix())
	if err != nil {
		return nil, err
	}

	slice := make([]*storage.LockInformation, 0, len(resp.Kvs))
	for _, kv := range resp.Kvs {
		// 跳过非 lock key（可能存在前缀冲突的其它 key）
		key := string(kv.Key)
		// key 格式: <prefix>/lock/<lockId>
		if !strings.Contains(key, "/lock/") {
			continue
		}

		value := &etcdLockValue{}
		if err := json.Unmarshal(kv.Value, value); err != nil {
			continue
		}

		info := &storage.LockInformation{}
		if err := json.Unmarshal([]byte(value.Json), info); err != nil {
			continue
		}
		slice = append(slice, info)
	}
	return go_iterator.FromSlice(slice), nil
}

// Watch 监听指定锁的状态变更。
func (x *EtcdStorage) Watch(ctx context.Context, lockId string) (<-chan *storage.LockInformation, error) {
	key := x.lockKey(lockId)
	ch := make(chan *storage.LockInformation)

	go func() {
		defer close(ch)
		watchChan := x.client.Watch(ctx, key)

		for {
			select {
			case <-ctx.Done():
				return
			case resp, ok := <-watchChan:
				if !ok {
					return
				}
				for _, event := range resp.Events {
					if event == nil || event.Kv == nil {
						continue
					}
					value := &etcdLockValue{}
					if err := json.Unmarshal(event.Kv.Value, value); err != nil {
						continue
					}
					info := &storage.LockInformation{}
					if err := json.Unmarshal([]byte(value.Json), info); err != nil {
						continue
					}
					notifyDone := make(chan struct{})
					go func() {
						defer close(notifyDone)
						etcdBeforeNotify(ctx)
					}()
					select {
					case <-ctx.Done():
						return
					case <-notifyDone:
					}
					select {
					case <-ctx.Done():
						return
					case ch <- info:
					}
				}
			}
		}
	}()

	return ch, nil
}

// ------------------------------------------------ ---------------------------------------------------------------------

// CompareAndSwapBatch 把多个 key 的条件写放进同一个 etcd Txn。
//
// etcd Txn 的语义正好是"全部 Compare 成立才执行 Then 里的全部 Op，否则一条都不执行"，
// 因此不需要进程内加锁：多 key 的全有全无由 Raft 共识保证。
//
// 实现要点：
//   - ExpectedVersion == 0 用 CreateRevision==0 比较（"必须不存在"）；非 0 先 Get 读
//     当前记录，再用 ModRevision 比较。这里不能用 key 的 Version 字段做 Compare 目标，
//     因为 etcd 的 Version 是 key 自身的修改次数，与 LockInformation.Version 无关。
//   - 只读一次：每个 op 在组装 Txn 前做一次 Get，读到的 ModRevision 就是 Then 的条件。
//     两者之间若有并发修改，Commit 会失败（Succeeded=false），不会被误写成成功。
//   - Txn 失败时无法直接得知是哪个 op 冲突，按 CASOp 约定复查后返回 ErrVersionMiss /
//     ErrLockAlreadyExists —— 上层只关心"整批没生效、可重试"。
//   - 参数非法时在任何存储访问之前返回，保证一个 key 都不写。
func (x *EtcdStorage) CompareAndSwapBatch(ctx context.Context, ops []storage.CASOp) error {
	if len(ops) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(ops))
	for _, op := range ops {
		if op.LockID == "" || op.Information == nil || op.NewVersion == 0 {
			return storage_lock.ErrInvalidOptions
		}
		if _, dup := seen[op.LockID]; dup {
			return storage_lock.ErrInvalidOptions
		}
		seen[op.LockID] = struct{}{}
	}

	// 逐 key 取当前 ModRevision / 确认是否存在。任一步失败都不进入 Txn。
	type keyState struct {
		key string
		rev int64 // 0 表示 key 不存在
		cas storage.CASOp
	}
	states := make([]keyState, 0, len(ops))
	for _, op := range ops {
		key := x.lockKey(op.LockID)
		state := keyState{key: key, cas: op}
		expectedNotExist := op.ExpectedVersion == 0
		if expectedNotExist {
			// 不存在的前提由 CreateRevision==0 直接表达，无需读取。
			states = append(states, state)
			continue
		}
		resp, err := x.client.Get(ctx, x.lockKey(op.LockID))
		if err != nil {
			return err
		}
		if len(resp.Kvs) == 0 {
			return storage_lock.ErrVersionMiss
		}
		current := &etcdLockValue{}
		if err := json.Unmarshal(resp.Kvs[0].Value, current); err != nil {
			return err
		}
		currentVersion, err := strconv.ParseUint(current.Version, 10, 64)
		if err != nil {
			return err
		}
		if storage.Version(currentVersion) != op.ExpectedVersion {
			return storage_lock.ErrVersionMiss
		}
		if resp.Kvs[0].ModRevision == 0 {
			// ModRevision 为 0 的 key 在 etcd 里只可能是"不存在"，防御性处理。
			return storage_lock.ErrVersionMiss
		}
		state.rev = resp.Kvs[0].ModRevision
		states = append(states, state)
	}

	cmps := make([]clientv3.Cmp, 0, len(states))
	thens := make([]clientv3.Op, 0, len(states))
	plans := make(map[string]*leasePlan, len(states))
	recordNow := x.recordNow(ctx)
	for _, state := range states {
		if state.cas.ExpectedVersion == 0 {
			cmps = append(cmps, clientv3.Compare(clientv3.CreateRevision(state.key), "=", 0))
		} else {
			cmps = append(cmps, clientv3.Compare(clientv3.ModRevision(state.key), "=", state.rev))
		}
		newValue := &etcdLockValue{
			Version: strconv.FormatUint(uint64(state.cas.NewVersion), 10),
			Json:    state.cas.Information.ToJsonString(),
		}
		// etcdLockValue 只含字符串，序列化不会失败。
		valueBytes, _ := json.Marshal(newValue)
		// 整批是同一个 Txn，租约必须在提交前全部安排好：任一 op 的写入都会带着
		// 它自己的租约，和单 key 路径一样按记录内容派生。
		plan, _ := x.lease.prepare(ctx, state.key, state.cas.Information, recordNow)
		plans[state.key] = plan
		thens = append(thens, clientv3.OpPut(state.key, string(valueBytes), x.putOpts(plan)...))
	}

	resp, err := x.client.Txn(ctx).If(cmps...).Then(thens...).Else().Commit()
	if err != nil {
		for _, plan := range plans {
			x.lease.abandon(plan)
		}
		return err
	}
	if !resp.Succeeded {
		for _, plan := range plans {
			x.lease.abandon(plan)
		}
		// 任一 key 的前提在 Commit 时刻不再成立。区分"已存在"与"版本不匹配"需要逐 key
		// 复查，但契约只要求"整批没生效、错误可用来重试"，统一返回 ErrVersionMiss；
		// 若批次里有 ExpectedVersion==0 的 op 且冲突，则语义上更接近 ErrLockAlreadyExists，
		// 这里沿用 memory 实现的判定：先看是否存在创建冲突。
		return x.batchConflict(ctx, ops)
	}
	for _, state := range states {
		x.lease.into(state.key, plans[state.key], state.cas.Information)
	}
	// 与单 key 路径一致：批次已经提交成功，挂租约失败只影响服务端兜底删除，
	// 不影响记录内容与锁语义，因此不把租约错误当作写入失败返回。
	return nil
}

// batchConflict 在 Txn 失败后复查每个"必须不存在"的 key，判断冲突类型。
// 只要有一个 ExpectedVersion==0 的 key 现在存在，就是 ErrLockAlreadyExists；
// 否则是版本不匹配 ErrVersionMiss。复查本身不需要原子性：批次已经确定没有生效。
func (x *EtcdStorage) batchConflict(ctx context.Context, ops []storage.CASOp) error {
	for _, op := range ops {
		if op.ExpectedVersion != 0 {
			continue
		}
		resp, err := x.client.Get(ctx, x.lockKey(op.LockID))
		if err != nil {
			return err
		}
		if len(resp.Kvs) > 0 {
			return storage_lock.ErrLockAlreadyExists
		}
	}
	return storage_lock.ErrVersionMiss
}

// ------------------------------------------------ ---------------------------------------------------------------------

// Health 实现 storage.HealthCheckable：对锁 key 前缀做一次只取计数的 Range 请求，
// 验证 etcd 客户端与集群可达（读请求可被任意成员线性一致地应答）。
func (x *EtcdStorage) Health(ctx context.Context) error {
	if x.client == nil {
		return fmt.Errorf("etcd storage not initialized (client is nil), check Init")
	}
	_, err := x.client.Get(ctx, x.lockPrefix(), clientv3.WithCountOnly(), clientv3.WithLimit(1))
	return err
}
