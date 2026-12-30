package client

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/oekit/concurrency/singleflight"
	"github.com/oekit/logx"
	"github.com/oekit/nns/metadata"
	"github.com/oekit/pkg/contextx"
	pkgerrors "github.com/oekit/pkg/errors"
	"github.com/oekit/registry"
)

var nnsLog = logx.Delegating("nns")

// ErrServiceNameRequired 在显式指定服务名的注册/注销入口（RegisterAs /
// DeregisterAs）拿到空服务名时返回。
var ErrServiceNameRequired = errors.New("nns: service name required")

// ErrClientClosed 在 ServiceClient.Close() 之后调用订阅类方法时返回。
// Close 是终结操作（v0.28.0 起），复用需重新 New。
var ErrClientClosed = errors.New("nns: client closed")

// ServiceClient NNS 服务核心客户端，管理服务发现、配置、实例缓存和订阅。
//
// 依赖 registry 包定义的 4 个接口（Registrar/Discoverer/Subscriber/ConfigStore），
// 不直接耦合任何具体注册中心 SDK：provider 经 With* 选项注入，未注入即
// 降级态（mock/静态实例/缓存兜底）；Nacos 默认构造由 nns 根门面承担。
type ServiceClient struct {
	mu sync.RWMutex

	localService *metadata.ServiceBasic

	// 抽象接口依赖（provider 无关）
	registrar   registry.Registrar
	discoverer  registry.Discoverer
	subscriber  registry.Subscriber
	configStore registry.ConfigStore

	depService map[string]*metadata.ServiceBasic

	// 已监听的服务集合（WatchService 去重）
	watchedServices map[string]bool
	// watching 记录**正在向 provider 注册**配置监听的服务（#170）。
	//
	// WatchService 的去重标记同步置位，真正的 configStore.ListenConfig 在
	// async.GoSafe 里异步落地——标记在位 ≠ 监听已落地。UnwatchService /
	// Close 若不等落地就 StopListenConfig，取消先于注册落地（dataId 粒度
	// 取消对未注册监听是 no-op），监听随后落地成**孤儿**：再次 Unwatch 因
	// 标记已摘而 no-op、Close 的取消清单来自快照同样不含它——SDK 监听与
	// goroutine 只能活到进程退出，配置热更回调持续触发（退订语义失效）。
	// 与订阅侧 subscribing/unsubscribing（#147/#173）同一套在途交接语义：
	// done 关闭即该次注册已出结果（成功或失败），等待者据此重新决策。
	watching map[string]*subscribeCall
	// unwatching 记录**正在注销**配置监听的服务（#170）。与 unsubscribing
	// 同构：并发 UnwatchService 去重到单个 provider 调用；WatchService 的
	// 同步登记段见到本标记时等待退订出结果再登记——否则本方 ListenConfig
	// 落地后可能被在途退订按 dataId 一并拆除，而本地标记已置位 ⇒ 永不重
	// 注册 ⇒ 配置热更静默失联。
	unwatching map[string]*subscribeCall
	// 配置变更回调（endpoint factory 注册 balancer 重置）。
	// 存指针包装条目（ConfigChangeHandle）：Go 函数值不可比较，指针可按
	// 身份摘除——OffConfigChange 按注册句柄精确注销单个回调，
	// 与 instanceCallbacks 的指针包装口径一致。
	configChangeCallbacks []*ConfigChangeHandle

	// configGroup 是配置读取的分组（provider 无关的字符串，
	// 由门面从 provider 配置翻译注入，见 WithConfigGroup）
	configGroup string
	// selfServiceName 是本服务名，由 LocalServiceInit 记录，
	// Register/Deregister 用它构造自身实例（c.mu 保护）
	selfServiceName string

	// registeredInstances 缓存本 client 成功注册的实例身份（#75），
	// 键为 (服务名, 端口)。Deregister/DeregisterAs 优先用注册时的快照构造
	// 注销实例——注册与注销之间 GetPodIP 结果变化（网卡枚举顺序/POD_IP
	// 变更）、或调用方注销时漏传 WithGroup/WithCluster，都会让「现算的身份」
	// 与注册中心里的实例对不上，注销静默失效、实例残留（c.mu 保护）。
	registeredInstances map[instanceKey]registry.Instance

	// 服务实例变更回调：存指针包装（Go 函数不可比较，指针可按身份删除），
	// 并发订阅同一服务时单方失败只回滚自身、不抹掉他方已注册的回调。
	// 切片一经发布不再原地改写（copy-on-write，#165）：追加/回滚都发布
	// 全新切片，推送扇出（newDispatch）在锁外遍历旧快照无数据竞争。
	instanceCallbacks map[string][]*instanceCallback
	// 已**成功**向 provider 注册 SDK 监听的服务集合（SubscribeService 去重，
	// 避免 N 次订阅 → 每次推送触发 N² 次回调）
	subscribedServices map[string]bool
	// subscribing 记录**正在注册** SDK 监听的服务。
	//
	// subscribedServices 只在注册**成功后**置位；注册期间用这个独立的
	// 「注册中」状态把两者分开。否则后到的并发订阅方会看到
	// subscribedServices 已置位 ⇒ 走去重路径直接返回 success；可前一个的
	// 注册随后**失败**并回滚 ⇒ 后一个以为订阅成功、实际没人注册监听 ⇒
	// 它的回调永远不会再被触发（永久失联）。
	//
	// 后到者改为等待在途注册的结果：成功则复用，失败则由它接手重试。
	subscribing map[string]*subscribeCall
	// unsubscribing 记录**正在注销** SDK 监听的服务（#147）。
	//
	// UnsubscribeService 删本地标记与 provider 侧退订不是原子的：若并发
	// SubscribeService 在「本地已清、provider.Unsubscribe 还在途」的窗口里
	// 完成新订阅，这次退订会把新监听一并拆除，而本地已标记为已订阅 ⇒
	// 永不重注册 ⇒ 实例变更推送全部丢失（服务路由静默僵死）。退订期间
	// ensureSubscribe 见到本标记时像对待在途注册一样等待其结束，窗口闭合。
	// 与 subscribing 复用同一结构（done 关闭即退订已出结果）。
	unsubscribing map[string]*subscribeCall
	callbackMu    sync.RWMutex

	// 生命周期：closed 是 atomic（#96——Close 持 c.mu 写、SubscribeService
	// 持 callbackMu 读，两把锁无 happens-before 边，bool 有数据竞争），
	// closeOnce 保证 Close 幂等。默认路径 SDK 客户端的所有权在 nns 门面
	// （门面创建、门面关闭），client 只清理自身监听状态
	closed    atomic.Bool
	closeOnce sync.Once
	// closeErr（家族范本 middleware BufferedSink#209 形态）：首次 Close 的
	// 错误终态——错误不只活在首调用栈上，后续（含并发）调用回读同一终态。
	// 写入只在 closeOnce.Do 内，sync.Once 保证写入与后续回读 happens-before。
	closeErr error

	// 本地实例缓存 - 解决网络不通时的容错
	instanceCache   map[string][]registry.Instance
	cacheMu         sync.RWMutex
	cacheExpiry     time.Duration
	cacheLastUpdate map[string]time.Time

	// singleflight 防止缓存击穿：并发请求只触发一次 Discover
	discoverSfg singleflight.Flight[[]registry.Instance]

	// 静态服务地址 - 本地开发或特殊场景直接配置
	staticInstances map[string][]registry.Instance
	// fallbackOnly 标记哪些服务的静态实例是「兜底」语义（WithStaticFallback），
	// 而非「短路」语义——见 WithStaticFallback 的说明
	fallbackOnly map[string]bool
	// fallbackOrder 全局降级序：静态实例与注册中心谁优先
	// （缺省 FallbackStaticFirst，见 WithFallbackOrder）
	fallbackOrder FallbackOrder

	// Mock 模式 - 本地开发不依赖 Nacos
	mockMode bool
	// 本地服务配置 - 不从 Nacos 获取
	localServiceConfig map[string]*metadata.ServiceBasic
}

// ClientOption ServiceClient 的配置选项函数类型。
type ClientOption func(*ServiceClient)

// WithCacheExpiry 设置实例缓存的过期时间。
//
// d <= 0（含零值缺省）时回退 defaultCacheExpiry（30s，与门面 nns.New 同缺省）：
// 零值不表示「禁用过期检查」——容错层没有「永不过期」语义，注册中心故障时
// 的新鲜缓存兜底（Discover 链第 3 级）依赖正常的过期判定（nns#94）。
func WithCacheExpiry(d time.Duration) ClientOption {
	return func(c *ServiceClient) { c.cacheExpiry = d }
}

// WithMockMode 设置是否启用 Mock 模式，Mock 模式下不连接 Nacos。
func WithMockMode(enabled bool) ClientOption {
	return func(c *ServiceClient) { c.mockMode = enabled }
}

// WithStaticInstances 配置指定服务的静态实例列表，用于本地开发或特殊场景。
//
// 默认是**短路**语义：配了该服务的静态实例后，GetInstances 直接返回它们，
// 不再查询注册中心。需要「注册中心优先、静态地址兜底」的生产形态请用
// WithStaticFallback（或全局 WithFallbackOrder(FallbackRegistryFirst)）。
//
// 同一服务上与 WithStaticFallback 重复配置时以最后一次调用为准——本选项把
// 该服务恢复为短路语义。
//
// 权重与注册侧同口径：Weight<=0（漏配或显式 0）回填默认权重 10，
// 显式正权重原样保留——见 normalizeStaticInstances。
//
// 同 addr（IP:Port）的重复条目按首次出现保留一条、保序（#433：与动态发布点
// publishSnapshot 同口径，见 normalizeStaticInstances）——httpx 等加权消费面
// 不会对同 addr 双倍计权。
func WithStaticInstances(serviceName string, instances []registry.Instance) ClientOption {
	return func(c *ServiceClient) {
		// 与运行期写入口共用锁内实现（#143）：归一化 + 清兜底标记 +
		// 发布全新切片（#149 读路径直接引用已发布快照）。构造期单线程，
		// 加锁仅为复用同一实现。
		c.mu.Lock()
		defer c.mu.Unlock()
		c.setStaticLocked(serviceName, instances, false, fallbackClear)
	}
}

// WithLocalServiceConfig 配置本地服务配置（不从 Nacos 获取）
// 用于本地开发或测试环境，直接指定服务的超时、重试等配置
func WithLocalServiceConfig(serviceName string, basic *metadata.ServiceBasic) ClientOption {
	return func(c *ServiceClient) {
		if c.localServiceConfig == nil {
			c.localServiceConfig = make(map[string]*metadata.ServiceBasic)
		}
		// 构造期深拷贝：调用方后续修改入参（含 TimeoutRetryCfg 等嵌套
		// 可变字段）不得写穿内部配置表。
		c.localServiceConfig[serviceName] = cloneServiceBasic(basic)
	}
}

// WithRegistrar 注入自定义的服务注册器（用于测试或替换 provider）。
func WithRegistrar(r registry.Registrar) ClientOption {
	return func(c *ServiceClient) { c.registrar = r }
}

// WithDiscoverer 注入自定义的服务发现器（用于测试或替换 provider）。
func WithDiscoverer(d registry.Discoverer) ClientOption {
	return func(c *ServiceClient) { c.discoverer = d }
}

// WithSubscriber 注入自定义的服务订阅器（用于测试或替换 provider）。
func WithSubscriber(s registry.Subscriber) ClientOption {
	return func(c *ServiceClient) { c.subscriber = s }
}

// WithConfigStore 注入自定义的配置存储（用于测试或替换 provider）。
func WithConfigStore(s registry.ConfigStore) ClientOption {
	return func(c *ServiceClient) { c.configStore = s }
}

// WithConfigGroup 设置配置读取的分组（默认 provider 配置里的 group 概念，
// 本包只把它当不透明字符串透传给 ConfigStore）。
//
// 空值回填 registry.DefaultGroup（#209 单源常量，与 registry/nacos
// Bootstrap.GroupOrDefault 同口径——registry#51）：yaml 只写 nacos.addr
// 不写 group 时，此前空串原样进入 ListenConfig，SDK 直接报
// "Group can not be empty" 且被门面吞掉，配置热更静默失效
// （GetConfig 空分组 SDK 侧有兜底，读路径侥幸正常）。
func WithConfigGroup(group string) ClientOption {
	return func(c *ServiceClient) {
		if group == "" {
			group = registry.DefaultGroup
		}
		c.configGroup = group
	}
}

// getSelfServiceName 读取 LocalServiceInit 记录的自身服务名。
func (c *ServiceClient) getSelfServiceName() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.selfServiceName
}

// setSelfServiceNameIfEmpty 在尚未记录服务名时兜底设置
// （RunWithLifecycle 的 name 参数路径,Init 之前调用）。
func (c *ServiceClient) setSelfServiceNameIfEmpty(name string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.selfServiceName == "" {
		c.selfServiceName = name
	}
}

// instanceCallback 是实例变更回调的指针包装：slice 内按指针身份增删，
// 解决 Go 函数值不可比较导致的"整体快照回滚"在并发订阅下互相抹除的问题。
type instanceCallback struct {
	fn func([]registry.Instance)
}

// ConfigChangeHandle 是 OnConfigChange 注册配置变更回调的注销句柄。
//
// Go 函数值不可比较，无法按函数身份摘除——注册条目以指针包装存储，
// 调用方保存 OnConfigChange 返回的句柄、传给 OffConfigChange 即可精确
// 注销该次注册（与 instanceCallback 的指针包装同一口径）。零值句柄与
// 重复注销均为 no-op。
//
// 典型生命周期：组件（如 endpoint factory）构造时注册、Close 时注销——
// 否则长生命周期的 ServiceClient 会经回调闭包持续持有已废弃的组件。
type ConfigChangeHandle struct {
	fn func(serviceName string)
}

// defaultCacheExpiry 是实例缓存过期时间的缺省值，与门面 nns.New 的缺省口径
// 一致（nns#94）：cacheExpiry 零值不表示「禁用过期」——time.Since 恒大于 0
// 会让 Discover 容错链第 3 级「新鲜缓存」写入即过期、每次直通注册中心，
// 故 New 对 <=0 的值（漏配或显式零/负值）统一回填缺省。
const defaultCacheExpiry = 30 * time.Second

// New 创建一个独立的 ServiceClient 实例（provider 无关）。
//
// 每次调用都返回全新实例，互不影响。本包不绑定任何注册中心 provider：
// 通过 WithRegistrar/WithDiscoverer/WithSubscriber/WithConfigStore 注入
// 实现（如 mock 或替代 provider）。未注入任何接口且未开 Mock 时保持
// 降级态（namingAvailable()==false，走缓存/静态实例路径）——Nacos 默认
// 构造由 nns 门面负责（门面是 provider 选择点），见 nns.New。
func New(opts ...ClientOption) *ServiceClient {
	c := &ServiceClient{
		depService:         make(map[string]*metadata.ServiceBasic),
		watchedServices:    make(map[string]bool),
		watching:           make(map[string]*subscribeCall),
		unwatching:         make(map[string]*subscribeCall),
		instanceCallbacks:  make(map[string][]*instanceCallback),
		subscribedServices: make(map[string]bool),
		subscribing:        make(map[string]*subscribeCall),
		unsubscribing:      make(map[string]*subscribeCall),
		instanceCache:      make(map[string][]registry.Instance),
		cacheLastUpdate:    make(map[string]time.Time),
		staticInstances:    make(map[string][]registry.Instance),
		fallbackOnly:       make(map[string]bool),
		localServiceConfig: make(map[string]*metadata.ServiceBasic),
	}

	for _, opt := range opts {
		opt(c)
	}

	// cacheExpiry 零值 = 漏配，回填缺省而不是让「新鲜缓存」容错层失效
	// （nns#94）：cacheExpiry==0 时 time.Since(lastUpdate) > 0 恒成立，
	// 缓存写入即过期，Discover 每次直通注册中心。
	if c.cacheExpiry <= 0 {
		c.cacheExpiry = defaultCacheExpiry
	}

	if c.mockMode {
		nnsLog.Info("running in mock mode, provider connection skipped")
		return c
	}

	if c.registrar == nil && c.discoverer == nil && c.subscriber == nil && c.configStore == nil {
		nnsLog.Warn("no provider injected and not mock; running degraded (cache/static instances only). " +
			"Use nnsnacos.New(cfg) (github.com/oekit/nns/nacos) for the nacos-backed default, or inject providers via With* options")
	}

	return c
}

// namingAvailable 检查命名服务是否可用（非 mock 且 discoverer 已就绪）。
func (c *ServiceClient) namingAvailable() bool {
	return !c.mockMode && c.discoverer != nil
}

// Close 释放 ServiceClient 持有的资源（幂等）。
// 停止所有配置监听、注销实例订阅、清空回调状态，最后关闭默认路径创建的
// Nacos SDK 客户端（各持 gRPC 长连接 + 后台 goroutine）。
// 保证 Close 后实例可安全重建（重新 WatchService/OnConfigChange 不残留旧状态）。
//
// 签名即仓规「Close(ctx) error」单入口（v0.11.0 起）：
//   - **ctx 有界**：关闭要调 SDK 的 Unsubscribe / StopListenConfig，SDK 不响应时
//     无界 Close **永久挂住**（调用方无从得知卡在哪一步）——内部预算按
//     调用方 deadline 收敛：调用方显式给了预算（如 30s）就按调用方预算收敛
//     （「ctx 由调用方给」承诺成立，不再被偷缩到 5s）；无 deadline 才兜底
//     closeDefaultTimeout 5s（防挂底座，挡「传 context.Background() 又没设
//     预算」的无界挂死面）。此前的无参 Close() 壳已随同名双入口一并删除。
//   - **错误不吞**：注销订阅 / 停止配置监听的失败原样返回（历史无参壳用
//     `_ =` 吞错，v0.11.0 删除）。
//
// 幂等：sync.Once，重复调用只有第一次真正执行；错误终态回放（家族范本
// middleware BufferedSink#209）：首调的错误记入 closeErr，后续（含并发）
// 调用回读同一终态——重复调用错误一致（成功后二次 Close 返回 nil）。
func (c *ServiceClient) Close(ctx context.Context) error {
	c.closeOnce.Do(func() {
		var errs []error
		c.mu.Lock()
		c.closed.Store(true)
		// 快照正向（已监听/注册中）**与反向（退订中）**在途槽：反向在途
		// 退订的 onClaimed 已把 watchedServices 标记摘除，只快照 watchedServices
		// 会漏掉该服务——Close 必须先等它在途 Stop 出结果，再把 key 纳入
		// 清理清单（失败时 Close 兜底重试，不能把监听残留在 provider 侧）。
		services := make([]string, 0, len(c.watchedServices)+len(c.unwatching))
		seenServices := make(map[string]struct{}, len(c.watchedServices)+len(c.unwatching))
		addService := func(svc string) {
			if _, ok := seenServices[svc]; ok {
				return
			}
			seenServices[svc] = struct{}{}
			services = append(services, svc)
		}
		for svc := range c.watchedServices {
			addService(svc)
		}
		// #170：在途配置注册的槽一并快照——下方等其出结果后再按快照
		// Stop，否则 Stop 先于 ListenConfig 落地 ⇒ 孤儿监听（预算耗尽由
		// watchRegister 注册后补偿的 closed 复查兜底）。
		inflightWatches := make([]*subscribeCall, 0, len(c.watching))
		for _, call := range c.watching {
			inflightWatches = append(inflightWatches, call)
		}
		type reverseInflight struct {
			key  string
			call *subscribeCall
		}
		unwatchInflight := make([]reverseInflight, 0, len(c.unwatching))
		inflightUnwatches := make([]*subscribeCall, 0, len(c.unwatching))
		for svc, call := range c.unwatching {
			unwatchInflight = append(unwatchInflight, reverseInflight{key: svc, call: call})
			inflightUnwatches = append(inflightUnwatches, call)
		}
		c.watchedServices = make(map[string]bool)
		c.configChangeCallbacks = nil
		// Close 是终结操作：已注册实例的身份缓存一并清空（#75），
		// 复用需重新 New。
		c.registeredInstances = nil
		c.mu.Unlock()

		c.callbackMu.Lock()
		// 实例订阅侧同构：反向在途退订（unsubscribing）的 onClaimed 已清
		// subscribedServices/instanceCallbacks，必须一并快照等待并把 key
		// 并入注销清单——否则并发 UnsubscribeService 在途时 Close 看不到
		// 该服务，退订失败（或尚未落地）时监听残留。
		subscribed := make([]string, 0, len(c.subscribedServices)+len(c.unsubscribing))
		seenSubscribed := make(map[string]struct{}, len(c.subscribedServices)+len(c.unsubscribing))
		addSubscribed := func(svc string) {
			if _, ok := seenSubscribed[svc]; ok {
				return
			}
			seenSubscribed[svc] = struct{}{}
			subscribed = append(subscribed, svc)
		}
		for svc := range c.subscribedServices {
			addSubscribed(svc)
		}
		// #152：在途注册**先等出结果再注销**（下方 select）——此前把在途
		// 注册的服务直接并进注销清单，Unsubscribe 可能先于 provider 侧的
		// Subscribe 落地 ⇒ 监听注册在注销之后，永久残留（Close 是终结
		// 操作，无人再补注销）。成功出结果者由 ensureSubscribe 的 closed
		// 复查自行补偿注销；失败者 provider 侧本就没有监听。
		inflight := make([]*subscribeCall, 0, len(c.subscribing))
		for _, call := range c.subscribing {
			inflight = append(inflight, call)
		}
		type reverseSubInflight struct {
			key  string
			call *subscribeCall
		}
		unsubInflight := make([]reverseSubInflight, 0, len(c.unsubscribing))
		inflightUnsubs := make([]*subscribeCall, 0, len(c.unsubscribing))
		for svc, call := range c.unsubscribing {
			unsubInflight = append(unsubInflight, reverseSubInflight{key: svc, call: call})
			inflightUnsubs = append(inflightUnsubs, call)
		}
		c.subscribedServices = make(map[string]bool)
		c.instanceCallbacks = make(map[string][]*instanceCallback)
		c.callbackMu.Unlock()

		ctx = contextx.OrBackground(ctx)
		// 预算按调用方 deadline 收敛、无 deadline 兜底 5s（见 closeBudget）。
		closeCtx, cancel := context.WithTimeout(ctx, closeBudget(ctx))
		defer cancel()

		// 等待在途握手出结果（closeCtx 预算内），正向与反向都等。等待不持锁
		// ——注册方/退订方公布结果需要 callbackMu/c.mu，持锁等待会死锁。
		// 预算耗尽时剩余在途的补偿/兜底：正向注册由 closed 复查负责，反向
		// 退订失败由 onFailure 的 closed 检查阻止复活标记，且其 key 已在
		// 清理清单中由下方 provider 兜底重试。
		waitCalls := func(label string, calls []*subscribeCall) {
			for _, call := range calls {
				select {
				case <-call.done:
				case <-closeCtx.Done():
					nnsLog.Warn("timeout waiting for "+label+" on close", "pending", len(calls))
					return
				}
			}
		}
		// #152：等在途订阅注册/退订出结果。
		waitCalls("in-flight subscribe", inflight)
		waitCalls("in-flight unsubscribe", inflightUnsubs)

		// #170：等在途配置注册/退订出结果（同款有界预算）再按快照 Stop——
		// StopListenConfig 先于 ListenConfig 落地对未注册监听是 no-op，
		// 监听随后落地成孤儿（再次 Unwatch/Close 都不会再取消它）。预算
		// 耗尽时由 watchRegister 注册后补偿的 closed 复查兜底。
		waitCalls("in-flight config watch", inflightWatches)
		waitCalls("in-flight config unwatch", inflightUnwatches)

		// 反向在途退订的兜底范围：成功后 provider 监听已回收、无需重放
		// （避免重复 Stop/Unsubscribe）；失败或等待超时（状态未知）则把 key
		// 并入清理清单由下方 provider 重试/兜底，保证不残留。
		for _, e := range unwatchInflight {
			select {
			case <-e.call.done:
				if e.call.err != nil {
					addService(e.key)
				}
			default:
				addService(e.key)
			}
		}
		for _, e := range unsubInflight {
			select {
			case <-e.call.done:
				if e.call.err != nil {
					addSubscribed(e.key)
				}
			default:
				addSubscribed(e.key)
			}
		}

		// 实例订阅注销：此前只停配置监听，SDK 侧订阅残留，
		// 推送回调依旧激活（Close 后仍改内部状态）
		if c.subscriber != nil && !c.mockMode {
			for _, svc := range subscribed {
				if err := c.subscriber.Unsubscribe(closeCtx, svc); err != nil {
					nnsLog.Warn("unsubscribe failed on close", "service", svc, logx.ErrKey, err)
					errs = append(errs, pkgerrors.Wrapf(err, "unsubscribe %s", svc))
				}
			}
		}
		if c.configStore != nil {
			for _, svc := range services {
				if err := c.configStore.StopListenConfig(closeCtx, svc, c.configGroup); err != nil {
					nnsLog.Warn("stop listen config failed", "service", svc, logx.ErrKey, err)
					errs = append(errs, pkgerrors.Wrapf(err, "stop listen config %s", svc))
				}
			}
		}
		c.closeErr = errors.Join(errs...)
	})
	// 终态回放（BufferedSink#209 形态）：Do 返回即首调闭包已完结
	// （sync.Once 保证写入可见），每个调用方拿同一份终态。
	return c.closeErr
}

// closeDefaultTimeout 是 Close 内部预算的兜底值（v0.11.0 起 Close 是唯一
// 入口，无参壳已删）：调用方 ctx 无 deadline 时才使用。
//
// 预算语义（第七轮审计 Lane3 P3 修正，此前是「无条件再套 5s 封顶」，与头部
// 「ctx 由调用方给」矛盾）：调用方 ctx 带 deadline 时按调用方预算收敛——
// 调用方给 30s 就用 30s，不再被偷缩到 5s；无 deadline 才兜底 5s。防挂职责
// 不变：宁可「关不干净但返回」也不要「永远挂着」，兜底挡住的正是「传
// context.Background() 又没设预算」的无界挂死面。
//
// 关闭流程要调 SDK 的 Unsubscribe / StopListenConfig，这些调用在 SDK 不响应
// 时会一直阻塞 ⇒ Close 永久挂住、调用方无从得知卡在哪一步。
const closeDefaultTimeout = 5 * time.Second

// closeBudget 计算本次 Close 的内部预算：调用方 ctx 已带 deadline 时取剩余
// 时长（closeCtx 由调用方 ctx 派生，父 deadline 自动绑定，预算与之精确对齐；
// 预算已耗尽时取负值 ⇒ WithTimeout 立即到期，各步以已取消 ctx 快速收尾），
// 无 deadline 兜底 closeDefaultTimeout（防挂底座）。
func closeBudget(ctx context.Context) time.Duration {
	deadline, ok := ctx.Deadline()
	if !ok {
		return closeDefaultTimeout
	}
	return time.Until(deadline)
}

// MockMode 返回是否处于 Mock 模式。供 transport 适配器区分
// "mock 静默跳过"与"降级（registrar 不可用）"两种 registrar==nil 场景。
func (c *ServiceClient) MockMode() bool {
	return c.mockMode
}

// Registrar 返回底层注入的注册器；未注入时返回 nil。
//
// 逃生口：把「注册什么」交还给调用方（如按调用注入不同的实例字段），
// 而 SDK 连接与生命周期仍由门面持有与释放。与 Discoverer 配套。
func (c *ServiceClient) Registrar() registry.Registrar {
	return c.registrar
}

// Discoverer 返回底层注入的发现器；未注入时返回 nil。
//
// 逃生口：与 Registrar 配套，让调用方直接驱动发现路径
// （如按需携带分组/集群参数拉取实例），连接与生命周期仍归门面。
func (c *ServiceClient) Discoverer() registry.Discoverer {
	return c.discoverer
}

// GetBootstrap 已移除：它把具体注册中心配置类型暴露在公共 API 上，
// 与 ServiceClient 的 provider 无关设计矛盾。
