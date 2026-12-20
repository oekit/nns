package nns

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/oekit/nns/client"
	"github.com/oekit/nns/metadata"
	pkgerrors "github.com/oekit/pkg/errors"
	"github.com/oekit/registry"
)

// NNSClient NNS 服务客户端，封装了服务发现、负载均衡和端点管理功能。
//
// 门面本体是 provider 无关的：Nacos 等 provider 的默认装配在各自的嵌套
// 模块（Nacos：github.com/oekit/nns/nacos 的 New，2026-11-30 治理审计 §1.2
// 自本包迁出——nacos-sdk-go v2 及其 alibaba 传递树不再拖累只要发现/配置
// 客户端的消费方）；根包经 NewWithProvider 承接装配结果。
type NNSClient struct {
	client *client.ServiceClient

	// sdkClosers 释放 provider 装配路径创建的 SDK 资源（naming/config client
	// 各持 gRPC 长连接 + 后台 goroutine）：带错误通道，承接 Close 的「错误
	// 不吞」承诺——SDK 侧 CloseClient() 本身无错误返回（nacos-sdk-go v2 即
	// 如此），provider 适配层以闭包补 nil 或自有错误。
	sdkClosers []func() error
	// providerStatus 承接 provider 装配的降级信息（#378，nil = 无降级信息：
	// mock / provider 未注入 / 装配全量成功）。构造期一次性写入，随后只读
	// ——经 Degraded()/ProviderErr() 查询，降级不再只活在 Warn 日志里。
	providerStatus *ProviderStatus
	closeOnce      sync.Once
	// closeErr（家族范本 middleware BufferedSink#209 形态）：首次 Close 的
	// 错误终态——错误不只活在首调用栈上，后续（含并发）调用回读同一终态。
	// 写入只在 closeOnce.Do 内，sync.Once 保证写入与后续回读 happens-before。
	closeErr error
}

// NNSOption NNSClient 的配置选项函数类型。
type NNSOption func(*clientOptions)

type clientOptions struct {
	cacheExpiry         time.Duration
	mockMode            bool
	staticInstances     map[string][]registry.Instance
	staticFallbackOnly  map[string]bool
	fallbackOrder       client.FallbackOrder
	localServiceConfig  map[string]*metadata.ServiceBasic
	localConfigOptional bool
}

// WithCacheExpiry 设置实例缓存的过期时间。
func WithCacheExpiry(d time.Duration) NNSOption {
	return func(o *clientOptions) { o.cacheExpiry = d }
}

// WithMockMode 设置是否启用 Mock 模式，Mock 模式下不连接 Nacos。
func WithMockMode(enabled bool) NNSOption {
	return func(o *clientOptions) { o.mockMode = enabled }
}

// WithLocalConfigOptional 设置本地服务配置（Init 的 LocalServiceInit 段）的
// 配置失败降级开关（#378）。
//
//   - false（缺省，严格）：配置拉取失败 / 配置 JSON 损坏时 Init 聚合上抛
//     错误（点名服务与阶段）——不再「配置失败也返回成功」；
//   - true（软降级）：失败只 Warn 并回落默认超时/重试，Init 照常返回 nil
//     ——本地联调「配不起配置中心也能跑」的显式逃生口。
func WithLocalConfigOptional(enabled bool) NNSOption {
	return func(o *clientOptions) { o.localConfigOptional = enabled }
}

// addStaticOpt 是门面静态实例 option（WithStaticInstance / WithStaticFallback）
// 的公共 map 组装（#143）：fallbackOnly 差异参数化。权重归一化在 client 层
// 写入口统一做（本层只是翻译暂存）。
func addStaticOpt(o *clientOptions, serviceName string, instances []registry.Instance, fallback bool) {
	if o.staticInstances == nil {
		o.staticInstances = make(map[string][]registry.Instance)
	}
	o.staticInstances[serviceName] = instances
	if fallback {
		if o.staticFallbackOnly == nil {
			o.staticFallbackOnly = make(map[string]bool)
		}
		o.staticFallbackOnly[serviceName] = true
	} else if o.staticFallbackOnly != nil {
		delete(o.staticFallbackOnly, serviceName)
	}
}

// WithStaticInstance 配置指定服务的静态实例列表，用于本地开发或特殊场景。
//
// 默认是**短路**语义：配了该服务的静态实例后，GetInstances 直接返回它们，
// 不再查询注册中心。需要「注册中心优先、静态地址兜底」的生产形态请用
// WithStaticFallback（或全局 WithFallbackOrder(FallbackRegistryFirst)）。
//
// 权重与注册侧同口径：Weight<=0（漏配或显式 0）回填默认权重 10
// （对齐 registry.Apply / registry.InfoFrom 的 defaultWeight），避免零权重
// 被下游加权均衡整只跳过变成「无可用实例」；显式正权重原样保留。
func WithStaticInstance(serviceName string, instances []registry.Instance) NNSOption {
	return func(o *clientOptions) { addStaticOpt(o, serviceName, instances, false) }
}

// WithStaticFallback 配置指定服务的**兜底**静态实例。
//
// 与 WithStaticInstance 的区别只在参与时机：
//
//   - WithStaticInstance：短路静态——配了就直接返回，注册中心不被查询；
//   - WithStaticFallback：兜底静态——只有注册中心路径失败或返回空时才返回它。
//
// 典型用法是生产形态的「注册中心优先、静态地址兜底」：静态地址
// （如 k8s Service DNS）与注册中心同时配置，注册中心有健康实例时以
// 注册中心为准（静态地址在实例换 IP 后不会跟着变），注册中心冷启动或
// 故障时才用静态地址兜底。
//
// 同一服务上重复配置以最后一次调用为准。
//
// 权重与 WithStaticInstance 同口径：Weight<=0 回填默认权重 10。
func WithStaticFallback(serviceName string, instances []registry.Instance) NNSOption {
	return func(o *clientOptions) { addStaticOpt(o, serviceName, instances, true) }
}

// WithFallbackOrder 设置全局降级序：静态实例与注册中心谁优先。
//
// 缺省为 client.FallbackStaticFirst（静态实例短路注册中心，与既有行为
// 一致）。设为 client.FallbackRegistryFirst 后，全部服务的静态实例降级
// 为「兜底」：注册中心路径失败或返回空时才参与取值。
//
// 单服务可用 WithStaticFallback 单独指定兜底语义，不受全局序影响。
func WithFallbackOrder(order client.FallbackOrder) NNSOption {
	return func(o *clientOptions) { o.fallbackOrder = order }
}

// WithLocalServiceConfig 配置本地服务配置（不从 Nacos 获取）
// 用于本地开发或测试环境，直接指定服务的超时、重试等配置
func WithLocalServiceConfig(serviceName string, basic *metadata.ServiceBasic) NNSOption {
	return func(o *clientOptions) {
		if o.localServiceConfig == nil {
			o.localServiceConfig = make(map[string]*metadata.ServiceBasic)
		}
		o.localServiceConfig[serviceName] = basic
	}
}

// ProviderFunc 是 provider 装配回调（nns/nacos 等具体 provider 装配模块实现，
// 2026-11-30 治理审计 §1.2：原 nns.New 的 Nacos 默认装配迁入嵌套模块
// nns/nacos 后，根包经本回调承接「具体 provider 把配置物化为注入项」）。
//
// 入参 clientOpts 是 NNSOption 翻译后的 provider 无关基础选项（缓存、mock、
// 静态实例、降级序、本地配置），mockMode 是用户经 WithMockMode 声明的开关；
// 返回值是追加 provider 注入项后的完整选项、provider 创建的 SDK 资源
// closer（Close 时统一释放）与装配降级状态（#378）。closer 带错误通道
// （[]func() error）：Close 统一释放时逐个调用并 Join 上抛（错误不吞）；
// SDK 侧 closer 无错误返回时（如 nacos-sdk-go 的 CloseClient()）以闭包补
// nil。实现契约：
//   - mockMode=true 时不得创建 SDK 连接（gRPC 长连接/后台 goroutine），
//     返回 nil closer 即「无 SDK 资源」；group 等**非连接性**选项照常追加
//     （与旧 nns.New 的 mock 路径同口径）；status 返回 nil（mock 是显式
//     声明形态，无降级可言）；
//   - provider 构造失败自降级（Warn 日志、缺注入项继续），不 panic 不阻断
//     构造——nns/nacos 的 appendNacosDefaults 即该契约的参考实现（#210
//     naming/config 两侧独立不连坐）；每个降级点必须 status.Record 点名
//     组件，装配失败从此可查询（Degraded/ProviderErr）而非只活在 Warn 里；
//   - 无降级时 status 返回 nil 或零值均可（Degraded 均为 false）。
//
// ⚠️ BREAKING（v0.15.0）：签名自 v0.14.0 的双返回值升格为三返回值（追加
// *ProviderStatus，先例 v0.14.0 #321 的 []func() → []func() error 同款）；
// 全矩阵实现方仅 nns/nacos 一处，同 train 迁移。
type ProviderFunc func(clientOpts []client.ClientOption, mockMode bool) (providerOpts []client.ClientOption, sdkClosers []func() error, status *ProviderStatus)

// ProviderStatus 承接 provider 装配期的降级信息（ProviderFunc 第三返回值，
// #378）：provider 各构造点失败自降级时 Record 点名组件，经 NNSClient 的
// Degraded()/ProviderErr() 可查询——降级不再只活在一条 Warn 日志里（形态
// 照 registry/nacos ConfigSource.Err() 先例，#53）。
//
// 写入只发生在构造期（NewWithProvider 内同步调用 provider 装配回调），
// 构造完成后只读，无需加锁。nil *ProviderStatus 与零值等价：无降级。
type ProviderStatus struct {
	errs []error
}

// Record 记录一个装配降级点：reason 点名降级的组件（如 "naming client"），
// err 为该点的构造错误。err 为 nil 时是 no-op。供 ProviderFunc 实现方在
// 各失败分支调用（Warn 照发，Record 只是让降级可查询）。
func (s *ProviderStatus) Record(reason string, err error) {
	if s == nil || err == nil {
		return
	}
	s.errs = append(s.errs, pkgerrors.Wrapf(err, "%s", reason))
}

// Degraded 返回装配过程是否出现过失败降级（任一 Record 命中即 true）。
// nil 接收者安全（false）。mock / provider 未注入是显式声明形态，装配回调
// 返回 nil status，不构成降级。
func (s *ProviderStatus) Degraded() bool {
	return s != nil && len(s.errs) > 0
}

// Err 返回全部降级点的聚合错误（errors.Join，无降级时为 nil）。nil 接收者
// 安全。错误已按组件点名（Record 的 reason），可直接用于启动校验日志。
func (s *ProviderStatus) Err() error {
	if s == nil {
		return nil
	}
	return errors.Join(s.errs...)
}

// NewWithProvider 用显式 provider 装配构造 NNS 客户端。
// opts 可选配置 mock 模式、静态实例、缓存过期等（provider 无关）；
// provider 为 nil 时构造**无 provider 注入**的门面（Register/GetConfig 按
// client 的 no-op success / ErrConfigStoreUnavailable 语义降级，配合
// WithMockMode(true) 即本地零依赖形态）。
//
// Nacos 默认装配的等价入口是嵌套模块 github.com/oekit/nns/nacos 的 New
// （原 nns.New，签名与行为逐字迁移）。
// 返回的 NNSClient 需调用 Init 初始化后使用；默认路径创建的 SDK 资源归本
// 实例所有，Close 时释放。
func NewWithProvider(opts []NNSOption, provider ProviderFunc) *NNSClient {
	o := &clientOptions{
		cacheExpiry: 30 * time.Second,
	}
	for _, opt := range opts {
		opt(o)
	}

	clientOpts := make([]client.ClientOption, 0, 8+len(o.staticInstances)+len(o.localServiceConfig))
	clientOpts = append(clientOpts,
		client.WithCacheExpiry(o.cacheExpiry),
		client.WithMockMode(o.mockMode),
		client.WithFallbackOrder(o.fallbackOrder),
		client.WithLocalConfigOptional(o.localConfigOptional),
	)

	for svc, instances := range o.staticInstances {
		if o.staticFallbackOnly[svc] {
			clientOpts = append(clientOpts, client.WithStaticFallback(svc, instances))
			continue
		}
		clientOpts = append(clientOpts, client.WithStaticInstances(svc, instances))
	}

	for svc, basic := range o.localServiceConfig {
		clientOpts = append(clientOpts, client.WithLocalServiceConfig(svc, basic))
	}

	var closers []func() error
	var status *ProviderStatus
	if provider != nil {
		clientOpts, closers, status = provider(clientOpts, o.mockMode)
	}

	c := client.New(clientOpts...)

	return &NNSClient{
		client:         c,
		sdkClosers:     closers,
		providerStatus: status,
	}
}

// Degraded 返回 provider 装配过程是否出现过失败降级（#378）。
//
// true = 装配的某些注入项缺席（如 naming client 构造失败降级缓存/静态实例、
// config client 构造失败退回本地配置），具体降级点经 ProviderErr() 读取。
// false 的常见形态：装配全量成功、Mock 模式、provider 未注入（后两者是
// 显式声明形态，不算降级）。
//
// 典型用法是启动期自检：New 之后、Init 之前（或之后）调用，true 时按
// ProviderErr() 的组件点名决定中止启动（fail-fast）还是记日志继续。
func (n *NNSClient) Degraded() bool {
	return n.providerStatus.Degraded()
}

// ProviderErr 返回 provider 装配期全部降级点的聚合错误（errors.Join，无降级
// 时为 nil；nil 接收者安全——mock / provider 未注入即 nil，#378）。每个错误
// 已按组件点名（如 "naming client: ..." / "config client: ..."），naming 与
// config 两侧独立不连坐（#210）——聚合串里能看出具体哪一侧缺席。
func (n *NNSClient) ProviderErr() error {
	return n.providerStatus.Err()
}

// Init 初始化本地服务并加载依赖服务配置，同时监听本地服务及所有依赖服务的配置变更（支持热更新）。
//
// 配置失败不再静默成功（#378）：
//   - 本地服务配置拉取失败 / 配置 JSON 损坏：LocalServiceInit 聚合上抛
//     （点名服务与阶段），Init 包装为 "init local service" 后返回错误——
//     此前只 Warn 并返回 nil，服务以全默认超时/重试静默启动。软降级需求方
//     用 WithLocalConfigOptional(true) 显式恢复旧行为；
//   - 依赖服务配置失败：LoadDepService 的 errors.Join 聚合（既有行为）；
//   - 配置监听注册失败会聚合进返回值（#211）：此前 WatchService 无返回值、
//     失败仅 Warn，Init 返回 nil 而热更实际没挂上——启动「成功」却永远收不到
//     配置变更，唯一线索是一条 Warn。现在 Init 逐个上抛（errors.Join 聚合，
//     点名每个监听失败的服务），调用方可据此重试或降级启动。
//
// provider 装配期的降级（SDK 构造失败等）不在 Init 错误面里——那是构造期
// 事件，经 Degraded()/ProviderErr() 查询（#378）。
func (n *NNSClient) Init(ctx context.Context, serviceName string, depServices []string) error {
	_, err := n.client.LocalServiceInit(ctx, serviceName)
	if err != nil {
		return pkgerrors.Wrapf(err, "init local service")
	}

	if len(depServices) > 0 {
		if err := n.client.LoadDepService(ctx, depServices); err != nil {
			return pkgerrors.Wrapf(err, "load dep services")
		}
	}

	// 监听依赖服务配置变更（支持热更新）：注册失败上抛（#211），
	// 全部跑完再聚合返回——单个服务失败不阻断其余服务的监听。
	watchErrs := make([]error, 0, len(depServices)+1)
	for _, ds := range depServices {
		if err := n.client.WatchService(ctx, ds); err != nil {
			watchErrs = append(watchErrs, err)
		}
	}
	if err := n.client.WatchService(ctx, serviceName); err != nil {
		watchErrs = append(watchErrs, err)
	}
	return errors.Join(watchErrs...)
}

// Register 向注册中心注册当前服务实例。
func (n *NNSClient) Register(ctx context.Context, port int, opts ...registry.RegisterOptionFunc) error {
	return n.client.Register(ctx, port, opts...)
}

// RegisterAs 向注册中心注册当前服务实例到**指定服务名**下。
//
// 与 Register 的区别只有一处：服务名由调用方显式给出，而不是取 Init 记录的
// 自身服务名。因此 RegisterAs 不要求先 Init。
//
// 一个服务对外暴露多个端点（HTTP + RPC 双协议、分别注册在短名与完整 RPC
// 服务名下）时，用同一个 SDK 连接把每个名字各注册一次即可——不必为每个名字
// 各开一个门面实例（那会翻倍 Nacos gRPC 长连接与后台 goroutine）。
//
// 端口各自传入（同一进程的两个端点端口不同）。IP 取 GetPodIP 探测的本机 IP。
// opts 控制权重、元数据等注册选项。
//
// 配套的注销入口是 DeregisterAs：注册了几个名字就要注销几个名字，否则注册
// 中心里会留下无人回收的实例。
func (n *NNSClient) RegisterAs(ctx context.Context, serviceName string, port int, opts ...registry.RegisterOptionFunc) error {
	return n.client.RegisterAs(ctx, serviceName, port, opts...)
}

// Deregister 从注册中心注销当前服务实例。
func (n *NNSClient) Deregister(ctx context.Context, port int, opts ...registry.RegisterOptionFunc) error {
	return n.client.Deregister(ctx, port, opts...)
}

// DeregisterAs 从注册中心注销指定服务名下的当前服务实例。
//
// 与 RegisterAs 配套：注销的实例与服务名、端口必须与注册时一致，否则注册
// 中心匹配不到实例、注销会静默失效。
func (n *NNSClient) DeregisterAs(ctx context.Context, serviceName string, port int, opts ...registry.RegisterOptionFunc) error {
	return n.client.DeregisterAs(ctx, serviceName, port, opts...)
}

// Registrar 返回底层注入的注册器；未注入时返回 nil。
//
// 逃生口：把「注册什么」交还给调用方（如注册与本进程不同的实例地址），
// 而 SDK 连接与生命周期仍由本门面持有与释放。与 Discoverer 配套。
func (n *NNSClient) Registrar() registry.Registrar {
	return n.client.Registrar()
}

// Discoverer 返回底层注入的发现器；未注入时返回 nil。
//
// 逃生口：与 Registrar 配套，让调用方直接驱动发现路径，连接与生命周期
// 仍归本门面。
func (n *NNSClient) Discoverer() registry.Discoverer {
	return n.client.Discoverer()
}

// GetService 获取指定服务的基本配置信息（实时拉取，返回真实错误）。
//
// 配置拉取失败（配置中心不可达）、配置 JSON 损坏、未注入 provider
// （ErrConfigStoreUnavailable）时返回错误，不再静默降级默认超时值（#77）
// ——调用方能区分「拉到的配置」与「兜底默认值」。
//
// 软降级语义（失败取默认值继续跑）的调用方：
//   - 读内存缓存（Init/WatchService 维护、热更新）：ServiceClient().GetServiceBasic(name)；
//   - 实时拉取但失败取默认值：ServiceClient().ServiceWithName(ctx, name)。
func (n *NNSClient) GetService(ctx context.Context, serviceName string) (*metadata.ServiceBasic, error) {
	basic, err := n.client.ServiceConfig(ctx, serviceName)
	if err != nil {
		return nil, err
	}
	return &basic, nil
}

// GetInstances 获取指定服务的健康实例列表。
func (n *NNSClient) GetInstances(ctx context.Context, serviceName string) ([]registry.Instance, error) {
	return n.client.GetInstances(ctx, serviceName)
}

// GetAllInstances 获取指定服务的全部实例列表（包括不健康的实例）。
func (n *NNSClient) GetAllInstances(ctx context.Context, serviceName string) ([]registry.Instance, error) {
	return n.client.GetAllInstances(ctx, serviceName)
}

// Subscribe 订阅指定服务的实例变更，当实例列表变化时回调 callback。
func (n *NNSClient) Subscribe(ctx context.Context, serviceName string, callback func([]registry.Instance)) error {
	return n.client.SubscribeService(ctx, serviceName, callback)
}

// Unsubscribe 取消订阅指定服务的实例变更。
func (n *NNSClient) Unsubscribe(ctx context.Context, serviceName string) error {
	return n.client.UnsubscribeService(ctx, serviceName)
}

// AddStaticInstance 向指定服务追加静态实例地址（**短路**语义）。
//
// ⚠️ 会改变发现路径（#128）：缺省降级序下该服务随即短路注册中心。运行期
// 热加备用地址请用 AddStaticFallback（兜底语义）。切路径时打 Warn。
// 权重与 WithStaticInstance 同口径：Weight<=0 回填默认权重 10。
func (n *NNSClient) AddStaticInstance(serviceName string, instances ...registry.Instance) {
	n.client.AddStaticInstance(serviceName, instances...)
}

// SetStaticInstances 设置指定服务的静态实例列表（覆盖原有，**短路**语义）。
//
// ⚠️ 同 AddStaticInstance：会改变发现路径（#128），热加备用地址请用
// SetStaticFallback。权重与 WithStaticInstance 同口径：Weight<=0 回填默认
// 权重 10。
func (n *NNSClient) SetStaticInstances(serviceName string, instances []registry.Instance) {
	n.client.SetStaticInstances(serviceName, instances)
}

// AddStaticFallback 向指定服务追加**兜底**静态实例（与 WithStaticFallback
// 同语义）。
//
// 不改变发现路径（#128）：注册中心仍是第一数据源，注册中心路径失败或返回
// 空时静态实例才参与取值。运行期热加备用地址用它。权重口径与
// AddStaticInstance 一致。
func (n *NNSClient) AddStaticFallback(serviceName string, instances ...registry.Instance) {
	n.client.AddStaticFallback(serviceName, instances...)
}

// SetStaticFallback 设置指定服务的**兜底**静态实例（覆盖原有，与
// WithStaticFallback 同语义）。不改变发现路径（#128）。
func (n *NNSClient) SetStaticFallback(serviceName string, instances []registry.Instance) {
	n.client.SetStaticFallback(serviceName, instances)
}

// Close 关闭 NNSClient 持有的所有资源（ServiceClient 的配置/实例订阅、
// 回调状态、provider 装配路径创建的 SDK 资源）。
// Close 是终结操作：默认路径下 SDK gRPC 连接已关闭，复用需重新 New。
// 端点工厂自 Round-4 起移至 ekit-nns-endpoint，其生命周期由构造方管理。
//
// 签名即仓规「Close(ctx) error」单入口：
//   - **ctx 有界**：关闭流程要调 SDK 的注销订阅 / 停止配置监听，SDK 不响应时
//     无界 Close 会**永久挂住**（调用方无从得知卡在哪一步）——ctx 由调用方给，
//     无界场景显式传 context.Background() 并自行承担超时。
//   - **错误不吞**：底层关闭失败原样返回（历史上的无参 Close() 壳用
//     `_ =` 吞错，v0.11.0 删除）——provider closer 带错误通道，逐个 Join 上抛。
//
// 幂等：sync.Once，重复调用只有第一次真正执行；错误终态回放（家族范本
// middleware BufferedSink#209）：首调的错误记入 closeErr，后续（含并发）
// 调用回读同一终态——重复调用错误一致（成功后二次 Close 返回 nil）。
func (n *NNSClient) Close(ctx context.Context) error {
	n.closeOnce.Do(func() {
		var errs []error
		if err := n.client.Close(ctx); err != nil {
			errs = append(errs, err)
		}
		for _, closeFn := range n.sdkClosers {
			if err := closeFn(); err != nil {
				errs = append(errs, err)
			}
		}
		n.closeErr = errors.Join(errs...)
	})
	// 终态回放（BufferedSink#209 形态）：Do 返回即首调闭包已完结
	// （sync.Once 保证写入可见），每个调用方拿同一份终态。
	return n.closeErr
}

// ServiceClient 返回底层 *client.ServiceClient，供 nns/kitex、nns/hertz 等适配器使用。
//
// 推荐用法：
//
//	nnskitex.NewResolver(nnsc.ServiceClient())
//	nnshertz.NewRegistry(nnsc.ServiceClient())
//
// 不应绕过此访问器直接访问内部 ServiceClient 字段。
func (n *NNSClient) ServiceClient() *client.ServiceClient {
	return n.client
}
