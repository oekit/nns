// Package nacos 提供 nns 门面的 Nacos 默认装配构造（原 nns.New，2026-11-30
// 治理审计 §1.2 自根包迁入）。
//
// 本包是独立嵌套 module（github.com/oekit/nns/nacos），先例 bootstrap/nacos、
// registry/nacos：nacos-sdk-go/v2 单独引入即拖进 60+ 第三方模块（aliyun/
// alibabacloud 全树）。焊在 nns 根包时，只要 provider 无关发现/配置客户端
// （nns/client 与 nns/metadata）的消费方也会被连带拖入——与矩阵「按需取用」
// 的承诺冲突。嵌套模块的职责是依赖隔离，不是目录组织：隔离方向「父←子」，
// 父仓 github.com/oekit/nns 回归零 nacos-sdk。
//
// # 用法
//
//	import (
//	    nns "github.com/oekit/nns"
//	    nnsnacos "github.com/oekit/nns/nacos"
//	    nacospkg "github.com/oekit/registry/nacos"
//	)
//
//	c := nnsnacos.New(nacospkg.Bootstrap{ServiceName: "my-service"},
//	    nns.WithMockMode(true))
//
// 返回的 *nns.NNSClient 与其余门面能力（Init/Register/Subscribe/Close...）
// 一律来自 provider 无关的根包 github.com/oekit/nns——本包只承载「Nacos
// 配置 → provider 注入」的默认装配，经根包 NewWithProvider 注入。
//
// 生命周期: Stable
package nacos

import (
	"github.com/oekit/logx"
	nns "github.com/oekit/nns"
	"github.com/oekit/nns/client"
	nacospkg "github.com/oekit/registry/nacos"
	nacosimpl "github.com/oekit/registry/nacos/nacosimpl"
)

var nacosLog = logx.Delegating("nns")

// New 创建 NNS 客户端（原 nns.New，签名与语义逐字迁移）。
// cfg 是 Nacos 连接配置，opts 可选配置 mock 模式、静态实例、缓存过期等。
// 返回的 *nns.NNSClient 需调用 Init 初始化后使用。
//
// Provider 默认构造（非 mock 时）：创建 naming/config SDK 客户端并注入
// registry/nacos 的 Discoverer/Subscriber/Registrar/ConfigStore；构造失败
// 只 Warn 降级且**两侧独立不连坐**（naming 失败降级缓存/静态实例、config
// 照常创建，#210），不阻断启动——与既有降级语义一致。每个降级点同步
// status.Record（#378）：构造后经 NNSClient.Degraded()/ProviderErr() 可查询
// 缺了哪一侧，不再只活在 Warn 日志里。
// 默认路径创建的 SDK 客户端归本实例所有，Close 时释放。
func New(cfg nacospkg.Bootstrap, opts ...nns.NNSOption) *nns.NNSClient {
	return nns.NewWithProvider(opts, func(clientOpts []client.ClientOption, mockMode bool) ([]client.ClientOption, []func() error, *nns.ProviderStatus) {
		// 分组沿旧 nns.New：mock 与否都灌——client.WithConfigGroup 对空串
		// 自回填 DEFAULT_GROUP（registry#51 单源），mock 下 configStore 缺席、
		// group 不参与取值，行为不变。
		clientOpts = append(clientOpts, client.WithConfigGroup(cfg.Group))
		if mockMode {
			// mock 模式不创建 SDK 连接（无 closer）——ProviderFunc 契约；
			// mock 是显式声明形态，无降级（status nil）。
			return clientOpts, nil, nil
		}
		return appendNacosDefaults(clientOpts, cfg)
	})
}

// appendNacosDefaults 把 Nacos 配置物化为 provider 注入项。
// 构造函数理论上仅在 SDK client 为 nil 时失败（此处已排除），但失败模式
// 可能随版本变化，故记录日志而非静默吞掉——避免未来回归导致组件静默降级。
//
// naming 与 config 是两次**彼此独立**的 SDK 构造（#210）：任一侧失败只降级
// 该侧（naming 失败 ⇒ discoverer/subscriber/registrar 三件套缺席，config
// 照常创建；config 失败 ⇒ 退回本地配置），不连坐另一侧——两个正交能力各有
// 独立 closer，早退绑成同生共死会让配置面在 naming 抖动时整面静默失效。
//
// 降级可查询（#378）：每个失败分支除 Warn 外同步 status.Record 点名组件，
// 经返回的 *nns.ProviderStatus 汇入门面（Degraded()/ProviderErr()）——
// 降级不再只活在启动日志里，启动后可随时查询缺了哪一侧。
func appendNacosDefaults(clientOpts []client.ClientOption, cfg nacospkg.Bootstrap) ([]client.ClientOption, []func() error, *nns.ProviderStatus) {
	// #209：空分组回填 DEFAULT_GROUP 再灌入 provider——nacosimpl 的三个
	// With*Group 对空串是**覆盖**（把构造器内置默认 DEFAULT_GROUP 抹成 ""），
	// 与 client.WithConfigGroup 的空回填同口径（registry#51 契约）。
	group := cfg.GroupOrDefault()

	var closers []func() error
	status := &nns.ProviderStatus{}

	namingClient, err := nacospkg.NewNamingClient(cfg)
	if err != nil {
		nacosLog.Warn("create naming client failed, will use cache/static instances", logx.ErrKey, err)
		status.Record("naming client", err)
	} else {
		// SDK 的 CloseClient() 无错误返回（nacos-sdk-go v2 契约）——以闭包
		// 补 nil 适配 ProviderFunc 的 []func() error 错误通道（错误不吞）。
		closers = append(closers, func() error { namingClient.CloseClient(); return nil })

		if d, e := nacosimpl.NewDiscoverer(namingClient, nacosimpl.WithDiscovererGroup(group)); e != nil {
			nacosLog.Warn("create discoverer failed, degrading to cache/static", logx.ErrKey, e)
			status.Record("discoverer", e)
		} else {
			clientOpts = append(clientOpts, client.WithDiscoverer(d))
		}
		if s, e := nacosimpl.NewSubscriber(namingClient, nacosimpl.WithSubscriberGroup(group)); e != nil {
			nacosLog.Warn("create subscriber failed, degrading", logx.ErrKey, e)
			status.Record("subscriber", e)
		} else {
			clientOpts = append(clientOpts, client.WithSubscriber(s))
		}
		if r, e := nacosimpl.NewRegistrar(namingClient, nacosimpl.WithRegistrarGroup(group)); e != nil {
			nacosLog.Warn("create registrar failed, degrading", logx.ErrKey, e)
			status.Record("registrar", e)
		} else {
			clientOpts = append(clientOpts, client.WithRegistrar(r))
		}
	}

	configClient, err := nacospkg.NewConfigClient(cfg)
	if err != nil {
		nacosLog.Warn("create config client failed, will use local config", logx.ErrKey, err)
		status.Record("config client", err)
		return clientOpts, closers, status
	}
	if cs, e := nacosimpl.NewConfigStore(configClient); e != nil {
		nacosLog.Warn("create config store failed, degrading to local config", logx.ErrKey, e)
		status.Record("config store", e)
	} else {
		clientOpts = append(clientOpts, client.WithConfigStore(cs))
	}
	// SDK 的 CloseClient() 无错误返回（nacos-sdk-go v2 契约）——以闭包补
	// nil 适配 ProviderFunc 的 []func() error 错误通道（错误不吞）。
	closers = append(closers, func() error { configClient.CloseClient(); return nil })

	return clientOpts, closers, status
}
