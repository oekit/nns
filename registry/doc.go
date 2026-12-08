// Package registry 提供服务（反）注册胶水的框架无关、来源无关单源：
// RegisterCore 承载 defaultWeight / defaultServiceName / 单次预算配置与
// 「服务名兜底链 → 实例构造 → mock/降级门控 → 预算化 (反)注册」的公共骨架。
//
// # 治理背景（nns registry 下沉）
//
// hertz 仓（github.com/oekit/hertz/nns/registry.go）与 kitex 仓
// （github.com/oekit/kitex/nns/kitex/registry.go）各持有一套近重复的 nns
// 注册表胶水：8 个同名函数中 WithDefaultWeight / WithDefaultServiceName /
// WithRegisterTimeout / WithDeregisterTimeout / resolveServiceName 逐字相同，
// NewRegistry / Register / Deregister 因框架类型（Hertz [hregistry.Info] 与
// Kitex registry.Info、各自 Registry 接口满足）不能盲并。本包收口其中的
// 框架无关面；框架特化部分（Info 转换、接口满足、ctx 变体扩展点）留在各
// 框架仓薄壳，经本包承接。
//
// v0.14.0 下探一层（治理审计 Lane-3 中#4，nns#296 的续篇）：#296 首发时
// 构造签名硬绑 *nnsclient.ServiceClient，把 ereg.Registrar 直连形态
// （hertz/registry 与 kitex/registry/kitex 两仓 ~140 行逐字孪生）排除在
// 单源外。本版构造入参放宽为 [ereg.Registrar] 接口 + 可选钩子
// （[NewRegisterCore] 直连形态 / [NewServiceClientCore] 适配缝），四个直连
// 薄壳自此共享同一选项类型（RegisterOption）与执行骨架。
//
// 与发现侧先例对齐：resolver 的公共骨架此前已收口到
// [github.com/oekit/registry/sdbridge].ResolverCore；本包是注册侧的对应物
// （接口形态对称）。位于 nns 仓而非 registry 仓的原因：ServiceClient 适配缝
// （[NewServiceClientCore]，GetLocalService/Registrar/MockMode → 钩子）仍在
// 本包，registry 仓依赖 nns 会构成反向依赖。
//
// # 为什么是根模块子包而不是嵌套模块
//
// nacos 嵌套模块（github.com/oekit/nns/nacos）先例的动因是重依赖隔离
// （nacos-sdk-go v2 拖 60+ 第三方模块）。本下沉面的 import 闭包 = 本模块
// client/ + github.com/oekit/registry（v0.9.0 起即含 ToInstance/
// RegisterWithBudget/DeregisterWithBudget/DefaultRegisterBudget）+
// github.com/oekit/pkg/errors，全部是根 go.mod 既有 require——零新增模块、
// 根仓「零第三方依赖（0 indirect）」纪律不破，嵌套模块只有独立发版成本而
// 无隔离收益，故不设嵌套模块。
//
// # 行为面说明（对齐各薄壳历史口径的刻意统一）
//
//   - 错误前缀经 [WithErrorPrefix] 参数化（nns#296 先例）：缺省
//     "nns registry: ..."（ServiceClient 形态，#296 口径零变化）；直连薄壳
//     注入 "hertz registry: "/"kitex registry: "，各自历史错误/panic 文案
//     逐字保留（调用方不应解析错误文案，语义不变）
//   - 服务名兜底链与 mock/降级门控薄委托 registry/sdbridge 的同名导出
//     （[github.com/oekit/registry/sdbridge].ResolveServiceName /
//     ApplyRegistrar，registry#291 收编）：本包不再保留两份逐字副本，仅保留
//     「mock 门控惰性求值」的最小适配（sdbridge 的 mockMode 是立即求值
//     bool，本包历史语义只在 registrar 未装配时触碰钩子）
//   - 预算选项 d <= 0 的构造期 panic 文案随 errPrefix 前缀化（fail-fast
//     语义不变）
//   - mock 门控（ServiceClient 形态）、服务名兜底链、预算缺省值
//     （DefaultRegisterBudget 3s）、权重缺省值（DefaultInstanceWeight 10）
//     逐字保持各薄壳现行为；直连形态无 mock（裁决见
//     [RegisterCore] 文档——registrar 构造期固定非 nil，门控分支不可达，
//     不给纯适配器新增「静默吞注册」开关）
//
// # 用法（框架薄壳视角）
//
// 直连形态（hertz/registry、kitex/registry/kitex）：
//
//	type Registry struct{ core *nnsregistry.RegisterCore }
//
//	func NewRegistry(reg ereg.Registrar, opts ...RegistryOption) *Registry {
//	    sdbridge.EnsureNotNil(reg, "hertz: NewRegistry", "registrar")
//	    core := nnsregistry.NewRegisterCore(reg,
//	        append([]nnsregistry.RegisterOption{nnsregistry.WithErrorPrefix("hertz registry: ")}, opts...)...)
//	    return &Registry{core: core}
//	}
//
// ServiceClient 形态（hertz/nns、kitex/nns）：
//
//	core := nnsregistry.NewServiceClientCore(c, opts...)
//
// 生命周期: Stable
package registry
