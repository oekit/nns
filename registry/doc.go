// Package registry 提供 nns 服务（反）注册胶水的框架无关单源：
// RegisterCore 承载 defaultWeight / defaultServiceName / 单次预算配置与
// 「服务名三级兜底 → 实例构造 → mock/降级门控 → 预算化 (反)注册」的公共骨架。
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
// 与发现侧先例对齐：resolver 的公共骨架此前已收口到
// [github.com/oekit/registry/sdbridge].ResolverCore；本包是注册侧的对应物。
// 位于 nns 仓而非 registry 仓的原因：下沉面引用 *nnsclient.ServiceClient
// （GetLocalService/Registrar/MockMode），registry 仓依赖 nns 会构成反向依赖。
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
// # 行为面说明（对齐两仓历史口径的刻意统一）
//
//   - 错误前缀统一为 "nns registry: ..."（原两仓分别用
//     "nns-hertz registry: " / "nns-kitex registry: "；调用方不应解析错误
//     文案，语义不变）
//   - 预算选项 d <= 0 的构造期 panic 文案统一为 "nns registry: ..." 前缀
//     （fail-fast 语义不变）
//   - mock 门控、三级服务名兜底链、预算缺省值（DefaultRegisterBudget 3s）、
//     权重缺省值（DefaultInstanceWeight 10）逐字保持两仓现行为
//
// # 用法（框架薄壳视角）
//
//	type Registry struct{ core *nnsregistry.RegisterCore }
//
//	func (r *Registry) Register(info *hregistry.Info) error {
//	    inst, err := r.core.BuildInstance(info.ServiceName, info.Addr, info.Weight, info.Tags)
//	    if err != nil {
//	        return err
//	    }
//	    return r.core.RegisterInstance(context.Background(), inst)
//	}
package registry
