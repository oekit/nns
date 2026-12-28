package registry

import (
	"context"
	"fmt"
	"net"
	"reflect"
	"strings"
	"time"

	nnsclient "github.com/oekit/nns/client"
	pkgerrors "github.com/oekit/pkg/errors"
	ereg "github.com/oekit/registry"
	"github.com/oekit/registry/sdbridge"
)

// 降级文案后缀（hertz/nns #217 收敛后的历史正文逐字保留，前缀经
// [RegisterCore.errPrefix] 拼装）：register 路径附「服务不可被发现」说明，
// deregister 路径为历史短文案。mock 模式静默跳过不经过本文案。
const (
	degradedRegisterSuffix   = "registrar unavailable (degraded, not mock mode); service would be undiscoverable"
	degradedDeregisterSuffix = "registrar unavailable (degraded, not mock mode)"

	// defaultErrPrefix 是 errPrefix 的缺省值（nns#296 口径）：ServiceClient
	// 形态（[NewServiceClientCore]）的错误/panic 文案与本值拼装后与下沉时
	// 逐字一致；直连薄壳经 [WithErrorPrefix] 注入各自领域前缀后拼出各自
	// 历史文案（错误前缀参数化，nns#296 先例的直连形态承接）。
	defaultErrPrefix = "nns registry: "
)

// RegisterCore 是服务（反）注册胶水的框架无关、来源无关单源：四个框架薄壳
// 共享的配置面（权重兜底、服务名兜底、单次预算）与执行骨架（实例构造、
// mock/降级门控、预算化 (反)注册）。
//
// v0.14.0 下探一层（治理审计 Lane-3 中#4，nns#296 的续篇）：#296 首发时
// 构造签名硬绑 *nnsclient.ServiceClient，把 ereg.Registrar 直连形态
// （hertz/registry 与 kitex/registry/kitex 两仓 ~140 行逐字孪生）排除在
// 单源外。本版构造入参放宽为 [ereg.Registrar] 接口 + 可选钩子，与发现侧
// 单源 [sdbridge.ResolverCore] 的接口形态对称：
//
//	直连形态           NewRegisterCore(reg, opts...)：reg 构造期固定，nil 构造期 panic
//	ServiceClient 形态 NewServiceClientCore(c, opts...)：client 三面经钩子适配
//
// 可选钩子（缺省安全：nil 钩子 = 显式回退缺省行为，Option 总则②）：
//
//	WithRegistrarSource(fn)   逐次解析 registrar（ServiceClient.Registrar 口径，
//	                          装配态可延迟到达；nil = 用构造入参 reg）
//	WithMockGate(fn)          mock 门控（ServiceClient.MockMode 口径；nil = 恒非 mock）
//	WithLocalServiceName(fn)  服务名第三级兜底（GetLocalService 快照口径；
//	                          nil = 无第三级，直连形态两级兜底链）
//
// 配置面字段语义与历史 Registry 结构逐字段一致：
//
//	defaultWeight      框架 Info.Weight<=0 时的兜底权重（缺省 ereg.DefaultInstanceWeight）
//	defaultServiceName 框架 Info.ServiceName 为空串时的兜底服务名（缺省空 = fail-closed）
//	registerTimeout    Register 单次预算（缺省 sdbridge.DefaultRegisterBudget）
//	deregisterTimeout  Deregister 单次预算（缺省 sdbridge.DefaultRegisterBudget）
//	errPrefix          错误/panic 前缀（缺省 "nns registry: "，#296 口径；
//	                   直连薄壳注入 "hertz registry: "/"kitex registry: "）
//
// 框架 Info 类型与 (反)注册错误包装不进入本包——薄壳把框架 Info 转为
// ereg.Instance（可经 [RegisterCore.BuildInstance]，直连薄壳的自留转换经
// [RegisterCore.DefaultWeight]/[RegisterCore.DefaultServiceName] 读兜底面），
// 再走 RegisterInstance/DeregisterInstance（错误原样透传，op 段包装留领域皮）。
//
// # mock 裁决（直连形态无 mock，单源后不补齐）
//
// 直连形态的 registrar 构造期固定且经 nil 校验保证非 nil，不存在
// ServiceClient 生命周期里的「registrar 未装配」中间态，mock/降级门控分支
// 对直连形态不可达——这是裁决而非遗漏：给纯适配器补 mock 等于新增「静默吞
// 注册」开关（直连用户显式传入 registrar，注册失败就该报错；静默跳过是
// 新错误形态，违反直连消费方零 breaking 红线）。mock 门控语义随钩子保留在
// ServiceClient 形态（[WithMockGate]，由 [NewServiceClientCore] 注入）。
type RegisterCore struct {
	reg                ereg.Registrar
	registrarFn        func() ereg.Registrar
	mockModeFn         func() bool
	localServiceNameFn func() string
	defaultWeight      int
	defaultServiceName string
	registerTimeout    time.Duration
	deregisterTimeout  time.Duration
	errPrefix          string
}

// RegisterOption 是 RegisterCore 两个构造缝的配置选项函数类型
// （org 硬规则：XxxOption 命名，禁止裸 Option）。各框架薄壳经类型别名
// （RegistryOption = RegisterOption）转发本选项集，消费方 import 面与
// 调用面零变化。
type RegisterOption func(*RegisterCore)

// NewRegisterCore 创建直连形态的注册胶水核心：reg 为框架无关
// [ereg.Registrar]（hertz/registry、kitex/registry/kitex 两仓薄壳的收敛缝，
// nns#296 未能覆盖的直连孪生自此并入单源）。
//
// reg 为 nil 且未配 [WithRegistrarSource] 钩子时构造期 panic fail-fast
// （两仓 NewRegistry 的 nil registrar 口径上移；框架薄壳保留各自历史 panic
// 文案的 EnsureNotNil 预检，本层兜底防绕过）。缺省值与两仓现行为一致：
// 权重 ereg.DefaultInstanceWeight、(反)注册预算 sdbridge.DefaultRegisterBudget、
// 错误前缀 "nns registry: "（直连薄壳经 [WithErrorPrefix] 注入领域前缀，
// 历史文案逐字保留）。
func NewRegisterCore(reg ereg.Registrar, opts ...RegisterOption) *RegisterCore {
	return newCore(reg, opts...)
}

// NewServiceClientCore 创建 ServiceClient 形态的注册胶水核心：把
// *nnsclient.ServiceClient 的三面适配成接口形态（v0.13.0 首发的
// NewRegisterCore(client, ...) 的 ServiceClient 语义逐字迁移至此适配缝；
// hertz/nns 与 kitex/nns 的调用点）：
//
//	c.Registrar()       → [WithRegistrarSource]（逐次解析，装配态可延迟到达）
//	c.MockMode()        → [WithMockGate]（mock 门控）
//	c.GetLocalService() → [WithLocalServiceName]（服务名第三级兜底，快照口径）
//
// c 为 nil 时构造期 panic fail-fast（框架薄壳保留各自历史 panic 文案的
// 预检——类型化 nil 指针装箱进 any 后 == nil 恒为 false 的坑见 hertz/nns
// NewRegistry 文档，EnsureNotNil 不适用于该形态；本层兜底防绕过）。
func NewServiceClientCore(c *nnsclient.ServiceClient, opts ...RegisterOption) *RegisterCore {
	if c == nil {
		panic(defaultErrPrefix + "NewServiceClientCore requires non-nil client")
	}
	return newCore(c.Registrar(), append([]RegisterOption{
		WithRegistrarSource(c.Registrar),
		WithMockGate(c.MockMode),
		WithLocalServiceName(func() string {
			if ls := c.GetLocalService(); ls != nil {
				return ls.ServiceName.FullName
			}
			return ""
		}),
	}, opts...)...)
}

// newCore 是两个构造缝的共享装配段：先灌缺省值，再按序应用选项（前缀选项
// 先注入则后续选项 panic 文案随之——直连薄壳构造前置注入保证确定性），最后
// nil registrar 兜底校验（无 source 钩子时直连形态必须持有非 nil registrar）。
func newCore(reg ereg.Registrar, opts ...RegisterOption) *RegisterCore {
	core := &RegisterCore{
		reg:               reg,
		defaultWeight:     int(ereg.DefaultInstanceWeight),
		registerTimeout:   sdbridge.DefaultRegisterBudget,
		deregisterTimeout: sdbridge.DefaultRegisterBudget,
		errPrefix:         defaultErrPrefix,
	}
	for _, opt := range opts {
		opt(core)
	}
	if core.registrarFn == nil && isNilRegistrar(core.reg) {
		panic(core.errPrefix + "NewRegisterCore requires non-nil registrar")
	}
	return core
}

// WithRegistrarSource 注入逐次解析 registrar 的钩子（ServiceClient.Registrar
// 口径：装配态可延迟到达，门控按当次调用时点判定）。fn 为 nil 时显式回退
// 构造入参 reg（Option 总则②）。直连形态不使用本钩子（reg 构造期固定非
// nil，见 RegisterCore mock 裁决）。
func WithRegistrarSource(fn func() ereg.Registrar) RegisterOption {
	return func(c *RegisterCore) {
		if fn == nil {
			return
		}
		c.registrarFn = fn
	}
}

// WithMockGate 注入 mock 门控钩子（ServiceClient.MockMode 口径）：registrar
// 解析为 nil 且门控为真时静默跳过（不调 apply，返回 nil），门控为假时降级
// 显式报错（[RegisterCore.applyRegistrar]）。fn 为 nil 时显式回退恒非 mock
// （直连形态的无钩子缺省：门控分支不可达）。
func WithMockGate(fn func() bool) RegisterOption {
	return func(c *RegisterCore) {
		if fn == nil {
			return
		}
		c.mockModeFn = fn
	}
}

// WithLocalServiceName 注入服务名第三级兜底钩子（ServiceClient
// GetLocalService 快照口径：Init 声明的自身服务名，hertz #336 / kitex #93
// 三级兜底链的末级）。fn 为 nil 时显式回退两级兜底链（显式
// [WithDefaultServiceName] → fail-closed，直连形态缺省）。
func WithLocalServiceName(fn func() string) RegisterOption {
	return func(c *RegisterCore) {
		if fn == nil {
			return
		}
		c.localServiceNameFn = fn
	}
}

// WithErrorPrefix 注入错误/panic 前缀（nns#296「错误前缀统一参数化」先例的
// 直连形态承接）：缺省 "nns registry: "（ServiceClient 形态零变化）；直连
// 薄壳注入各自历史前缀（"hertz registry: "/"kitex registry: "），四个预算
// 选项的 panic 文案、降级文案与 [RegisterCore.BuildInstance] 包装随之拼出
// 与两仓历史逐字一致的文案。prefix 为空串时显式回退缺省值（Option 总则②；
// 裸奔的错误文案会把根因埋进无前缀形态，不作合法配置）。前缀归一化为
// ": " 结尾（拼接语义的约定形态；"hertz registry"/"hertz registry:" 等变体
// 同样归一，避免拼出 ":: " 双冒号文案）。
func WithErrorPrefix(prefix string) RegisterOption {
	return func(c *RegisterCore) {
		if prefix == "" {
			return
		}
		c.errPrefix = strings.TrimRight(prefix, ": ") + ": "
	}
}

// WithDefaultWeight 设置当框架 Info.Weight 为 0 时使用的默认权重
// （四薄壳同名选项的单源收口；hertz/kitex 直连形态 v0.14.0 并入）。
func WithDefaultWeight(w int) RegisterOption {
	return func(c *RegisterCore) { c.defaultWeight = w }
}

// WithDefaultServiceName 设置框架 Info.ServiceName 为空串时的兜底服务名，
// 优先于 [WithLocalServiceName] 钩子（ServiceClient 形态 Init 声明的自身
// 服务名）。均为空时保持 fail-closed（[sdbridge.ToInstance] 对空名硬报错，
// 不静默注册空名）。
func WithDefaultServiceName(name string) RegisterOption {
	return func(c *RegisterCore) { c.defaultServiceName = name }
}

// WithRegisterTimeout 设置 Register 的单次预算（#191/#212/#317/#336 统一口径）。
// 缺省 [sdbridge.DefaultRegisterBudget]。d <= 0 构造期 panic（fail-fast：
// 预算是防拖死启动/关停序列的护栏，非法值静默接受等于没护栏）；panic 文案
// 经 errPrefix 前缀化——直连薄壳注入领域前缀后与各自历史文案逐字一致。
func WithRegisterTimeout(d time.Duration) RegisterOption {
	return func(c *RegisterCore) {
		if d <= 0 {
			panic(fmt.Sprintf("%sWithRegisterTimeout requires d > 0, got %v", c.errPrefix, d))
		}
		c.registerTimeout = d
	}
}

// WithDeregisterTimeout 设置 Deregister 的单次预算。语义与约束同
// [WithRegisterTimeout]；本预算应小于 bootstrap 给关停 closer 的超时——
// 跨地域注册中心/慢网络下缺省 3s 不够时由此调宽。
func WithDeregisterTimeout(d time.Duration) RegisterOption {
	return func(c *RegisterCore) {
		if d <= 0 {
			panic(fmt.Sprintf("%sWithDeregisterTimeout requires d > 0, got %v", c.errPrefix, d))
		}
		c.deregisterTimeout = d
	}
}

// DefaultWeight 返回当前兜底权重（供框架薄壳的 Info 转换与诊断读取；
// 经 [RegisterCore.BuildInstance] 的路径已自动应用）。
func (c *RegisterCore) DefaultWeight() int {
	return c.defaultWeight
}

// DefaultServiceName 返回当前兜底服务名（直连形态并入时新增：直连薄壳的
// Info 转换留领域皮，经本访问器读兜底名，不再自持字段副本分叉配置面）。
func (c *RegisterCore) DefaultServiceName() string {
	return c.defaultServiceName
}

// BuildInstance 把框架侧的服务描述转为 ereg.Instance（两仓 buildInstance/
// 内联转换段的单源收口）：serviceName 为空走兜底链（显式
// [WithDefaultServiceName] → [WithLocalServiceName] 钩子；直连形态无钩子
// 即两级链）；weight<=0 由 defaultWeight 兜底；tags 原样保留。addr 不可
// 解析或服务名兜底后仍为空时返回错误（fail-closed），错误经 errPrefix
// 包装（直连薄壳注入领域前缀后与历史前缀口径一致）。
func (c *RegisterCore) BuildInstance(serviceName string, addr net.Addr, weight int, tags map[string]string) (ereg.Instance, error) {
	inst, err := sdbridge.ToInstance(c.resolveServiceName(serviceName), addr, weight, c.defaultWeight, tags)
	if err != nil {
		return ereg.Instance{}, pkgerrors.Wrapf(err, strings.TrimSuffix(c.errPrefix, ": "))
	}
	return inst, nil
}

// RegisterInstance 注册实例：先过 mock/降级门控（registrar 未装配时 mock
// 模式静默跳过、非 mock 降级显式报错），再带单次预算调用底层 Registrar
// （[sdbridge.RegisterWithBudget]：ctx 自带更早 deadline 时以调用方为准）。
//
// 框架无 ctx 形参的 Registry 接口路径传 context.Background()；需要显式
// 取消/超时的调用方用 [RegisterCore.RegisterInstanceContext]。底层错误
// 原样透传不加前缀——op 段包装（"hertz registry: register %s" 等）留领域皮。
func (c *RegisterCore) RegisterInstance(ctx context.Context, inst ereg.Instance) error {
	return c.applyRegistrar(degradedRegisterSuffix, func(reg ereg.Registrar) error {
		return sdbridge.RegisterWithBudget(ctx, reg, inst, c.registerTimeout)
	})
}

// DeregisterInstance 注销实例：门控与预算语义同 [RegisterCore.RegisterInstance]
// （预算走 deregisterTimeout，覆盖优雅关停路径）。
func (c *RegisterCore) DeregisterInstance(ctx context.Context, inst ereg.Instance) error {
	return c.applyRegistrar(degradedDeregisterSuffix, func(reg ereg.Registrar) error {
		return sdbridge.DeregisterWithBudget(ctx, reg, inst, c.deregisterTimeout)
	})
}

// RegisterInstanceContext 与 [RegisterCore.RegisterInstance] 同门控，但 ctx
// 完全由调用方管理（透传直调，不叠加预算）——承接 Hertz 薄壳
// RegisterContext/DeregisterContext 扩展点的历史语义：显式传 ctx 的调用方
// 自己负责取消/超时。
func (c *RegisterCore) RegisterInstanceContext(ctx context.Context, inst ereg.Instance) error {
	return c.applyRegistrar(degradedRegisterSuffix, func(reg ereg.Registrar) error {
		return reg.Register(ctx, inst)
	})
}

// DeregisterInstanceContext 与 [RegisterCore.RegisterInstanceContext] 对称
// （注销侧的 caller-managed ctx 变体）。
func (c *RegisterCore) DeregisterInstanceContext(ctx context.Context, inst ereg.Instance) error {
	return c.applyRegistrar(degradedDeregisterSuffix, func(reg ereg.Registrar) error {
		return reg.Deregister(ctx, inst)
	})
}

// resolveServiceName 对空服务名兜底链（hertz #336 / kitex #93 口径）：
// 显式 WithDefaultServiceName → WithLocalServiceName 钩子（ServiceClient
// 形态的 Init 声明名；直连形态无钩子即两级链）。均为空时返回空串
// （保持 fail-closed，由 ToInstance 硬报错）。
//
// registry#291 收编后本函数是 [sdbridge.ResolveServiceName] 的薄委托（原
// 12 行本地副本删除）：兜底链语义逐字一致，含 nil 钩子安全与均空
// fail-closed。差异点仅为取值来源——本包的配置面字段/钩子经入参传入，
// sdbridge 不能反向依赖 nns（见包文档「为什么是根模块子包」）。
func (c *RegisterCore) resolveServiceName(name string) string {
	return sdbridge.ResolveServiceName(name, c.defaultServiceName, c.localServiceNameFn)
}

// currentRegistrar 解析当次调用生效的 registrar：有 source 钩子（ServiceClient
// 形态）逐次解析（装配态可延迟到达）；直连形态恒用构造期固定的 reg。
func (c *RegisterCore) currentRegistrar() ereg.Registrar {
	if c.registrarFn != nil {
		return c.registrarFn()
	}
	return c.reg
}

// mockGate 解析当次 mock 门控：无钩子恒非 mock（直连形态缺省，门控分支
// 不可达——reg 构造期非 nil）。
func (c *RegisterCore) mockGate() bool {
	if c.mockModeFn != nil {
		return c.mockModeFn()
	}
	return false
}

// applyRegistrar 解析当前生效的 registrar 并执行 apply（hertz #217 收敛段
// 上移单源，v0.14.0 起按钩子形态生效）：registrar 解析为 nil 时按 mock 口径
// 收敛——mock 模式静默跳过（不调 apply，返回 nil），非 mock 降级（启动时
// 注册中心不可达）静默放行会让服务「正常启动但永不可被发现」且无当次调用
// 信号——显式报错对齐 bootstrap Register 失败即回滚的行为（降级文案 =
// errPrefix + 历史正文后缀，register/deregister 各自保持历史全文）。
//
// registry#291 收编后门控分支是 [sdbridge.ApplyRegistrar] 的薄委托（原
// 10 行本地副本删除）。本函数保留的适配层（不改 sdbridge 公开契约）：
//   - mock 门控惰性求值：sdbridge 的 mockMode 是立即求值的 bool 入参，而
//     本包历史语义只在 registrar 未装配时调用 mockGate 钩子（registrar
//     在场不触碰 ServiceClient 状态，钩子可能有副作用/成本）；故仅在 nil
//     分支内取值，观测行为逐字保持。
//   - 降级错误载体：由 sdbridge 的未导出 error 类型给出（此前为
//     pkgerrors.Newf = fmt.Errorf 的 *errors.errorString）；Error() 文案
//     逐字相同，本包从未承诺降级错误的 As/Is 可判定性，无消费方受影响。
func (c *RegisterCore) applyRegistrar(degradedSuffix string, apply func(reg ereg.Registrar) error) error {
	reg := c.currentRegistrar()
	var mockMode bool
	if isNilRegistrar(reg) {
		// typed-nil registrar 归一为无类型 nil 再交 sdbridge（#416）：否则
		// 门控分支被跳过，apply 回调在 typed-nil 接口上调用即裸 nil-deref。
		reg = nil
		mockMode = c.mockGate()
	}
	return sdbridge.ApplyRegistrar(reg, mockMode, c.errPrefix+degradedSuffix, apply)
}

// isNilRegistrar 判断 registrar 是否为 nil（含 typed-nil）：接口恒等判定
// 只挡无类型 nil，(*MyRegistrar)(nil) 会绕过 newCore/applyRegistrar 两层守卫
// 并在首次 Register/Deregister 上懒 nil-deref panic（#416）。
func isNilRegistrar(reg ereg.Registrar) bool {
	if reg == nil {
		return true
	}
	v := reflect.ValueOf(reg)
	switch v.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return v.IsNil()
	}
	return false
}
