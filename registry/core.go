package registry

import (
	"context"
	"fmt"
	"net"
	"time"

	nnsclient "github.com/oekit/nns/client"
	pkgerrors "github.com/oekit/pkg/errors"
	ereg "github.com/oekit/registry"
	"github.com/oekit/registry/sdbridge"
)

// 降级文案（hertz/nns #217 收敛后的历史正文逐字保留，前缀统一为
// "nns registry: "）：register 路径附「服务不可被发现」说明，deregister
// 路径为历史短文案。mock 模式静默跳过不经过本文案。
const (
	degradedRegisterMsg   = "nns registry: registrar unavailable (degraded, not mock mode); service would be undiscoverable"
	degradedDeregisterMsg = "nns registry: registrar unavailable (degraded, not mock mode)"
)

// RegisterCore 是 nns 服务（反）注册胶水的框架无关单源：Hertz/Kitex 薄壳
// 共享的配置面（权重兜底、服务名兜底、单次预算）与执行骨架（实例构造、
// mock/降级门控、预算化 (反)注册）。
//
// 各字段语义与两仓历史 Registry 结构逐字段一致：
//
//	defaultWeight      Info.Weight<=0 时的兜底权重（缺省 ereg.DefaultInstanceWeight）
//	defaultServiceName 框架 Info.ServiceName 为空串时的兜底服务名（缺省空 = fail-closed）
//	registerTimeout    Register 单次预算（缺省 sdbridge.DefaultRegisterBudget）
//	deregisterTimeout  Deregister 单次预算（缺省 sdbridge.DefaultRegisterBudget）
//
// 框架 Info 类型不进入本包——薄壳先用 [RegisterCore.BuildInstance] 把
// 框架 Info 转为 ereg.Instance，再走 RegisterInstance/DeregisterInstance。
type RegisterCore struct {
	client             *nnsclient.ServiceClient
	defaultWeight      int
	defaultServiceName string
	registerTimeout    time.Duration
	deregisterTimeout  time.Duration
}

// RegisterOption 是 [NewRegisterCore] 的配置选项函数类型
// （org 硬规则：XxxOption 命名，禁止裸 Option）。
type RegisterOption func(*RegisterCore)

// NewRegisterCore 创建框架无关的注册胶水核心。
//
// c 为 nil 时构造期 panic fail-fast（两仓 NewRegistry 的 nil client 口径
// 上移；框架薄壳保留各自历史 panic 文案的预检，本层兜底防绕过）。
// 缺省值与两仓现行为一致：权重 ereg.DefaultInstanceWeight、(反)注册预算
// sdbridge.DefaultRegisterBudget。
func NewRegisterCore(c *nnsclient.ServiceClient, opts ...RegisterOption) *RegisterCore {
	if c == nil {
		panic("nns registry: NewRegisterCore requires non-nil client")
	}
	core := &RegisterCore{
		client:            c,
		defaultWeight:     int(ereg.DefaultInstanceWeight),
		registerTimeout:   sdbridge.DefaultRegisterBudget,
		deregisterTimeout: sdbridge.DefaultRegisterBudget,
	}
	for _, opt := range opts {
		opt(core)
	}
	return core
}

// WithDefaultWeight 设置当框架 Info.Weight 为 0 时使用的默认权重
// （hertz/kitex 同名选项的单源收口）。
func WithDefaultWeight(w int) RegisterOption {
	return func(c *RegisterCore) { c.defaultWeight = w }
}

// WithDefaultServiceName 设置框架 Info.ServiceName 为空串时的兜底服务名，
// 优先于 ServiceClient Init 声明的自身服务名。均为空时保持 fail-closed
// （[sdbridge.ToInstance] 对空名硬报错，不静默注册空名）。
func WithDefaultServiceName(name string) RegisterOption {
	return func(c *RegisterCore) { c.defaultServiceName = name }
}

// WithRegisterTimeout 设置 Register 的单次预算（#212/#317/#336 统一口径）。
// 缺省 [sdbridge.DefaultRegisterBudget]。d <= 0 构造期 panic（fail-fast：
// 预算是防拖死启动/关停序列的护栏，非法值静默接受等于没护栏）。
func WithRegisterTimeout(d time.Duration) RegisterOption {
	return func(c *RegisterCore) {
		if d <= 0 {
			panic(fmt.Sprintf("nns registry: WithRegisterTimeout requires d > 0, got %v", d))
		}
		c.registerTimeout = d
	}
}

// WithDeregisterTimeout 设置 Deregister 的单次预算。语义与约束同
// [WithRegisterTimeout]；本预算应小于 bootstrap 给关停 closer 的超时。
func WithDeregisterTimeout(d time.Duration) RegisterOption {
	return func(c *RegisterCore) {
		if d <= 0 {
			panic(fmt.Sprintf("nns registry: WithDeregisterTimeout requires d > 0, got %v", d))
		}
		c.deregisterTimeout = d
	}
}

// DefaultWeight 返回当前兜底权重（供框架薄壳测试与诊断；注册路径经
// [RegisterCore.BuildInstance] 已自动应用）。
func (c *RegisterCore) DefaultWeight() int {
	return c.defaultWeight
}

// BuildInstance 把框架侧的服务描述转为 ereg.Instance（两仓 buildInstance/
// 内联转换段的单源收口）：serviceName 为空走三级兜底链（见
// resolveServiceName）；weight<=0 由 defaultWeight 兜底；tags 原样保留。
// addr 不可解析或服务名兜底后仍为空时返回错误（fail-closed）。
func (c *RegisterCore) BuildInstance(serviceName string, addr net.Addr, weight int, tags map[string]string) (ereg.Instance, error) {
	inst, err := sdbridge.ToInstance(c.resolveServiceName(serviceName), addr, weight, c.defaultWeight, tags)
	if err != nil {
		return ereg.Instance{}, pkgerrors.Wrapf(err, "nns registry")
	}
	return inst, nil
}

// RegisterInstance 注册实例：先过 mock/降级门控（Registrar 未装配时 mock
// 模式静默跳过、非 mock 降级显式报错），再带单次预算调用底层 Registrar
// （[sdbridge.RegisterWithBudget]：ctx 自带更早 deadline 时以调用方为准）。
//
// 框架无 ctx 形参的 Registry 接口路径传 context.Background()；需要显式
// 取消/超时的调用方用 [RegisterCore.RegisterInstanceContext]。
func (c *RegisterCore) RegisterInstance(ctx context.Context, inst ereg.Instance) error {
	return c.applyRegistrar(degradedRegisterMsg, func(reg ereg.Registrar) error {
		return sdbridge.RegisterWithBudget(ctx, reg, inst, c.registerTimeout)
	})
}

// DeregisterInstance 注销实例：门控与预算语义同 [RegisterCore.RegisterInstance]
// （预算走 DeregisterTimeout，覆盖优雅关停路径）。
func (c *RegisterCore) DeregisterInstance(ctx context.Context, inst ereg.Instance) error {
	return c.applyRegistrar(degradedDeregisterMsg, func(reg ereg.Registrar) error {
		return sdbridge.DeregisterWithBudget(ctx, reg, inst, c.deregisterTimeout)
	})
}

// RegisterInstanceContext 与 [RegisterCore.RegisterInstance] 同门控，但 ctx
// 完全由调用方管理（透传直调，不叠加预算）——承接 Hertz 薄壳
// RegisterContext/DeregisterContext 扩展点的历史语义：显式传 ctx 的调用方
// 自己负责取消/超时。
func (c *RegisterCore) RegisterInstanceContext(ctx context.Context, inst ereg.Instance) error {
	return c.applyRegistrar(degradedRegisterMsg, func(reg ereg.Registrar) error {
		return reg.Register(ctx, inst)
	})
}

// DeregisterInstanceContext 与 [RegisterCore.RegisterInstanceContext] 对称
// （注销侧的 caller-managed ctx 变体）。
func (c *RegisterCore) DeregisterInstanceContext(ctx context.Context, inst ereg.Instance) error {
	return c.applyRegistrar(degradedDeregisterMsg, func(reg ereg.Registrar) error {
		return reg.Deregister(ctx, inst)
	})
}

// resolveServiceName 对空服务名三级兜底（两仓逐字同款链，hertz #336 / kitex
// #93）：显式 WithDefaultServiceName → ServiceClient Init 声明的自身服务名
// （LocalServiceInit 记录，经 GetLocalService 可见）。均为空时返回空串
// （保持 fail-closed，由 ToInstance 硬报错）。
func (c *RegisterCore) resolveServiceName(name string) string {
	if name != "" {
		return name
	}
	if c.defaultServiceName != "" {
		return c.defaultServiceName
	}
	if ls := c.client.GetLocalService(); ls != nil {
		return ls.ServiceName.FullName
	}
	return ""
}

// applyRegistrar 解析当前生效的 registrar 并执行 apply（hertz #217 收敛段
// 上移单源）：Registrar()==nil 时按 mock 口径收敛——mock 模式静默跳过
// （不调 apply，返回 nil），非 mock 降级（启动时注册中心不可达）静默放行
// 会让服务「正常启动但永不可被发现」且无当次调用信号——显式报错对齐
// bootstrap Register 失败即回滚的行为（降级文案由调用方传入，register/
// deregister 各自保持历史全文）。
func (c *RegisterCore) applyRegistrar(degradedMsg string, apply func(reg ereg.Registrar) error) error {
	reg := c.client.Registrar()
	if reg == nil {
		if c.client.MockMode() {
			return nil // mock 模式：静默跳过
		}
		return pkgerrors.Newf("%s", degradedMsg)
	}
	return apply(reg)
}
