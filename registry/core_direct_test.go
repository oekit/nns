package registry

// v0.14.0 直连形态（ereg.Registrar 接口 + 可选钩子）的收敛测试：钉住
// hertz/registry 与 kitex/registry/kitex 两仓直连薄壳下沉后的框架无关语义
// （治理审计 Lane-3 中#4）。ServiceClient 形态的并集回归在 core_test.go。

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	nnsclient "github.com/oekit/nns/client"
	ereg "github.com/oekit/registry"
	"github.com/oekit/registry/registrymocks"
)

func newDirectCore(opts ...RegisterOption) (*RegisterCore, *ctxRecordingRegistrar) {
	fr := &ctxRecordingRegistrar{}
	return NewRegisterCore(fr, opts...), fr
}

// newInitNameClient 构造已 LocalServiceInit 的 ServiceClient（第三级兜底
// 适配等价性测试用；与 core_test.go 链 2 用例同款装配）。
func newInitNameClient(t *testing.T) *nnsclient.ServiceClient {
	t.Helper()
	c := nnsclient.New(
		nnsclient.WithRegistrar(&registrymocks.Registrar{}),
		nnsclient.WithDiscoverer(&registrymocks.Discoverer{}),
		nnsclient.WithSubscriber(registrymocks.NewSubscriber()),
		nnsclient.WithConfigStore(registrymocks.NewConfigStore()),
	)
	t.Cleanup(func() { _ = c.Close(context.Background()) })
	if _, err := c.LocalServiceInit(context.Background(), "init-svc"); err != nil {
		t.Fatalf("LocalServiceInit: %v", err)
	}
	return c
}

// TestNewRegisterCore_DirectDefaults 直连形态缺省值：权重 DefaultInstanceWeight、
// 服务名兜底空（fail-closed）、错误前缀 "nns registry: "（#296 口径）。
func TestNewRegisterCore_DirectDefaults(t *testing.T) {
	core, _ := newDirectCore()
	if got := core.DefaultWeight(); got != int(ereg.DefaultInstanceWeight) {
		t.Errorf("DefaultWeight = %d, want %d (DefaultInstanceWeight)", got, int(ereg.DefaultInstanceWeight))
	}
	if got := core.DefaultServiceName(); got != "" {
		t.Errorf("DefaultServiceName = %q, want empty (fail-closed 缺省)", got)
	}
}

// TestNewRegisterCore_DirectForm_RegisterDeregister 直连形态注册/注销骨架：
// 预算化 (反)注册直达底层 registrar，无 mock/降级门控分支（reg 构造期固定
// 非 nil，mock 裁决——直连形态错误显式上抛不被吞）。
func TestNewRegisterCore_DirectForm_RegisterDeregister(t *testing.T) {
	fr := &registrymocks.Registrar{}
	core := NewRegisterCore(fr)
	inst, err := core.BuildInstance("direct-svc", testAddr(), 0, nil)
	if err != nil {
		t.Fatalf("BuildInstance: %v", err)
	}
	if err := core.RegisterInstance(context.Background(), inst); err != nil {
		t.Fatalf("RegisterInstance: %v", err)
	}
	if err := core.DeregisterInstance(context.Background(), inst); err != nil {
		t.Fatalf("DeregisterInstance: %v", err)
	}
	if len(fr.Registered) != 1 || len(fr.Deregistered) != 1 {
		t.Fatalf("calls: registered=%d deregistered=%d, want 1/1", len(fr.Registered), len(fr.Deregistered))
	}
}

// TestRegisterInstance_DirectForm_DefaultBudget 直连形态缺省 3s 预算
// （hertz #317 / kitex #191 的框架无关层）。
func TestRegisterInstance_DirectForm_DefaultBudget(t *testing.T) {
	core, fr := newDirectCore()
	inst, err := core.BuildInstance("budget-svc", testAddr(), 0, nil)
	if err != nil {
		t.Fatalf("BuildInstance: %v", err)
	}
	if err := core.RegisterInstance(context.Background(), inst); err != nil {
		t.Fatalf("RegisterInstance: %v", err)
	}
	if err := core.DeregisterInstance(context.Background(), inst); err != nil {
		t.Fatalf("DeregisterInstance: %v", err)
	}
	regCtx, deregCtx := fr.snapshot()
	if dl, ok := regCtx.Deadline(); !ok || dl.Before(time.Now()) || time.Until(dl) > 4*time.Second {
		t.Errorf("Register ctx deadline not in (0, 3s+slack] window, dl = %v, ok = %v", dl, ok)
	}
	if dl, ok := deregCtx.Deadline(); !ok || dl.Before(time.Now()) || time.Until(dl) > 4*time.Second {
		t.Errorf("Deregister ctx deadline not in (0, 3s+slack] window, dl = %v, ok = %v", dl, ok)
	}
}

// TestRegisterInstance_DirectForm_CustomBudget 直连形态自定义预算真实生效。
func TestRegisterInstance_DirectForm_CustomBudget(t *testing.T) {
	blk := &blockingRegistrar{delay: 5 * time.Second}
	core := NewRegisterCore(blk, WithRegisterTimeout(50*time.Millisecond), WithDeregisterTimeout(50*time.Millisecond))
	inst, err := core.BuildInstance("budget-svc", testAddr(), 0, nil)
	if err != nil {
		t.Fatalf("BuildInstance: %v", err)
	}
	start := time.Now()
	if err := core.RegisterInstance(context.Background(), inst); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Register err = %v, want context.DeadlineExceeded", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("Register took %v, budget not enforced", elapsed)
	}
	start = time.Now()
	if err := core.DeregisterInstance(context.Background(), inst); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Deregister err = %v, want context.DeadlineExceeded", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("Deregister took %v, budget not enforced", elapsed)
	}
}

// TestRegisterInstance_DirectForm_ErrorRaw 直连形态底层 registrar 错误原样
// 透传（无 mock 吞、无多余前缀——op 段包装留领域皮）。
func TestRegisterInstance_DirectForm_ErrorRaw(t *testing.T) {
	fr := &registrymocks.Registrar{RegErr: errors.New("register failed")}
	core := NewRegisterCore(fr)
	inst, err := core.BuildInstance("svc", testAddr(), 0, nil)
	if err != nil {
		t.Fatalf("BuildInstance: %v", err)
	}
	err = core.RegisterInstance(context.Background(), inst)
	if err == nil {
		t.Fatal("expected error from underlying registrar")
	}
	if !strings.Contains(err.Error(), "register failed") {
		t.Errorf("err = %v, want underlying registrar error verbatim", err)
	}
	if strings.Contains(err.Error(), "degraded") {
		t.Errorf("err = %v, direct form must not hit the degraded gate", err)
	}
}

// TestRegisterInstanceContext_DirectForm_CtxVerbatim 直连形态 caller-managed
// ctx 变体：ctx 原样透传且不叠加预算。
func TestRegisterInstanceContext_DirectForm_CtxVerbatim(t *testing.T) {
	core, fr := newDirectCore()
	inst, err := core.BuildInstance("ctx-svc", testAddr(), 0, nil)
	if err != nil {
		t.Fatalf("BuildInstance: %v", err)
	}
	type ctxKey struct{}
	ctx := context.WithValue(context.Background(), ctxKey{}, "v")
	if err := core.RegisterInstanceContext(ctx, inst); err != nil {
		t.Fatalf("RegisterInstanceContext: %v", err)
	}
	if err := core.DeregisterInstanceContext(ctx, inst); err != nil {
		t.Fatalf("DeregisterInstanceContext: %v", err)
	}
	regCtx, deregCtx := fr.snapshot()
	if got, _ := regCtx.Value(ctxKey{}).(string); got != "v" {
		t.Errorf("register ctx value = %q, want \"v\"", got)
	}
	if _, ok := regCtx.Deadline(); ok {
		t.Error("RegisterInstanceContext must not add a deadline (caller-managed ctx)")
	}
	if _, ok := deregCtx.Deadline(); ok {
		t.Error("DeregisterInstanceContext must not add a deadline (caller-managed ctx)")
	}
}

// TestWithRegistrarSource_LazyResolution source 钩子：registrar 逐次解析、
// 装配态可延迟到达（ServiceClient.Registrar 口径）；nil 钩子显式回退构造
// 入参 reg（Option 总则②）。
func TestWithRegistrarSource_LazyResolution(t *testing.T) {
	fr := &ctxRecordingRegistrar{}
	var current ereg.Registrar // nil 起步：装配延迟到达形态
	core := NewRegisterCore(nil, WithRegistrarSource(func() ereg.Registrar { return current }))
	inst, err := core.BuildInstance("lazy-svc", testAddr(), 0, nil)
	if err != nil {
		t.Fatalf("BuildInstance: %v", err)
	}
	if gateErr := core.RegisterInstance(context.Background(), inst); gateErr == nil {
		t.Error("unresolved registrar must hit the gate, not register silently")
	}
	current = fr // 装配到达
	if err = core.RegisterInstance(context.Background(), inst); err != nil {
		t.Fatalf("RegisterInstance after assembly: %v", err)
	}
	regCtx, _ := fr.snapshot()
	if regCtx == nil {
		t.Error("register must reach the resolved registrar")
	}

	// nil 钩子 = 显式回退构造入参（nil fn 不覆盖）
	core2, fr2 := newDirectCore(WithRegistrarSource(nil))
	inst2, err := core2.BuildInstance("fallback-svc", testAddr(), 0, nil)
	if err != nil {
		t.Fatalf("BuildInstance: %v", err)
	}
	if err = core2.RegisterInstance(context.Background(), inst2); err != nil {
		t.Fatalf("RegisterInstance with nil-hook fallback: %v", err)
	}
	if regCtx2, _ := fr2.snapshot(); regCtx2 == nil {
		t.Error("nil source hook must fall back to the constructor registrar")
	}
}

// TestWithMockGate_HookForm 钩子形态的 mock 门控（ServiceClient 形态语义在
// 框架无关层成立）：registrar 未装配 + mock → 静默跳过；未装配 + 非 mock →
// 降级显式报错（文案 = errPrefix + 历史正文后缀）。
func TestWithMockGate_HookForm(t *testing.T) {
	mockCore := NewRegisterCore(nil,
		WithRegistrarSource(func() ereg.Registrar { return nil }),
		WithMockGate(func() bool { return true }))
	inst, err := mockCore.BuildInstance("mock-svc", testAddr(), 0, nil)
	if err != nil {
		t.Fatalf("BuildInstance: %v", err)
	}
	if err = mockCore.RegisterInstance(context.Background(), inst); err != nil {
		t.Errorf("mock mode should be a silent no-op, got %v", err)
	}
	if err = mockCore.DeregisterInstance(context.Background(), inst); err != nil {
		t.Errorf("mock mode should be a silent no-op, got %v", err)
	}

	degradedCore := NewRegisterCore(nil,
		WithRegistrarSource(func() ereg.Registrar { return nil }),
		WithMockGate(func() bool { return false }))
	err = degradedCore.RegisterInstance(context.Background(), inst)
	if err == nil {
		t.Error("degraded (non-mock) core must fail loudly")
	}
	if !strings.Contains(err.Error(), "nns registry: registrar unavailable (degraded, not mock mode); service would be undiscoverable") {
		t.Errorf("degraded err = %v, want default-prefix historical text", err)
	}
	if err := degradedCore.DeregisterInstance(context.Background(), inst); err == nil ||
		!strings.Contains(err.Error(), "nns registry: registrar unavailable (degraded, not mock mode)") {
		t.Errorf("degraded deregister err = %v, want historical text", err)
	}
}

// TestWithMockGate_NilHookFallback nil mock 钩子 = 显式回退恒非 mock
// （直连形态缺省：门控分支不可达，mock 裁决）。
func TestWithMockGate_NilHookFallback(t *testing.T) {
	core := NewRegisterCore(nil,
		WithRegistrarSource(func() ereg.Registrar { return nil }),
		WithMockGate(nil))
	inst, err := core.BuildInstance("no-mock-svc", testAddr(), 0, nil)
	if err != nil {
		t.Fatalf("BuildInstance: %v", err)
	}
	if err := core.RegisterInstance(context.Background(), inst); err == nil {
		t.Error("nil mock hook must fall back to non-mock (degraded fails loudly)")
	}
}

// TestWithLocalServiceName_ThirdTier 第三级兜底钩子：显式 option 优先于
// 钩子名，钩子名优先于 fail-closed（三级链，hertz #336 / kitex #93 口径）。
func TestWithLocalServiceName_ThirdTier(t *testing.T) {
	// 钩子名兜底
	core, _ := newDirectCore(WithLocalServiceName(func() string { return "init-svc" }))
	inst, err := core.BuildInstance("", testAddr(), 0, nil)
	if err != nil {
		t.Fatalf("BuildInstance with hook-name fallback: %v", err)
	}
	if inst.Service != "init-svc" {
		t.Errorf("service = %q, want init-svc (hook 名兜底)", inst.Service)
	}
	// 显式 option 优先于钩子名
	core2, _ := newDirectCore(
		WithDefaultServiceName("opt-svc"),
		WithLocalServiceName(func() string { return "init-svc" }))
	inst2, err := core2.BuildInstance("", testAddr(), 0, nil)
	if err != nil {
		t.Fatalf("BuildInstance option-over-hook: %v", err)
	}
	if inst2.Service != "opt-svc" {
		t.Errorf("service = %q, want opt-svc (option 优先)", inst2.Service)
	}
	// 钩子名空串 = 第三级缺位，保持 fail-closed
	core3, _ := newDirectCore(WithLocalServiceName(func() string { return "" }))
	if _, err := core3.BuildInstance("", testAddr(), 0, nil); err == nil {
		t.Error("empty hook name must stay fail-closed")
	}
	// 直连形态无钩子 = 两级链，均空 fail-closed（直连薄壳历史行为）
	core4, _ := newDirectCore()
	if _, err := core4.BuildInstance("", testAddr(), 0, nil); err == nil {
		t.Error("direct form without fallback must stay fail-closed")
	}
}

// TestWithErrorPrefix_PrefixInjection 注入前缀参数化（nns#296「错误前缀统一
// 参数化」先例的直连形态承接）：预算选项 panic 文案、BuildInstance 包装随
// errPrefix 拼装——直连薄壳注入领域前缀后与各自历史文案逐字一致；空串
// 显式回退缺省值（Option 总则②）。
func TestWithErrorPrefix_PrefixInjection(t *testing.T) {
	// 选项 panic 文案：直连薄壳注入 "hertz registry: " 后与历史文案逐字一致
	core, _ := newDirectCore(WithErrorPrefix("hertz registry: "))
	func() {
		defer func() {
			p := recover()
			if p == nil {
				t.Fatal("WithRegisterTimeout(0) must panic (fail-fast)")
			}
			msg, ok := p.(string)
			if !ok || !strings.HasPrefix(msg, "hertz registry: WithRegisterTimeout requires d > 0, got ") {
				t.Errorf("panic = %v, want \"hertz registry: WithRegisterTimeout requires d > 0, got ...\"", p)
			}
		}()
		WithRegisterTimeout(0)(core)
	}()
	func() {
		defer func() {
			p := recover()
			if p == nil {
				t.Fatal("WithDeregisterTimeout(-1s) must panic (fail-fast)")
			}
			msg, ok := p.(string)
			if !ok || !strings.HasPrefix(msg, "hertz registry: WithDeregisterTimeout requires d > 0, got ") {
				t.Errorf("panic = %v, want \"hertz registry: WithDeregisterTimeout requires d > 0, got ...\"", p)
			}
		}()
		WithDeregisterTimeout(-time.Second)(core)
	}()

	// BuildInstance 包装随注入前缀
	inst, err := core.BuildInstance("", testAddr(), 0, nil)
	if err == nil {
		t.Fatal("empty name without fallback must fail (fail-closed)")
	}
	_ = inst
	if !strings.Contains(err.Error(), "hertz registry: registry: service name is empty") {
		t.Errorf("err = %v, want injected-prefix build wrap", err)
	}

	// 空串前缀 = 显式回退缺省值（"nns registry: "）
	core2, _ := newDirectCore(WithErrorPrefix(""))
	if _, err := core2.BuildInstance("", testAddr(), 0, nil); err == nil ||
		!strings.Contains(err.Error(), "nns registry: registry: service name is empty") {
		t.Errorf("err = %v, want default-prefix build wrap after empty-string fallback", err)
	}

	// 前缀变体归一化（"hertz registry" / "hertz registry:" 均归一为 ": " 结尾，
	// 不拼出 ":: " 双冒号文案）
	for _, variant := range []string{"hertz registry", "hertz registry:"} {
		coreV, _ := newDirectCore(WithErrorPrefix(variant))
		func() {
			defer func() {
				p := recover()
				msg, ok := p.(string)
				if !ok || !strings.HasPrefix(msg, "hertz registry: WithRegisterTimeout requires d > 0") {
					t.Errorf("prefix %q panic = %v, want normalized text", variant, p)
				}
			}()
			WithRegisterTimeout(0)(coreV)
		}()
	}
}

// TestNewRegisterCore_NilRegistrar_PanicText 直连形态 nil registrar 兜底
// panic 文案随 errPrefix（薄壳预检缺位时的兜底形态）。
func TestNewRegisterCore_NilRegistrar_PanicText(t *testing.T) {
	defer func() {
		p := recover()
		msg, ok := p.(string)
		if !ok || msg != "nns registry: NewRegisterCore requires non-nil registrar" {
			t.Errorf("panic = %v, want backstop text", p)
		}
	}()
	NewRegisterCore(nil)
}

// TestNewServiceClientCore_HookEquivalence ServiceClient 形态经适配缝与钩子
// 形态等价：Init 声明名第三级兜底可达（GetLocalService → WithLocalServiceName
// 适配），mock/降级门控按 client 状态逐次判定。
func TestNewServiceClientCore_HookEquivalence(t *testing.T) {
	c := newInitNameClient(t)
	core := NewServiceClientCore(c)
	inst, err := core.BuildInstance("", testAddr(), 0, nil)
	if err != nil {
		t.Fatalf("BuildInstance with init-name fallback: %v", err)
	}
	if inst.Service != "init-svc" {
		t.Errorf("service = %q, want init-svc (GetLocalService 适配)", inst.Service)
	}
}
