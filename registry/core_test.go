package registry

// nns registry 下沉单源的单测：钉住两仓历史口径（hertz/nns registry_test.go
// 与 kitex/nns/kitex registry_budget_test.go / registry_name_test.go 的并集
// 语义在框架无关层成立）。

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	nnsclient "github.com/oekit/nns/client"
	ereg "github.com/oekit/registry"
	"github.com/oekit/registry/registrymocks"
)

// ctxRecordingRegistrar 记录 Register/Deregister 收到的 ctx（钉预算与 ctx 透传）。
type ctxRecordingRegistrar struct {
	mu            sync.Mutex
	registerCtx   context.Context
	deregisterCtx context.Context
}

func (r *ctxRecordingRegistrar) Register(ctx context.Context, _ ereg.Instance) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.registerCtx = ctx
	return nil
}

func (r *ctxRecordingRegistrar) Deregister(ctx context.Context, _ ereg.Instance) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.deregisterCtx = ctx
	return nil
}

func (r *ctxRecordingRegistrar) snapshot() (context.Context, context.Context) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.registerCtx, r.deregisterCtx
}

// blockingRegistrar 阻塞到 ctx 到期或自身 delay——钉自定义预算真实生效。
type blockingRegistrar struct {
	delay time.Duration
}

func (b *blockingRegistrar) Register(ctx context.Context, _ ereg.Instance) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(b.delay):
		return nil
	}
}

func (b *blockingRegistrar) Deregister(ctx context.Context, _ ereg.Instance) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(b.delay):
		return nil
	}
}

func testAddr() net.Addr {
	return &net.TCPAddr{IP: net.ParseIP("10.0.0.1"), Port: 8080}
}

func newCapturingCore(t *testing.T, opts ...RegisterOption) (*RegisterCore, *ctxRecordingRegistrar) {
	t.Helper()
	fr := &ctxRecordingRegistrar{}
	c := nnsclient.New(nnsclient.WithRegistrar(fr))
	t.Cleanup(func() { _ = c.Close(context.Background()) })
	return NewServiceClientCore(c, opts...), fr
}

func mustPanic(t *testing.T, name string, fn func()) {
	t.Helper()
	defer func() {
		if recover() == nil {
			t.Errorf("%s must panic (fail-fast)", name)
		}
	}()
	fn()
}

// TestNewRegisterCore_NilRegistrarPanics 直连形态 nil registrar 构造期
// fail-fast（两仓 NewRegistry 的 nil 口径上移；薄壳先行 EnsureNotNil 预检，
// 本层兜底防绕过）。
func TestNewRegisterCore_NilRegistrarPanics(t *testing.T) {
	mustPanic(t, "NewRegisterCore(nil)", func() { NewRegisterCore(nil) })
}

// TestRegisterCore_TypedNilRegistrar 钉住 #416：接口恒等判定挡不住 typed-nil。
// (*ctxRecordingRegistrar)(nil) 必须与无类型 nil 同判——直连构造期 panic；
// 经 WithRegistrarSource 逐次解析出的 typed-nil 按「未装配」走 mock/降级
// 门控，不得把 typed-nil 交到 registrar 方法调用上懒 nil-deref。
func TestRegisterCore_TypedNilRegistrar(t *testing.T) {
	var typedNil *ctxRecordingRegistrar

	t.Run("direct construction panics", func(t *testing.T) {
		mustPanic(t, "NewRegisterCore(typed-nil)", func() { NewRegisterCore(typedNil) })
	})

	source := func() ereg.Registrar { return typedNil }

	t.Run("source typed-nil skips in mock mode", func(t *testing.T) {
		core := NewRegisterCore(nil, WithRegistrarSource(source), WithMockGate(func() bool { return true }))
		if err := core.RegisterInstance(context.Background(), ereg.Instance{}); err != nil {
			t.Fatalf("mock mode with typed-nil source: err = %v, want nil (skip)", err)
		}
	})

	t.Run("source typed-nil degrades when not mock", func(t *testing.T) {
		core := NewRegisterCore(nil, WithRegistrarSource(source), WithMockGate(func() bool { return false }))
		if err := core.RegisterInstance(context.Background(), ereg.Instance{}); err == nil {
			t.Fatal("non-mock typed-nil source must degrade with explicit error")
		}
	})
}

// TestNewServiceClientCore_NilClientPanics ServiceClient 形态 nil client
// 构造期 fail-fast（原 NewRegisterCore(nil client) 口径迁移至适配缝）。
func TestNewServiceClientCore_NilClientPanics(t *testing.T) {
	mustPanic(t, "NewServiceClientCore(nil)", func() { NewServiceClientCore(nil) })
}

func TestNewRegisterCore_Defaults(t *testing.T) {
	core, _ := newCapturingCore(t)
	if got := core.DefaultWeight(); got != int(ereg.DefaultInstanceWeight) {
		t.Errorf("DefaultWeight = %d, want %d (DefaultInstanceWeight)", got, int(ereg.DefaultInstanceWeight))
	}
}

func TestTimeoutOptions_FailFast(t *testing.T) {
	core, _ := newCapturingCore(t)
	mustPanic(t, "WithRegisterTimeout(0)", func() { WithRegisterTimeout(0)(core) })
	mustPanic(t, "WithRegisterTimeout(-1s)", func() { WithRegisterTimeout(-time.Second)(core) })
	mustPanic(t, "WithDeregisterTimeout(0)", func() { WithDeregisterTimeout(0)(core) })
}

func TestBuildInstance_WeightAndTags(t *testing.T) {
	core, _ := newCapturingCore(t, WithDefaultWeight(99))

	// weight<=0 → defaultWeight 兜底；tags 原样保留
	inst, err := core.BuildInstance("svc", testAddr(), 0, map[string]string{"region": "cn-east"})
	if err != nil {
		t.Fatalf("BuildInstance: %v", err)
	}
	if inst.Weight != 99 {
		t.Errorf("weight = %v, want 99 (defaultWeight 兜底)", inst.Weight)
	}
	if inst.Metadata["region"] != "cn-east" {
		t.Errorf("metadata = %v, want region=cn-east", inst.Metadata)
	}

	// 显式权重优先
	inst, err = core.BuildInstance("svc", testAddr(), 77, nil)
	if err != nil {
		t.Fatalf("BuildInstance: %v", err)
	}
	if inst.Weight != 77 {
		t.Errorf("weight = %v, want 77 (info.Weight 优先)", inst.Weight)
	}
}

func TestBuildInstance_ServiceNameChain(t *testing.T) {
	// 链 1：显式 option 兜底
	core, _ := newCapturingCore(t, WithDefaultServiceName("opt-svc"))
	inst, err := core.BuildInstance("", testAddr(), 0, nil)
	if err != nil {
		t.Fatalf("BuildInstance with option fallback: %v", err)
	}
	if inst.Service != "opt-svc" {
		t.Errorf("service = %q, want opt-svc", inst.Service)
	}

	// 链 2：ServiceClient Init 声明的自身服务名
	fr := &registrymocks.Registrar{}
	c := nnsclient.New(
		nnsclient.WithRegistrar(fr),
		nnsclient.WithDiscoverer(&registrymocks.Discoverer{}),
		nnsclient.WithSubscriber(registrymocks.NewSubscriber()),
		nnsclient.WithConfigStore(registrymocks.NewConfigStore()),
	)
	defer func() { _ = c.Close(context.Background()) }()
	if _, initErr := c.LocalServiceInit(context.Background(), "init-svc"); initErr != nil {
		t.Fatalf("LocalServiceInit: %v", initErr)
	}
	core2 := NewServiceClientCore(c)
	inst, err = core2.BuildInstance("", testAddr(), 0, nil)
	if err != nil {
		t.Fatalf("BuildInstance with init-name fallback: %v", err)
	}
	if inst.Service != "init-svc" {
		t.Errorf("service = %q, want init-svc (Init 名兜底)", inst.Service)
	}

	// 显式 option 优先于 Init 名
	core3 := NewServiceClientCore(c, WithDefaultServiceName("opt-svc"))
	inst, err = core3.BuildInstance("", testAddr(), 0, nil)
	if err != nil {
		t.Fatalf("BuildInstance option-over-init: %v", err)
	}
	if inst.Service != "opt-svc" {
		t.Errorf("service = %q, want opt-svc (option 优先)", inst.Service)
	}
}

func TestBuildInstance_EmptyNameNoFallback_FailClosed(t *testing.T) {
	core, _ := newCapturingCore(t)
	if _, err := core.BuildInstance("", testAddr(), 0, nil); err == nil {
		t.Error("空服务名无兜底必须报错（fail-closed 保留）")
	}
}

func TestRegisterInstance_DefaultBudget(t *testing.T) {
	core, fr := newCapturingCore(t)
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
	// 缺省 3s 预算：截止时间必须在未来且不超过 3s+余量窗口
	if dl, ok := regCtx.Deadline(); !ok || dl.Before(time.Now()) || time.Until(dl) > 4*time.Second {
		t.Errorf("Register ctx deadline not in (0, 3s+slack] window, dl = %v, ok = %v", dl, ok)
	}
	if dl, ok := deregCtx.Deadline(); !ok || dl.Before(time.Now()) || time.Until(dl) > 4*time.Second {
		t.Errorf("Deregister ctx deadline not in (0, 3s+slack] window, dl = %v, ok = %v", dl, ok)
	}
}

func TestRegisterInstance_CustomBudgetEnforced(t *testing.T) {
	blk := &blockingRegistrar{delay: 5 * time.Second}
	c := nnsclient.New(nnsclient.WithRegistrar(blk))
	defer func() { _ = c.Close(context.Background()) }()
	core := NewServiceClientCore(c, WithRegisterTimeout(50*time.Millisecond), WithDeregisterTimeout(50*time.Millisecond))

	inst, err := core.BuildInstance("budget-svc", testAddr(), 0, nil)
	if err != nil {
		t.Fatalf("BuildInstance: %v", err)
	}

	start := time.Now()
	err = core.RegisterInstance(context.Background(), inst)
	if err == nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Register err = %v, want context.DeadlineExceeded", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("Register took %v, budget not enforced", elapsed)
	}

	start = time.Now()
	err = core.DeregisterInstance(context.Background(), inst)
	if err == nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Deregister err = %v, want context.DeadlineExceeded", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("Deregister took %v, budget not enforced", elapsed)
	}
}

func TestRegisterInstanceContext_PassesCtxVerbatim(t *testing.T) {
	core, fr := newCapturingCore(t)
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
	// ctx 原样透传（value 可见），且不叠加预算（caller-managed）
	if got, _ := regCtx.Value(ctxKey{}).(string); got != "v" {
		t.Errorf("register ctx value = %q, want \"v\"", got)
	}
	if got, _ := deregCtx.Value(ctxKey{}).(string); got != "v" {
		t.Errorf("deregister ctx value = %q, want \"v\"", got)
	}
	if _, ok := regCtx.Deadline(); ok {
		t.Error("RegisterInstanceContext must not add a deadline (caller-managed ctx)")
	}
	if _, ok := deregCtx.Deadline(); ok {
		t.Error("DeregisterInstanceContext must not add a deadline (caller-managed ctx)")
	}
}

func TestDegradedRegistrar_Fails(t *testing.T) {
	// 无 registrar 且非 mock：降级显式报错（静默放行 = 服务永不可被发现）
	c := nnsclient.New()
	if c.MockMode() {
		t.Fatal("expected non-mock degraded client")
	}
	defer func() { _ = c.Close(context.Background()) }()
	core := NewServiceClientCore(c)
	inst, err := core.BuildInstance("echo-svc", testAddr(), 0, nil)
	if err != nil {
		t.Fatalf("BuildInstance: %v", err)
	}
	if err := core.RegisterInstance(context.Background(), inst); err == nil {
		t.Error("RegisterInstance on degraded (non-mock) core must fail loudly")
	}
	if err := core.DeregisterInstance(context.Background(), inst); err == nil {
		t.Error("DeregisterInstance on degraded (non-mock) core must fail loudly")
	}
}

func TestMockMode_SilentSkip(t *testing.T) {
	// mock 模式（registrar 未装配）：静默跳过，不报错
	c := nnsclient.New(nnsclient.WithMockMode(true))
	defer func() { _ = c.Close(context.Background()) }()
	core := NewServiceClientCore(c)
	inst, err := core.BuildInstance("mock-svc", testAddr(), 0, nil)
	if err != nil {
		t.Fatalf("BuildInstance: %v", err)
	}
	if err := core.RegisterInstance(context.Background(), inst); err != nil {
		t.Errorf("RegisterInstance in mock mode should be a silent no-op, got %v", err)
	}
	if err := core.DeregisterInstance(context.Background(), inst); err != nil {
		t.Errorf("DeregisterInstance in mock mode should be a silent no-op, got %v", err)
	}
	if err := core.RegisterInstanceContext(context.Background(), inst); err != nil {
		t.Errorf("RegisterInstanceContext in mock mode should be a silent no-op, got %v", err)
	}
	if err := core.DeregisterInstanceContext(context.Background(), inst); err != nil {
		t.Errorf("DeregisterInstanceContext in mock mode should be a silent no-op, got %v", err)
	}
}

func TestRegistrarError_Propagates(t *testing.T) {
	// 底层 registrar 错误原样透传（不被门控/预算层吞掉）
	fr := &registrymocks.Registrar{RegErr: errors.New("register failed")}
	c := nnsclient.New(
		nnsclient.WithRegistrar(fr),
		nnsclient.WithDiscoverer(&registrymocks.Discoverer{}),
		nnsclient.WithSubscriber(registrymocks.NewSubscriber()),
		nnsclient.WithConfigStore(registrymocks.NewConfigStore()),
	)
	defer func() { _ = c.Close(context.Background()) }()
	core := NewServiceClientCore(c)
	inst, err := core.BuildInstance("svc", testAddr(), 0, nil)
	if err != nil {
		t.Fatalf("BuildInstance: %v", err)
	}
	if err := core.RegisterInstance(context.Background(), inst); err == nil {
		t.Error("expected error from underlying registrar")
	}

	fr2 := &registrymocks.Registrar{DeregErr: errors.New("deregister failed")}
	c2 := nnsclient.New(nnsclient.WithRegistrar(fr2))
	defer func() { _ = c2.Close(context.Background()) }()
	core2 := NewServiceClientCore(c2)
	if err := core2.DeregisterInstance(context.Background(), inst); err == nil {
		t.Error("expected error from underlying registrar")
	}
}

func TestDeregisterKeepsTagsAndWeight(t *testing.T) {
	// Register/Deregister 对称：tags 与 defaultWeight 兜底一致
	// （hertz TestNnsRegistry_DeregisterKeepsTagsAndWeight 的框架无关层）
	fr := &registrymocks.Registrar{}
	c := nnsclient.New(nnsclient.WithRegistrar(fr))
	defer func() { _ = c.Close(context.Background()) }()
	core := NewServiceClientCore(c, WithDefaultWeight(99))

	inst, err := core.BuildInstance("test-svc", testAddr(), 0, map[string]string{"region": "cn-east", "version": "v1"})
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
	regInst, deregInst := fr.Registered[0], fr.Deregistered[0]
	if regInst.Weight != 99 || deregInst.Weight != 99 {
		t.Errorf("weights = %v/%v, want 99/99 (defaultWeight 兜底对称)", regInst.Weight, deregInst.Weight)
	}
	if regInst.Metadata["region"] != "cn-east" || deregInst.Metadata["region"] != "cn-east" {
		t.Errorf("metadata = %v/%v, want tags 保留对称", regInst.Metadata, deregInst.Metadata)
	}
}
