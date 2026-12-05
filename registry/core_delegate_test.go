package registry

// registry#291 薄委托回归钉：resolveServiceName / applyRegistrar 收编为
// registry/sdbridge 同名导出的委托后，本文件把两函数的典型输入与 sdbridge
// 原函数逐项对拍（并钉字面期望），防「委托后再悄悄分叉」重演——审计病灶
// 正是两份逐字副本靠注释互指维持一致。

import (
	"errors"
	"testing"

	ereg "github.com/oekit/registry"
	"github.com/oekit/registry/registrymocks"
	"github.com/oekit/registry/sdbridge"
)

// TestResolveServiceName_SdbridgeParity 兜底链对拍：显式名 / 显式默认优先于
// 钩子 / 钩子兜底 / 均空 fail-closed / nil 钩子。
func TestResolveServiceName_SdbridgeParity(t *testing.T) {
	t.Parallel()

	local := func() string { return "init-svc" }
	cases := []struct {
		desc  string
		name  string
		def   string
		local func() string
		want  string
	}{
		{"显式名优先", "svc", "opt-svc", local, "svc"},
		{"空名走显式默认（优先于钩子）", "", "opt-svc", local, "opt-svc"},
		{"默认空走钩子", "", "", local, "init-svc"},
		{"均空 fail-closed", "", "", nil, ""},
		{"钩子空串 fail-closed", "", "", func() string { return "" }, ""},
	}
	for _, tc := range cases {
		core := NewRegisterCore(&registrymocks.Registrar{},
			WithDefaultServiceName(tc.def), WithLocalServiceName(tc.local))
		got := core.resolveServiceName(tc.name)
		if got != tc.want {
			t.Errorf("%s: resolveServiceName(%q) = %q, want %q", tc.desc, tc.name, got, tc.want)
		}
		if want := sdbridge.ResolveServiceName(tc.name, tc.def, tc.local); got != want {
			t.Errorf("%s: delegation drift: nns %q, sdbridge %q", tc.desc, got, want)
		}
	}
}

// TestApplyRegistrar_SdbridgeParity 门控对拍：未装配 + mock（静默跳过且不调
// apply）/ 未装配 + 非 mock（降级文案逐字，register/deregister 各一）/
// registrar 在场（apply 收到同一 registrar、底层错误原样透传）。
func TestApplyRegistrar_SdbridgeParity(t *testing.T) {
	t.Parallel()

	// 未装配 + mock：两路径均返回 nil 且不调 apply。
	mockCore := NewRegisterCore(nil,
		WithRegistrarSource(func() ereg.Registrar { return nil }),
		WithMockGate(func() bool { return true }))
	var nnsApplied, sdbApplied bool
	nnsErr := mockCore.applyRegistrar(degradedRegisterSuffix, func(ereg.Registrar) error {
		nnsApplied = true
		return errors.New("must not be applied")
	})
	sdbErr := sdbridge.ApplyRegistrar(nil, true, defaultErrPrefix+degradedRegisterSuffix, func(ereg.Registrar) error {
		sdbApplied = true
		return errors.New("must not be applied")
	})
	if nnsErr != nil || sdbErr != nil {
		t.Errorf("mock gate must be a silent no-op: nns=%v sdbridge=%v", nnsErr, sdbErr)
	}
	if nnsApplied || sdbApplied {
		t.Errorf("mock gate must not call apply: nns=%v sdbridge=%v", nnsApplied, sdbApplied)
	}

	// 未装配 + 非 mock：降级文案与 sdbridge 逐字一致（字面钉 + 对拍）。
	degradedCore := NewRegisterCore(nil,
		WithRegistrarSource(func() ereg.Registrar { return nil }),
		WithMockGate(func() bool { return false }))
	degradedCases := []struct {
		suffix string
		want   string
	}{
		{
			degradedRegisterSuffix,
			"nns registry: registrar unavailable (degraded, not mock mode); service would be undiscoverable",
		},
		{
			degradedDeregisterSuffix,
			"nns registry: registrar unavailable (degraded, not mock mode)",
		},
	}
	for _, tc := range degradedCases {
		got := degradedCore.applyRegistrar(tc.suffix, func(ereg.Registrar) error {
			return errors.New("must not be applied")
		})
		if got == nil {
			t.Errorf("degraded non-mock must fail loudly (suffix %q)", tc.suffix)
			continue
		}
		if got.Error() != tc.want {
			t.Errorf("degraded err = %q, want historical text %q", got.Error(), tc.want)
		}
		want := sdbridge.ApplyRegistrar(nil, false, defaultErrPrefix+tc.suffix, func(ereg.Registrar) error {
			return errors.New("must not be applied")
		})
		if want == nil || got.Error() != want.Error() {
			t.Errorf("delegation drift (suffix %q): nns %q, sdbridge %v", tc.suffix, got.Error(), want)
		}
	}

	// registrar 在场：apply 收到同一 registrar，底层错误原样透传。
	stubErr := errors.New("boom")
	reg := &registrymocks.Registrar{RegErr: stubErr}
	core := NewRegisterCore(reg)
	var target ereg.Registrar
	got := core.applyRegistrar(degradedRegisterSuffix, func(r ereg.Registrar) error {
		target = r
		return r.Register(t.Context(), ereg.Instance{})
	})
	if target != ereg.Registrar(reg) {
		t.Errorf("apply registrar = %T, want the core registrar", target)
	}
	if !errors.Is(got, stubErr) {
		t.Errorf("registrar error must pass through verbatim, got %v", got)
	}
	want := sdbridge.ApplyRegistrar(reg, false, defaultErrPrefix+degradedRegisterSuffix, func(r ereg.Registrar) error {
		return r.Register(t.Context(), ereg.Instance{})
	})
	if !errors.Is(want, stubErr) || got.Error() != want.Error() {
		t.Errorf("delegation drift on pass-through: nns=%v sdbridge=%v", got, want)
	}
}

// TestApplyRegistrar_MockGateLazy 适配层差异点钉：注册器在场时不求值 mock
// 门控钩子（本包历史惰性语义；sdbridge 的 bool 入参形态会在调用前求值）。
// 未装配时门控恰求值一次——降级判定需要且仅需要一次。
func TestApplyRegistrar_MockGateLazy(t *testing.T) {
	t.Parallel()

	calls := 0
	core := NewRegisterCore(&registrymocks.Registrar{},
		WithMockGate(func() bool { calls++; return true }))
	if err := core.applyRegistrar(degradedRegisterSuffix, func(ereg.Registrar) error { return nil }); err != nil {
		t.Fatalf("registrar present: %v", err)
	}
	if calls != 0 {
		t.Errorf("mock gate consulted %d time(s) with registrar present, want 0 (lazy semantics)", calls)
	}

	calls = 0
	degraded := NewRegisterCore(nil,
		WithRegistrarSource(func() ereg.Registrar { return nil }),
		WithMockGate(func() bool { calls++; return false }))
	if err := degraded.applyRegistrar(degradedRegisterSuffix, func(ereg.Registrar) error { return nil }); err == nil {
		t.Error("degraded non-mock must fail loudly")
	}
	if calls != 1 {
		t.Errorf("mock gate calls = %d, want 1", calls)
	}
}
