package nns

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/oekit/nns/client"
	"github.com/oekit/registry/registrymocks"
)

// getFailStore 是只在 GetConfig 上失败的 ConfigStore 替身（#378 P1 门面用例）：
// ListenConfig 照常成功，让 Init 走完监听段、只有本地服务配置段失败——
// 聚合返回值里能单独归因到配置拉取（registrymocks.ConfigStore 的 Err 注入
// 对 GetConfig/ListenConfig 同时生效，不能用于隔离归因）。
type getFailStore struct {
	*registrymocks.ConfigStore
}

func (s *getFailStore) GetConfig(context.Context, string, string) (string, error) {
	return "", errors.New("config center down")
}

// TestProviderStatus_NilSafe 回归（#378 P2）：nil 接收者安全——mock /
// provider 未注入 / 装配全量成功（nil status）时 Degraded=false、Err=nil，
// 门面查询面无需调用方判空。
func TestProviderStatus_NilSafe(t *testing.T) {
	var s *ProviderStatus
	if s.Degraded() {
		t.Fatal("nil status must not report degraded")
	}
	if s.Err() != nil {
		t.Fatalf("nil status Err must be nil, got: %v", s.Err())
	}
	// nil 接收者上 Record 是 no-op
	s.Record("naming client", errors.New("boom"))

	// 零值 status 等价 nil：无降级
	if (&ProviderStatus{}).Degraded() {
		t.Fatal("empty status must not report degraded")
	}
	if (&ProviderStatus{}).Err() != nil {
		t.Fatal("empty status Err must be nil")
	}
}

// TestProviderStatus_RecordJoinsWithReason 钉住聚合形态：每个降级点经
// pkgerrors.Wrapf 点名组件（ConfigSource.Err() 先例的查询面，#378），errors.Join
// 聚合多点；Record 对 nil err no-op（成功分支可以无条件调用）。
func TestProviderStatus_RecordJoinsWithReason(t *testing.T) {
	s := &ProviderStatus{}
	s.Record("naming client", errors.New("dial timeout"))
	s.Record("config client", nil) // no-op
	s.Record("config client", errors.New("auth failed"))

	if !s.Degraded() {
		t.Fatal("status with recorded failures must report degraded")
	}
	err := s.Err()
	if err == nil {
		t.Fatal("Err must join recorded failures")
	}
	for _, part := range []string{"naming client", "dial timeout", "config client", "auth failed"} {
		if !strings.Contains(err.Error(), part) {
			t.Fatalf("joined error must name %q, got: %v", part, err)
		}
	}
}

// TestNewWithProvider_ProviderStatusQueries 回归（#378 P2）：ProviderFunc 第三
// 返回值承接装配降级信息——Degraded()/ProviderErr() 把「构造期自降级」从一条
// Warn 日志抬升为可查询状态。
func TestNewWithProvider_ProviderStatusQueries(t *testing.T) {
	status := &ProviderStatus{}
	status.Record("naming client", errors.New("dial timeout"))
	c := NewWithProvider(nil, func(clientOpts []client.ClientOption, mockMode bool) ([]client.ClientOption, []func() error, *ProviderStatus) {
		return clientOpts, nil, status
	})

	if !c.Degraded() {
		t.Fatal("provider-reported degradation must be queryable via Degraded (#378)")
	}
	if got := c.ProviderErr(); got == nil || !strings.Contains(got.Error(), "naming client") {
		t.Fatalf("ProviderErr must carry named component, got: %v", got)
	}

	// provider 返回 nil status（装配全量成功）：不降级
	healthy := NewWithProvider(nil, func(clientOpts []client.ClientOption, mockMode bool) ([]client.ClientOption, []func() error, *ProviderStatus) {
		return clientOpts, nil, nil
	})
	if healthy.Degraded() || healthy.ProviderErr() != nil {
		t.Fatalf("nil status must mean healthy, got degraded=%v err=%v", healthy.Degraded(), healthy.ProviderErr())
	}
}

// TestNewWithProvider_NilProvider_NotDegraded 钉住语义边界（#378）：provider
// 未注入是显式声明的零依赖形态（配合 WithMockMode(true) 即本地零依赖），
// 不构成「装配降级」——Degraded 只回答「装配过程是否出现过失败」。
func TestNewWithProvider_NilProvider_NotDegraded(t *testing.T) {
	c := NewWithProvider(nil, nil)
	if c.Degraded() {
		t.Fatal("nil provider is an explicit zero-dependency form, not a degradation")
	}
	if c.ProviderErr() != nil {
		t.Fatalf("nil provider must have nil ProviderErr, got: %v", c.ProviderErr())
	}
}

// TestNewWithProvider_MockMode_NotDegraded 同上：mock 模式下装配回调不触
// SDK（status nil），不算降级。
func TestNewWithProvider_MockMode_NotDegraded(t *testing.T) {
	c := NewWithProvider([]NNSOption{WithMockMode(true)}, nil)
	if c.Degraded() || c.ProviderErr() != nil {
		t.Fatalf("mock mode must not report degradation, got degraded=%v err=%v", c.Degraded(), c.ProviderErr())
	}
}

// TestInit_ConfigFailurePropagates 回归（#378 P1 门面段）：本地服务配置拉取
// 失败必须让 Init 返回错误——此前 LocalServiceInit 只 Warn 并返回 nil，
// Init 对配置失败返回成功，服务以全默认超时/重试静默启动（WithRequiredNNS
// 的 fail-fast 语义也因此失效）。
func TestInit_ConfigFailurePropagates(t *testing.T) {
	c := NewWithProvider(nil, func(clientOpts []client.ClientOption, mockMode bool) ([]client.ClientOption, []func() error, *ProviderStatus) {
		return append(clientOpts, client.WithConfigStore(&getFailStore{ConfigStore: registrymocks.NewConfigStore()})), nil, nil
	})

	err := c.Init(context.Background(), "local-svc", nil)
	if err == nil {
		t.Fatal("Init must fail when local service config fetch fails (#378)")
	}
	for _, part := range []string{"init local service", "get config [local-svc]", "config center down"} {
		if !strings.Contains(err.Error(), part) {
			t.Fatalf("Init error must carry %q, got: %v", part, err)
		}
	}
}

// TestInit_ConfigFailure_OptionalDegrades 回归（#378 P1）：门面
// WithLocalConfigOptional(true) 透传到 client 层——配置拉取失败恢复软降级
// （Warn + 默认值 + nil error），Init 照常成功（同 store 的 ListenConfig 正常，
// 监听段不引入额外错误）。
func TestInit_ConfigFailure_OptionalDegrades(t *testing.T) {
	c := NewWithProvider([]NNSOption{WithLocalConfigOptional(true)},
		func(clientOpts []client.ClientOption, mockMode bool) ([]client.ClientOption, []func() error, *ProviderStatus) {
			return append(clientOpts, client.WithConfigStore(&getFailStore{ConfigStore: registrymocks.NewConfigStore()})), nil, nil
		})

	if err := c.Init(context.Background(), "local-svc", nil); err != nil {
		t.Fatalf("optional mode must degrade to defaults on config failure, got: %v", err)
	}
	if basic := c.ServiceClient().GetServiceBasic("local-svc"); basic.ConnTimeout != 1000 {
		t.Fatalf("optional mode must bind default config, got ConnTimeout %d", basic.ConnTimeout)
	}
}
