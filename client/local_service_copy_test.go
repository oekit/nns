package client

import (
	"context"
	"testing"

	"github.com/oekit/nns/metadata"
	"github.com/oekit/registry/registrymocks"
)

// TestLocalServiceInit_MockConfigDeepCopy 钉住构造深拷贝：调用方在
// WithLocalServiceConfig 之后修改入参（含 TimeoutRetryCfg 等嵌套可变字段）
// 不得写穿内部配置；LocalServiceInit 内部持有独立副本。
func TestLocalServiceInit_MockConfigDeepCopy(t *testing.T) {
	cfg := &metadata.ServiceBasic{
		ConnectionConfig: metadata.ConnectionConfig{ConnTimeout: 3000, ReadTimeout: 9000, Retry: 7},
		TimeoutRetryCfg:  []*metadata.TimeoutRetry{{Api: "/a", Timeout: 111}},
		ACLConfig: metadata.ACLConfig{
			AclRule: map[string]map[string]int{"r": {"k": 1}},
		},
		Extra:     map[string]any{"nested": map[string]any{"k": "v"}},
		Endpoints: []string{"10.0.0.1:8080"},
	}
	c := newTestClient(t, WithMockMode(true), WithLocalServiceConfig("svc-copy", cfg))

	// 修改调用方入参：不得影响内部配置表/后续初始化结果
	cfg.ConnTimeout = 1
	cfg.TimeoutRetryCfg[0].Timeout = 999
	cfg.ACLConfig.AclRule["r"]["k"] = 99
	cfg.Extra.(map[string]any)["nested"].(map[string]any)["k"] = "mutated"
	cfg.Endpoints.([]string)[0] = "mutated"

	basic, err := c.LocalServiceInit(context.Background(), "svc-copy")
	if err != nil {
		t.Fatalf("LocalServiceInit: %v", err)
	}
	if basic.ConnTimeout != 3000 {
		t.Fatalf("ConnTimeout = %d, want 3000 (input mutation leaked)", basic.ConnTimeout)
	}
	if len(basic.TimeoutRetryCfg) != 1 || basic.TimeoutRetryCfg[0].Timeout != 111 {
		t.Fatalf("TimeoutRetryCfg mutated via input alias: %+v", basic.TimeoutRetryCfg)
	}
	if got := basic.ACLConfig.AclRule["r"]["k"]; got != 1 {
		t.Fatalf("ACL rule mutated via input alias: got %d, want 1", got)
	}
	if got := basic.Extra.(map[string]any)["nested"].(map[string]any)["k"]; got != "v" {
		t.Fatalf("Extra mutated via input alias: got %v, want v", got)
	}
	if got := basic.Endpoints.([]string)[0]; got != "10.0.0.1:8080" {
		t.Fatalf("Endpoints mutated via input alias: got %q, want 10.0.0.1:8080", got)
	}
	// 内部状态同样未被污染
	internal := c.GetLocalService()
	if internal == nil || internal.ConnTimeout != 3000 || internal.TimeoutRetryCfg[0].Timeout != 111 {
		t.Fatalf("internal config polluted: %+v", internal)
	}
}

// TestLocalServiceInit_ReturnedSnapshotMutationDoesNotPollute 钉住返回浅拷贝
// 快照：LocalServiceInit 返回指针写顶层字段不得污染内部 localService /
// GetServiceBasic / GetLocalService 视图（#154 同一契约）。
func TestLocalServiceInit_ReturnedSnapshotMutationDoesNotPollute(t *testing.T) {
	// mock 路径
	mockClient := newTestClient(t,
		WithMockMode(true),
		WithLocalServiceConfig("svc-snap", &metadata.ServiceBasic{
			ConnectionConfig: metadata.ConnectionConfig{ConnTimeout: 3000, ReadTimeout: 9000, Retry: 7},
		}),
	)
	got, err := mockClient.LocalServiceInit(context.Background(), "svc-snap")
	if err != nil {
		t.Fatalf("LocalServiceInit (mock): %v", err)
	}
	got.ConnTimeout = 999999
	got.ServiceName.FullName = "hacked"
	if internal := mockClient.GetLocalService(); internal == nil || internal.ConnTimeout != 3000 {
		t.Fatalf("mock: mutation via returned pointer leaked into internal: %+v", internal)
	}
	if viaBasic := mockClient.GetServiceBasic("svc-snap"); viaBasic.ConnTimeout != 3000 || viaBasic.ServiceName.FullName != "svc-snap" {
		t.Fatalf("mock: mutation leaked into GetServiceBasic view: %+v", viaBasic)
	}

	// 非 mock 路径
	store := registrymocks.NewConfigStore()
	store.Configs["svc-snap2/DEFAULT_GROUP"] = `{"conn_timeout": 2000, "read_timeout": 8000, "retry": 5}`
	netClient := newTestClient(t, WithConfigStore(store))
	got2, err := netClient.LocalServiceInit(context.Background(), "svc-snap2")
	if err != nil {
		t.Fatalf("LocalServiceInit (non-mock): %v", err)
	}
	got2.ConnTimeout = 111111
	if internal := netClient.GetLocalService(); internal == nil || internal.ConnTimeout != 2000 {
		t.Fatalf("non-mock: mutation via returned pointer leaked into internal: %+v", internal)
	}
	if viaBasic := netClient.GetServiceBasic("svc-snap2"); viaBasic.ConnTimeout != 2000 {
		t.Fatalf("non-mock: mutation leaked into GetServiceBasic view: %+v", viaBasic)
	}
}

// TestMockAndNonMock_DefaultNormalizationConsistent 钉住 mock 查询与
// LocalServiceInit mock 路径补齐默认值（BindServiceBasic：缺省时间超时 +
// 服务名维度），与同配置非 mock 路径的生效值一致。
func TestMockAndNonMock_DefaultNormalizationConsistent(t *testing.T) {
	const svc = "region.biz1.biz2.name.http"
	cases := []struct {
		name       string
		mockCfg    *metadata.ServiceBasic
		nonmockCfg string
	}{
		{
			name:       "partial-config",
			mockCfg:    &metadata.ServiceBasic{ConnectionConfig: metadata.ConnectionConfig{ConnTimeout: 3000, Retry: 5, Lb: metadata.LbRoundRobin}},
			nonmockCfg: `{"conn_timeout": 3000, "retry": 5, "lb": "roundrobin"}`,
		},
		{
			name:       "empty-config-defaults",
			mockCfg:    nil,
			nonmockCfg: ``,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mockOpts := []ClientOption{WithMockMode(true)}
			if tc.mockCfg != nil {
				mockOpts = append(mockOpts, WithLocalServiceConfig(svc, tc.mockCfg))
			}
			mockClient := newTestClient(t, mockOpts...)
			mockInit, err := mockClient.LocalServiceInit(context.Background(), svc)
			if err != nil {
				t.Fatalf("mock LocalServiceInit: %v", err)
			}

			store := registrymocks.NewConfigStore()
			if tc.nonmockCfg != "" {
				store.Configs[svc+"/DEFAULT_GROUP"] = tc.nonmockCfg
			}
			nonmockClient := newTestClient(t, WithConfigStore(store))
			nonmockInit, err := nonmockClient.LocalServiceInit(context.Background(), svc)
			if err != nil {
				t.Fatalf("nonmock LocalServiceInit: %v", err)
			}

			if mockInit.ConnectionConfig != nonmockInit.ConnectionConfig {
				t.Errorf("LocalServiceInit connection defaults mismatch: mock=%+v nonmock=%+v",
					mockInit.ConnectionConfig, nonmockInit.ConnectionConfig)
			}
			if mockInit.ServiceName != nonmockInit.ServiceName {
				t.Errorf("LocalServiceInit service name mismatch: mock=%+v nonmock=%+v",
					mockInit.ServiceName, nonmockInit.ServiceName)
			}
			if mockInit.ServiceName.FullName != svc {
				t.Errorf("mock service name not normalized: %+v", mockInit.ServiceName)
			}

			// 查询面（ServiceWithName / ServiceConfig）：mock 未配置时也必须
			// 走 BindServiceBasic 对齐默认值；已配置时补齐缺省时间超时且
			// 不改写调用方注入的原始对象。
			mockQuery := mockClient.ServiceWithName(context.Background(), svc)
			if mockQuery.ConnectionConfig != nonmockInit.ConnectionConfig {
				t.Errorf("mock ServiceWithName defaults mismatch: mock=%+v nonmock=%+v",
					mockQuery.ConnectionConfig, nonmockInit.ConnectionConfig)
			}
			if mockQuery.ServiceName != nonmockInit.ServiceName {
				t.Errorf("mock ServiceWithName service name mismatch: mock=%+v nonmock=%+v",
					mockQuery.ServiceName, nonmockInit.ServiceName)
			}
			mockCfgRes, err := mockClient.ServiceConfig(context.Background(), svc)
			if err != nil {
				t.Fatalf("mock ServiceConfig: %v", err)
			}
			if mockCfgRes.ConnectionConfig != nonmockInit.ConnectionConfig {
				t.Errorf("mock ServiceConfig defaults mismatch: mock=%+v nonmock=%+v",
					mockCfgRes.ConnectionConfig, nonmockInit.ConnectionConfig)
			}
			if tc.mockCfg != nil {
				// mock 查询先拷贝再 Bind：不得改写原对象，也不得写穿内部配置表
				if tc.mockCfg.ReadTimeout != 0 || tc.mockCfg.WriteTimeout != 0 || tc.mockCfg.ServiceName.FullName != "" {
					t.Errorf("mock query mutated original local config: %+v", tc.mockCfg)
				}
				stored := mockClient.localServiceConfig[svc]
				if stored == nil || stored.ReadTimeout != 0 || stored.WriteTimeout != 0 || stored.ServiceName.FullName != "" {
					t.Errorf("mock query mutated stored local config: %+v", stored)
				}
			}
		})
	}
}
