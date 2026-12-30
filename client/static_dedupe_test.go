package client

import (
	"context"
	"testing"

	"github.com/oekit/registry"
	"github.com/oekit/registry/registrymocks"
)

// instIDs 取实例 Metadata[id] 序列（测试断言用；无 id 记空串）。
func instIDs(instances []registry.Instance) []string {
	out := make([]string, len(instances))
	for i, inst := range instances {
		out[i] = inst.Metadata["id"]
	}
	return out
}

func checkIDs(t *testing.T, label string, got []registry.Instance, want []string) {
	t.Helper()
	ids := instIDs(got)
	if len(ids) != len(want) {
		t.Fatalf("%s: got %d instances %v, want %d %v", label, len(ids), ids, len(want), want)
	}
	for i := range want {
		if ids[i] != want[i] {
			t.Fatalf("%s: ids = %v, want %v (first occurrence wins, order preserved)", label, ids, want)
		}
	}
}

// TestStaticDedupe_ShortCircuit 钉住 #433：静态短路出口（WithStaticInstances
// → GetInstances/GetAllInstances 第 1 级直接返回）按 addr（IP:Port）去重，
// 同 addr 重复只保留首次出现条目；不同 addr（同 IP 异端口 / 异 IP 同端口）
// 不误伤；调用方入参缓冲不被改写（#149 快照契约）。
func TestStaticDedupe_ShortCircuit(t *testing.T) {
	in := []registry.Instance{
		{IP: "10.0.0.1", Port: 80, Weight: 10, Metadata: map[string]string{"id": "a1"}},
		{IP: "10.0.0.2", Port: 80, Weight: 10, Metadata: map[string]string{"id": "b1"}},
		{IP: "10.0.0.1", Port: 80, Weight: 99, Metadata: map[string]string{"id": "a2"}}, // 同 addr 重复
		{IP: "10.0.0.1", Port: 90, Weight: 10, Metadata: map[string]string{"id": "a3"}}, // 同 IP 异端口
	}
	c := newTestClient(t, WithStaticInstances("svc", in))

	got, err := c.GetInstances(context.Background(), "svc")
	if err != nil {
		t.Fatalf("GetInstances: %v", err)
	}
	checkIDs(t, "GetInstances static short-circuit", got, []string{"a1", "b1", "a3"})
	if got[0].IP != "10.0.0.1" || got[0].Port != 80 {
		t.Errorf("got[0] = %s:%d, want 10.0.0.1:80", got[0].IP, got[0].Port)
	}
	if got[0].Weight != 10 {
		t.Errorf("got[0].Weight = %v, want 10 (first occurrence weight preserved)", got[0].Weight)
	}

	all, err := c.GetAllInstances(context.Background(), "svc")
	if err != nil {
		t.Fatalf("GetAllInstances: %v", err)
	}
	checkIDs(t, "GetAllInstances static short-circuit", all, []string{"a1", "b1", "a3"})

	if len(in) != 4 {
		t.Fatalf("caller input mutated: len = %d, want 4", len(in))
	}
	if in[2].Weight != 99 || in[2].Metadata["id"] != "a2" {
		t.Errorf("caller input element mutated: %+v", in[2])
	}
}

// TestStaticDedupe_Fallback 钉住 #433：兜底静态出口（WithStaticFallback，
// 注册中心返回空时走 staticFallbackPool）同样按 addr 去重。
func TestStaticDedupe_Fallback(t *testing.T) {
	in := []registry.Instance{
		{IP: "10.0.0.1", Port: 80, Weight: 10, Metadata: map[string]string{"id": "a1"}},
		{IP: "10.0.0.1", Port: 80, Weight: 10, Metadata: map[string]string{"id": "a2"}}, // 同 addr 重复
		{IP: "10.0.0.2", Port: 80, Weight: 10, Metadata: map[string]string{"id": "b1"}},
	}
	c := newTestClient(t,
		WithStaticFallback("svc", in),
		WithDiscoverer(&registrymocks.Discoverer{}),
	)

	got, err := c.GetInstances(context.Background(), "svc")
	if err != nil {
		t.Fatalf("GetInstances: %v", err)
	}
	checkIDs(t, "GetInstances static fallback", got, []string{"a1", "b1"})

	all, err := c.GetAllInstances(context.Background(), "svc")
	if err != nil {
		t.Fatalf("GetAllInstances: %v", err)
	}
	checkIDs(t, "GetAllInstances static fallback", all, []string{"a1", "b1"})
}

// TestStaticDedupe_MockMode 钉住 #433：mock 模式出口（getInstancesFromStaticOrCache
// 返回静态表）同样按 addr 去重。静态兜底标记让短路分支不先命中，从而走 mock 分支。
func TestStaticDedupe_MockMode(t *testing.T) {
	c := newTestClient(t,
		WithMockMode(true),
		WithStaticFallback("svc", []registry.Instance{
			{IP: "10.0.0.1", Port: 80, Metadata: map[string]string{"id": "a1"}},
			{IP: "10.0.0.1", Port: 80, Metadata: map[string]string{"id": "a2"}}, // 同 addr 重复
			{IP: "10.0.0.2", Port: 80, Metadata: map[string]string{"id": "b1"}},
		}),
	)

	got, err := c.GetInstances(context.Background(), "svc")
	if err != nil {
		t.Fatalf("GetInstances: %v", err)
	}
	checkIDs(t, "GetInstances mock mode", got, []string{"a1", "b1"})
}

// TestStaticDedupe_AppendKeepsFirst 钉住 #433：追加模式（AddStaticInstance）
// 跨已发布静态表与新追加条目按 addr 去重——重复 addr 不再续在表尾，首次
// 出现条目（含其权重/元数据）保留。
func TestStaticDedupe_AppendKeepsFirst(t *testing.T) {
	c := newTestClient(t,
		WithMockMode(true),
		WithStaticInstances("svc", []registry.Instance{
			{IP: "10.0.0.1", Port: 80, Weight: 7, Metadata: map[string]string{"id": "first"}},
		}),
	)
	c.AddStaticInstance("svc",
		registry.Instance{IP: "10.0.0.1", Port: 80, Weight: 99, Metadata: map[string]string{"id": "dup"}},
		registry.Instance{IP: "10.0.0.2", Port: 80, Weight: 10, Metadata: map[string]string{"id": "second"}},
	)

	got, err := c.GetInstances(context.Background(), "svc")
	if err != nil {
		t.Fatalf("GetInstances: %v", err)
	}
	checkIDs(t, "append static instance", got, []string{"first", "second"})
	if got[0].Weight != 7 {
		t.Errorf("got[0].Weight = %v, want 7 (existing first occurrence preserved)", got[0].Weight)
	}
}

// TestStaticDedupe_Writers 钉住 #433：全部静态写入口（Add/Set × 短路/兜底）
// 同 addr 重复条目只保留首次出现的一条、保序；不同 addr 对照不误伤。
func TestStaticDedupe_Writers(t *testing.T) {
	dup := []registry.Instance{
		{IP: "10.0.0.1", Port: 80, Metadata: map[string]string{"id": "a1"}},
		{IP: "10.0.0.1", Port: 80, Metadata: map[string]string{"id": "a2"}},
		{IP: "10.0.0.2", Port: 80, Metadata: map[string]string{"id": "b1"}},
		{IP: "10.0.0.2", Port: 80, Metadata: map[string]string{"id": "b2"}},
	}
	tests := []struct {
		name string
		run  func(t *testing.T) []registry.Instance
	}{
		{
			name: "SetStaticInstances 覆盖",
			run: func(t *testing.T) []registry.Instance {
				c := newTestClient(t, WithMockMode(true))
				c.SetStaticInstances("svc", dup)
				got, err := c.GetInstances(context.Background(), "svc")
				if err != nil {
					t.Fatalf("GetInstances: %v", err)
				}
				return got
			},
		},
		{
			name: "AddStaticFallback 追加",
			run: func(t *testing.T) []registry.Instance {
				c := newTestClient(t, WithDiscoverer(&registrymocks.Discoverer{}))
				c.AddStaticFallback("svc",
					registry.Instance{IP: "10.0.0.1", Port: 80, Metadata: map[string]string{"id": "a1"}},
					registry.Instance{IP: "10.0.0.1", Port: 80, Metadata: map[string]string{"id": "a2"}},
					registry.Instance{IP: "10.0.0.2", Port: 80, Metadata: map[string]string{"id": "b1"}},
				)
				got, err := c.GetInstances(context.Background(), "svc")
				if err != nil {
					t.Fatalf("GetInstances: %v", err)
				}
				return got
			},
		},
		{
			name: "SetStaticFallback 覆盖",
			run: func(t *testing.T) []registry.Instance {
				c := newTestClient(t,
					WithStaticFallback("svc", nil),
					WithDiscoverer(&registrymocks.Discoverer{}),
				)
				c.SetStaticFallback("svc", dup)
				got, err := c.GetInstances(context.Background(), "svc")
				if err != nil {
					t.Fatalf("GetInstances: %v", err)
				}
				return got
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			checkIDs(t, tt.name, tt.run(t), []string{"a1", "b1"})
		})
	}
}

// TestStaticDedupe_IPv6 静态 IPv6 同 addr 同样按归一后的 [::1]:8080 去重。
func TestStaticDedupe_IPv6(t *testing.T) {
	c := newTestClient(t, WithStaticInstances("svc", []registry.Instance{
		{IP: "::1", Port: 8080, Metadata: map[string]string{"id": "v1"}},
		{IP: "::1", Port: 8080, Metadata: map[string]string{"id": "v2"}},
	}))
	got, err := c.GetInstances(context.Background(), "svc")
	if err != nil {
		t.Fatalf("GetInstances: %v", err)
	}
	checkIDs(t, "IPv6 static", got, []string{"v1"})
}
