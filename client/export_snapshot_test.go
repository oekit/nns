package client

import (
	"context"
	"testing"

	"github.com/oekit/registry"
	"github.com/oekit/registry/registrymocks"
)

// TestExportSnapshot_NormalizeAndDedupe 表驱动钉住 #427：订阅回调分发载荷
// 与 GetAllInstances 出口必须与缓存发布点（updateCache）同口径——深拷贝后
// 权重归一（Weight<=0 回填 DefaultInstanceWeight，#243）+ addr 去重
// （同 IP:Port 只保留首条，#417）。
//
// 旧实现红：
//   - newDispatch 把 provider 原始列表 CloneInstances 后直接交给回调
//     （2 条 Weight=0，含同 addr 重复）；
//   - GetAllInstances 出口同样直接 CloneInstances(rawInstances)。
//     同一份输入在 GetInstances 缓存视图是 1 条 Weight=10，两个出口却是
//     2 条 Weight=0。
//
// 新实现绿：两个出口与缓存发布点共用发布快照 helper，均返回 1 条
// Weight=DefaultInstanceWeight，且不修改 provider 入参缓冲。
func TestExportSnapshot_NormalizeAndDedupe(t *testing.T) {
	rawInstances := func() []registry.Instance {
		return []registry.Instance{
			{Service: "svc", IP: "10.0.0.1", Port: 80, Weight: 0},
			{Service: "svc", IP: "10.0.0.1", Port: 80, Weight: 0},
		}
	}

	cases := []struct {
		name string
		run  func(t *testing.T) []registry.Instance
	}{
		{
			name: "订阅回调分发载荷",
			run: func(t *testing.T) []registry.Instance {
				sub := registrymocks.NewSubscriber()
				c := newTestClient(t, WithSubscriber(sub))
				defer func() { _ = c.Close(context.Background()) }()

				var got []registry.Instance
				fired := 0
				if err := c.SubscribeService(context.Background(), "svc-dispatch", func(instances []registry.Instance) {
					fired++
					got = instances
				}); err != nil {
					t.Fatalf("SubscribeService: %v", err)
				}

				pushed := rawInstances()
				sub.Push("svc-dispatch", pushed)
				if fired == 0 {
					t.Fatal("订阅回调未触发")
				}
				if pushed[0].Weight != 0 {
					t.Errorf("provider 入参被改写: pushed[0].Weight = %v, want 0", pushed[0].Weight)
				}

				// 同一推送的缓存视图（GetInstances）应与回调载荷一致。
				cacheView, err := c.GetInstances(context.Background(), "svc-dispatch")
				if err != nil {
					t.Fatalf("GetInstances: %v", err)
				}
				if len(cacheView) != 1 || cacheView[0].Weight != registry.DefaultInstanceWeight {
					t.Fatalf("缓存视图异常: %+v", cacheView)
				}
				return got
			},
		},
		{
			name: "GetAllInstances 出口",
			run: func(t *testing.T) []registry.Instance {
				disc := &registrymocks.Discoverer{AllInstances: rawInstances()}
				c := newTestClient(t, WithDiscoverer(disc))

				got, err := c.GetAllInstances(context.Background(), "svc-all")
				if err != nil {
					t.Fatalf("GetAllInstances: %v", err)
				}
				if disc.AllInstances[0].Weight != 0 {
					t.Errorf("provider 入参被改写: AllInstances[0].Weight = %v, want 0", disc.AllInstances[0].Weight)
				}
				return got
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := tc.run(t)
			if len(got) != 1 {
				t.Fatalf("出口实例数 = %d, want 1（权重归一 + 同 addr 去重）: %+v", len(got), got)
			}
			if got[0].Weight != registry.DefaultInstanceWeight {
				t.Fatalf("出口 Weight = %v, want %v（registry.DefaultInstanceWeight）", got[0].Weight, registry.DefaultInstanceWeight)
			}
		})
	}
}
