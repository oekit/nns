package client

import (
	"testing"

	"github.com/oekit/registry"
)

// TestPublishDedupe_ByAddr 钉住 #417：updateCache 发布点按 addr（IP:Port）去重。
// 注册中心返回同 addr 多条实例（不同实例 id/Metadata）时只保留首次出现的
// 一条，避免 httpx 等加权消费面按条目累加导致同 addr 双倍计权；不同 addr
// （同 IP 异端口 / 异 IP 同端口）与原始顺序原样保留；provider 入参缓冲不被
// 改写（#149 快照契约）。
func TestPublishDedupe_ByAddr(t *testing.T) {
	c := newTestClient(t)
	in := []registry.Instance{
		{IP: "10.0.0.1", Port: 8080, Weight: 10, Metadata: map[string]string{"id": "a1"}},
		{IP: "10.0.0.2", Port: 8080, Weight: 10, Metadata: map[string]string{"id": "b1"}},
		{IP: "10.0.0.1", Port: 8080, Weight: 99, Metadata: map[string]string{"id": "a2"}}, // 同 addr 重复
		{IP: "10.0.0.1", Port: 9090, Weight: 10, Metadata: map[string]string{"id": "a3"}}, // 同 IP 异端口
		{IP: "10.0.0.3", Port: 8080, Weight: 10, Metadata: map[string]string{"id": "c1"}}, // 异 IP 同端口
		{IP: "10.0.0.3", Port: 8080, Weight: 20, Metadata: map[string]string{"id": "c2"}}, // 同 addr 重复（尾部）
	}
	snap := c.updateCache("svc-dedupe", in)

	if len(snap) != 4 {
		t.Fatalf("published instances = %d, want 4 (same-addr duplicates dropped): %+v", len(snap), snap)
	}
	wantIDs := []string{"a1", "b1", "a3", "c1"}
	for i, want := range wantIDs {
		if got := snap[i].Metadata["id"]; got != want {
			t.Errorf("snap[%d].Metadata[id] = %q, want %q (first occurrence wins, order preserved)", i, got, want)
		}
	}
	if snap[0].IP != "10.0.0.1" || snap[0].Port != 8080 {
		t.Errorf("snap[0] = %s:%d, want 10.0.0.1:8080", snap[0].IP, snap[0].Port)
	}
	if len(in) != 6 {
		t.Fatalf("provider input mutated: len = %d, want 6", len(in))
	}
	if in[2].Weight != 99 || in[2].Metadata["id"] != "a2" {
		t.Errorf("provider input element mutated: %+v", in[2])
	}
}

// TestPublishDedupe_IPv6 同 addr 的 IPv6 形态同样去重（Addr 经
// net.JoinHostPort 归一为 [::1]:8080）。
func TestPublishDedupe_IPv6(t *testing.T) {
	c := newTestClient(t)
	snap := c.updateCache("svc-dedupe-v6", []registry.Instance{
		{IP: "::1", Port: 8080, Metadata: map[string]string{"id": "v1"}},
		{IP: "::1", Port: 8080, Metadata: map[string]string{"id": "v2"}},
	})
	if len(snap) != 1 || snap[0].Metadata["id"] != "v1" {
		t.Fatalf("snap = %+v, want single first IPv6 instance", snap)
	}
}
