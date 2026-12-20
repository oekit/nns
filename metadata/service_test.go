package metadata

import (
	"testing"

	"github.com/oekit/registry"
)

func TestInstance_Addr(t *testing.T) {
	inst := registry.Instance{IP: "10.0.0.1", Port: 8080}
	if inst.Addr() != "10.0.0.1:8080" {
		t.Errorf("expected '10.0.0.1:8080', got %q", inst.Addr())
	}
}

func TestInstance_Addr_SmallPort(t *testing.T) {
	inst := registry.Instance{IP: "127.0.0.1", Port: 80}
	if inst.Addr() != "127.0.0.1:80" {
		t.Errorf("expected '127.0.0.1:80', got %q", inst.Addr())
	}
}

func TestInstance_Addr_LargePort(t *testing.T) {
	inst := registry.Instance{IP: "192.168.1.1", Port: 65535}
	if inst.Addr() != "192.168.1.1:65535" {
		t.Errorf("expected '192.168.1.1:65535', got %q", inst.Addr())
	}
}

func TestNewServiceBasic_Defaults(t *testing.T) {
	sb := NewServiceBasic()
	if sb.ConnTimeout != DefaultConnTimeoutMS {
		t.Errorf("expected ConnTimeout %d, got %d", DefaultConnTimeoutMS, sb.ConnTimeout)
	}
	if sb.ReadTimeout != DefaultReadTimeoutMS {
		t.Errorf("expected ReadTimeout %d, got %d", DefaultReadTimeoutMS, sb.ReadTimeout)
	}
	if sb.WriteTimeout != DefaultWriteTimeoutMS {
		t.Errorf("expected WriteTimeout %d, got %d", DefaultWriteTimeoutMS, sb.WriteTimeout)
	}
	if sb.Retry != DefaultRetry {
		t.Errorf("expected Retry %d, got %d", DefaultRetry, sb.Retry)
	}
	if sb.Lb != LbRoundRobin {
		t.Errorf("expected LbRoundRobin, got %q", sb.Lb)
	}
}

// TestServiceBasic_ApplyDefaultsIfZero 回归（#378 P2）：零值兜底单源——
// 未配置（<=0）的超时项回填缺省，显式取值（含 1–49ms 低延迟有意取值）原样
// 保留；回填结果与 NewServiceBasic 一致（防双处默认值漂移）。
func TestServiceBasic_ApplyDefaultsIfZero(t *testing.T) {
	// 零值全兜底，结果与构造期缺省一致（防漂移断言）
	zero := &ServiceBasic{}
	zero.ApplyDefaultsIfZero()
	want := NewServiceBasic()
	if zero.ConnTimeout != want.ConnTimeout || zero.ReadTimeout != want.ReadTimeout || zero.WriteTimeout != want.WriteTimeout {
		t.Fatalf("backfilled timeouts must equal NewServiceBasic defaults, got %d/%d/%d want %d/%d/%d",
			zero.ConnTimeout, zero.ReadTimeout, zero.WriteTimeout,
			want.ConnTimeout, want.ReadTimeout, want.WriteTimeout)
	}
	// Retry/Lb 不回填：0 是合法语义（不重试）、"" 由消费端回落 roundrobin
	if zero.Retry != 0 {
		t.Errorf("Retry must not be backfilled (0 = no retry is valid), got %d", zero.Retry)
	}
	if zero.Lb != "" {
		t.Errorf("Lb must not be backfilled, got %q", zero.Lb)
	}

	// 显式值（含 1–49ms 低延迟有意取值，#127 口径）原样保留；负值按未配置回填
	b := &ServiceBasic{ConnectionConfig: ConnectionConfig{
		ConnTimeout:  20,
		ReadTimeout:  30,
		WriteTimeout: -1,
	}}
	b.ApplyDefaultsIfZero()
	if b.ConnTimeout != 20 || b.ReadTimeout != 30 {
		t.Fatalf("explicit small timeouts must be preserved, got %d/%d", b.ConnTimeout, b.ReadTimeout)
	}
	if b.WriteTimeout != DefaultWriteTimeoutMS {
		t.Fatalf("negative timeout must backfill to %d, got %d", DefaultWriteTimeoutMS, b.WriteTimeout)
	}
}

func TestServiceName_Fields(t *testing.T) {
	sn := ServiceName{
		FullName: "cn.infra.ops.myapp.http",
		Region:   "cn",
		Biz1:     "infra",
		Biz2:     "ops",
		Name:     "myapp",
		Protocol: "http",
	}
	if sn.FullName != "cn.infra.ops.myapp.http" {
		t.Errorf("unexpected FullName: %s", sn.FullName)
	}
	if sn.Region != "cn" {
		t.Errorf("unexpected Region: %s", sn.Region)
	}
}

func TestLbConstants(t *testing.T) {
	if LbRoundRobin != "roundrobin" {
		t.Errorf("unexpected LbRoundRobin: %s", LbRoundRobin)
	}
	if LbRandom != "random" {
		t.Errorf("unexpected LbRandom: %s", LbRandom)
	}
	if LbWeightedRandom != "weighted" {
		t.Errorf("unexpected LbWeightedRandom: %s", LbWeightedRandom)
	}
}
