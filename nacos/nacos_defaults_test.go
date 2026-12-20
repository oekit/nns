package nacos

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/oekit/logx"
	nns "github.com/oekit/nns"
	nacospkg "github.com/oekit/registry/nacos"
)

// captureLogger 实现 logx.Logger：把日志行留在内存供断言（#210——appendNacosDefaults
// 两段构造是否都被尝试，只能从 Warn 日志判定）。未覆盖的方法继承 logx.Nop()
// （空转）；With* 派生返回自身，保证 logx.Delegating 的
// Default().WithAttrs(...) 解析链仍落回本捕获器（与 client 包测试同款形态）。
type captureLogger struct {
	logx.Logger // Nop 基底
	mu          sync.Mutex
	lines       []string
}

func (c *captureLogger) Info(msg string, kv ...any)  { c.record("INFO", msg, kv) }
func (c *captureLogger) Warn(msg string, kv ...any)  { c.record("WARN", msg, kv) }
func (c *captureLogger) Error(msg string, kv ...any) { c.record("ERROR", msg, kv) }

func (c *captureLogger) record(level, msg string, kv []any) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lines = append(c.lines, level+" "+msg+" "+fmt.Sprint(kv...))
}

func (c *captureLogger) WithAttrs(...logx.Attr) logx.Logger  { return c }
func (c *captureLogger) WithGroup(string) logx.Logger        { return c }
func (c *captureLogger) WithService(string) logx.Logger      { return c }
func (c *captureLogger) WithCtx(context.Context) logx.Logger { return c }

func (c *captureLogger) contains(substr string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, l := range c.lines {
		if strings.Contains(l, substr) {
			return true
		}
	}
	return false
}

func (c *captureLogger) snapshot() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.lines...)
}

// captureLogs 把进程默认 logger 换成捕获器，测试结束自动还原。
func captureLogs(t *testing.T) *captureLogger {
	t.Helper()
	c := &captureLogger{Logger: logx.Nop()}
	prev := logx.Default()
	logx.SetDefault(c)
	t.Cleanup(func() { logx.SetDefault(prev) })
	return c
}

// TestAppendNacosDefaults_ConfigAttemptedAfterNamingFailure 回归（#210）：
// naming 与 config 是两次彼此独立的 SDK 构造（各自持有 gRPC 连接与后台
// goroutine、各自有 closer）——naming 失败只降级 naming 面，config 段必须
// 继续执行。修复前 naming 失败 early return 把后半段整段跳过：ServiceConfig
// 恒回 ErrConfigStoreUnavailable、WatchService 因 configStore==nil 直接
// no-op，配置拉取/热更整面静默失效，而日志只提 cache/static、不提配置中心。
func TestAppendNacosDefaults_ConfigAttemptedAfterNamingFailure(t *testing.T) {
	logs := captureLogs(t)

	// 空 addr：两次 SDK 构造都在 buildNacosConfig 快速失败（parseAddr 报错），
	// 不会创建 SDK client 或起后台 goroutine——本用例只钉控制流与日志面。
	_, _, _ = appendNacosDefaults(nil, nacospkg.Bootstrap{})

	if !logs.contains("create naming client failed") {
		t.Fatalf("naming 构造失败应记 Warn, captured: %v", logs.snapshot())
	}
	if !logs.contains("create config client failed") {
		t.Fatalf("#210 回归：naming 失败后 config 段被整段跳过（配置面静默失效）, captured: %v",
			logs.snapshot())
	}
}

// TestNew_MockMode_NoSDKCloser 钉 ProviderFunc 契约（治理审计 §1.2 迁入时补）：
// mock 模式下 New 不创建 SDK 连接（无 closer）——经 NewWithProvider 的返回面
// 无法直接观测 sdkClose，这里以「构造不触 SDK、Close 正常返回」钉住外部可
// 观测行为面（naming/config 客户端均未创建）。
func TestNew_MockMode_NoSDKCloser(t *testing.T) {
	c := New(nacospkg.Bootstrap{}, nns.WithMockMode(true))
	if err := c.Close(context.Background()); err != nil {
		t.Fatalf("mock mode Close must not error, got: %v", err)
	}
	// mock 是显式声明形态：装配未触 SDK，不构成降级（#378）
	if c.Degraded() || c.ProviderErr() != nil {
		t.Fatalf("mock mode must not report degradation, got degraded=%v err=%v", c.Degraded(), c.ProviderErr())
	}
}

// TestNew_ProviderDegradeQueryable 回归（#378 P2）：非 mock 下两侧 SDK 构造
// 失败只 Warn 自降级（#210 独立不连坐），降级状态经 NNSClient.Degraded() /
// ProviderErr() 可查询——缺了哪一侧不再只能从启动日志里翻。空 addr 让两次
// SDK 构造都在 parseAddr 快速失败，不会创建 SDK client 或起后台 goroutine。
func TestNew_ProviderDegradeQueryable(t *testing.T) {
	logs := captureLogs(t)

	c := New(nacospkg.Bootstrap{})

	if !c.Degraded() {
		t.Fatal("both-side SDK construction failure must be queryable via Degraded (#378)")
	}
	err := c.ProviderErr()
	if err == nil {
		t.Fatal("ProviderErr must carry the joined degradation errors")
	}
	// #210 两侧独立不连坐：naming 与 config 的降级点各自点名，聚合串里同时可见
	for _, part := range []string{"naming client", "config client"} {
		if !strings.Contains(err.Error(), part) {
			t.Fatalf("ProviderErr must name %q (#210 both sides degrade independently), got: %v", part, err)
		}
	}
	// Warn 日志语义不变（降级仍留痕，Record 只是补查询面）
	if !logs.contains("create naming client failed") || !logs.contains("create config client failed") {
		t.Fatalf("degradation Warn logs must be preserved, captured: %v", logs.snapshot())
	}
	if err := c.Close(context.Background()); err != nil {
		t.Fatalf("degraded instance Close must not error (no SDK clients created), got: %v", err)
	}
}
