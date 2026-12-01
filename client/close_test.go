package client

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/oekit/registry"
)

// ctxRecordingSubscriber 记录 Unsubscribe 收到的 ctx，并让注销失败。
type ctxRecordingSubscriber struct {
	mu         sync.Mutex
	deadline   bool
	deadlineAt time.Time
	calls      int
}

func (s *ctxRecordingSubscriber) Subscribe(ctx context.Context, service string, cb func([]registry.Instance)) error {
	return nil
}

func (s *ctxRecordingSubscriber) Unsubscribe(ctx context.Context, service string) error {
	s.mu.Lock()
	s.calls++
	_, s.deadline = ctx.Deadline()
	s.deadlineAt, _ = ctx.Deadline()
	s.mu.Unlock()
	return errors.New("unsubscribe boom")
}

func (s *ctxRecordingSubscriber) state() (deadline bool, calls int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.deadline, s.calls
}

// TestCloseWithContext_BoundedAndSurfacesError 回归测试：关闭流程的 ctx 必须是
// **有界的**，且关闭错误不得被吞掉。
//
// 缺陷成因：Close 内部用 context.Background() 调 SDK 的 Unsubscribe /
// StopListenConfig ⇒ SDK 不响应时 Close **永久挂住**（调用方无从得知卡在哪
// 一步）；且失败只记日志、调用方拿不到任何错误。
//
// 修法：新增 CloseWithContext(ctx)——ctx 透传给调用方，Close 入口走默认 5s
// 上限；关闭错误原样返回（Close 入口仍只记日志，因为它没有返回值可给）。
func TestCloseWithContext_BoundedAndSurfacesError(t *testing.T) {
	sub := &ctxRecordingSubscriber{}
	c := New(WithSubscriber(sub))

	if err := c.SubscribeService(context.Background(), "svc", func([]registry.Instance) {}); err != nil {
		t.Fatalf("SubscribeService: %v", err)
	}

	err := c.Close(context.Background())
	if err == nil {
		t.Fatal("关闭失败（unsubscribe boom）应被返回，而不是被吞掉")
	}

	deadline, calls := sub.state()
	if calls == 0 {
		t.Fatal("Unsubscribe 未被调用")
	}
	if !deadline {
		t.Fatal("Unsubscribe 收到的 ctx **没有 deadline**：关闭流程仍是无界的（SDK 不响应时永久挂住）")
	}
}

// TestClose_UsesBoundedContext Close（无 ctx 入口）也必须走有界 ctx。
func TestClose_UsesBoundedContext(t *testing.T) {
	sub := &ctxRecordingSubscriber{}
	c := New(WithSubscriber(sub))
	if err := c.SubscribeService(context.Background(), "svc", func([]registry.Instance) {}); err != nil {
		t.Fatalf("SubscribeService: %v", err)
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		c.Close(context.Background())
	}()

	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("Close 永久挂住：内部 ctx 无界")
	}

	deadline, _ := sub.state()
	if !deadline {
		t.Fatal("Close 入口也应使用有界 ctx（默认上限）")
	}
}

// TestClose_Idempotent Close 与 CloseWithContext 共享同一个 sync.Once：
// 重复调用只有第一次真正执行（仓库硬规则：Close 幂等）。
func TestClose_Idempotent(t *testing.T) {
	sub := &ctxRecordingSubscriber{}
	c := New(WithSubscriber(sub))
	if err := c.SubscribeService(context.Background(), "svc", func([]registry.Instance) {}); err != nil {
		t.Fatalf("SubscribeService: %v", err)
	}

	_ = c.Close(context.Background())
	_ = c.Close(context.Background())
	c.Close(context.Background())

	_, calls := sub.state()
	if calls != 1 {
		t.Fatalf("Close 重复调用应只执行一次，实得 %d 次", calls)
	}
}

// TestClose_ReplaySameError 回归（第七轮审计 Lane3 P3，家族范本 middleware
// BufferedSink#209）：Close 的错误终态回放——重复调用错误一致。缺陷成因：
// errs 声明在 closeOnce 闭包外、errors.Join 在闭包外返回，二次 Close 的
// errs 是新初始化的空切片、Once 跳过闭包 ⇒ 恒返 nil，与 godoc「重复调用
// 错误一致」承诺失配（依赖「Close 返回 nil = 已清理」的关停编排被误导）。
func TestClose_ReplaySameError(t *testing.T) {
	sub := &ctxRecordingSubscriber{}
	c := New(WithSubscriber(sub))
	if err := c.SubscribeService(context.Background(), "svc", func([]registry.Instance) {}); err != nil {
		t.Fatalf("SubscribeService: %v", err)
	}

	first := c.Close(context.Background())
	if first == nil {
		t.Fatal("首次 Close 应返回 unsubscribe boom 错误")
	}
	second := c.Close(context.Background())
	if second == nil {
		t.Fatal("二次 Close 应回放首调终态（unsubscribe boom），实得 nil")
	}
	if second.Error() != first.Error() {
		t.Fatalf("二次 Close 应回放同一终态：first=%v second=%v", first, second)
	}
}

// TestClose_ReplayNilAfterSuccess 成功关停后的二次 Close 返回 nil：终态
// 回放的 nil 也是同一份终态，不是「跳过执行的假成功」歧义。
func TestClose_ReplayNilAfterSuccess(t *testing.T) {
	c := New(WithMockMode(true))
	if err := c.Close(context.Background()); err != nil {
		t.Fatalf("首次 Close: %v", err)
	}
	if err := c.Close(context.Background()); err != nil {
		t.Fatalf("成功后二次 Close 应返回 nil，实得 %v", err)
	}
}

// TestClose_HonorsCallerDeadline 回归（第七轮审计 Lane3 P3）：内部预算取
// min(调用方 deadline, 5s)——调用方显式给长预算（30s）就按调用方预算收敛
// （头部「ctx 由调用方给」承诺成立），不再被无条件偷缩到 5s；无 deadline
// 的兜底 5s 由 TestCloseWithContext_BoundedAndSurfacesError 钉住。
func TestClose_HonorsCallerDeadline(t *testing.T) {
	sub := &ctxRecordingSubscriber{}
	c := New(WithSubscriber(sub))
	if err := c.SubscribeService(context.Background(), "svc", func([]registry.Instance) {}); err != nil {
		t.Fatalf("SubscribeService: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_ = c.Close(ctx)

	_, calls := sub.state()
	if calls == 0 {
		t.Fatal("Unsubscribe 未被调用")
	}
	remaining := time.Until(sub.deadlineAt)
	if remaining < 20*time.Second {
		t.Fatalf("调用方 30s 预算被偷缩：Unsubscribe ctx 剩余预算仅 %v（应按调用方预算收敛，封顶 5s 只兜无 deadline 的底）", remaining)
	}
}
