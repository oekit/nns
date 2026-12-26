package client

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/oekit/registry/registrymocks"
)

// unboundedListenStore：ListenConfig 忽略 ctx 挂在 gate 上（模拟 SDK 注册
// 比 Close 预算慢），StopListenConfig 记录每次收到的 ctx 是否带 deadline。
type unboundedListenStore struct {
	*registrymocks.ConfigStore

	listenEntered chan struct{}
	listenRelease chan struct{}
	listenOnce    sync.Once

	mu              sync.Mutex
	stopHasDeadline []bool
	stopDeadlines   []time.Duration
}

func newUnboundedListenStore() *unboundedListenStore {
	return &unboundedListenStore{
		ConfigStore:   registrymocks.NewConfigStore(),
		listenEntered: make(chan struct{}),
		listenRelease: make(chan struct{}),
	}
}

func (s *unboundedListenStore) ListenConfig(ctx context.Context, dataID, group string, onChange func(string)) error {
	s.listenOnce.Do(func() { close(s.listenEntered) })
	<-s.listenRelease
	return s.ConfigStore.ListenConfig(context.Background(), dataID, group, onChange)
}

func (s *unboundedListenStore) StopListenConfig(ctx context.Context, dataID, group string) error {
	deadline, ok := ctx.Deadline()
	s.mu.Lock()
	s.stopHasDeadline = append(s.stopHasDeadline, ok)
	if ok {
		s.stopDeadlines = append(s.stopDeadlines, time.Until(deadline))
	}
	s.mu.Unlock()
	return s.ConfigStore.StopListenConfig(ctx, dataID, group)
}

// #405 回归：Close 按预算返回后，watchRegister 的「注册成功补偿取消」
// 必须带预算（对齐 ensureSubscribe 的补偿注销口径），不得用裸
// context.Background()——SDK 挂起时补偿会无限期挂住（goroutine + 监听器泄漏）。
func TestWatchRegisterCompensationUsesBoundedContext(t *testing.T) {
	store := newUnboundedListenStore()
	c := New(WithConfigStore(store))

	ctxW, cancelW := context.WithCancel(context.Background())
	defer cancelW()
	go func() {
		<-store.listenEntered
		cancelW() // WatchService 等待方返回，后台注册仍挂在 ListenConfig 上
	}()
	if err := c.WatchService(ctxW, "svc"); err == nil {
		t.Fatal("WatchService should return ctx.Err after cancel")
	}

	closeCtx, cancelClose := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancelClose()
	_ = c.Close(closeCtx)

	// 放行在途注册 ⇒ 走 closed 补偿分支
	close(store.listenRelease)

	deadline := time.Now().Add(3 * time.Second)
	var has []bool
	var budgets []time.Duration
	for time.Now().Before(deadline) {
		store.mu.Lock()
		has = append([]bool(nil), store.stopHasDeadline...)
		budgets = append([]time.Duration(nil), store.stopDeadlines...)
		store.mu.Unlock()
		if len(has) >= 2 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if len(has) < 2 {
		t.Fatalf("expected 2 StopListenConfig calls (Close + compensation), got %d", len(has))
	}
	if !has[1] {
		t.Fatal("compensation StopListenConfig ran with no deadline (unbounded context.Background()) after Close returned")
	}
	if budgets[1] > closeDefaultTimeout+time.Second {
		t.Fatalf("compensation StopListenConfig budget = %v, want <= closeDefaultTimeout (%v)", budgets[1], closeDefaultTimeout)
	}
}
