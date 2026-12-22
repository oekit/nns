package client

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/oekit/registry"
	"github.com/oekit/registry/registrymocks"
)

// blockingStopConfigStore：首次 StopListenConfig 阻塞并失败，之后的调用
// 正常落到内嵌 registrymocks.ConfigStore 清理监听。用于钉住「并发
// UnwatchService 在途 + 失败」与 Close 的竞态。
type blockingStopConfigStore struct {
	*registrymocks.ConfigStore

	mu        sync.Mutex
	stopCalls int

	firstEntered chan struct{}
	firstRelease chan struct{}
	firstOnce    sync.Once
	failFirst    bool
}

func newBlockingStopConfigStore() *blockingStopConfigStore {
	return &blockingStopConfigStore{
		ConfigStore:  registrymocks.NewConfigStore(),
		firstEntered: make(chan struct{}),
		firstRelease: make(chan struct{}),
		failFirst:    true,
	}
}

func (s *blockingStopConfigStore) StopListenConfig(ctx context.Context, dataID, group string) error {
	s.mu.Lock()
	s.stopCalls++
	call := s.stopCalls
	failFirst := s.failFirst
	s.mu.Unlock()

	if call == 1 {
		s.firstOnce.Do(func() { close(s.firstEntered) })
		select {
		case <-s.firstRelease:
		case <-ctx.Done():
			return ctx.Err()
		}
		if failFirst {
			return errors.New("stop listen boom")
		}
	}
	return s.ConfigStore.StopListenConfig(ctx, dataID, group)
}

func (s *blockingStopConfigStore) stopCallCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stopCalls
}

// TestClose_WaitsInflightUnwatchFailure_NoMarkerRevival 钉住两处修复：
//  1. Close 必须快照并等待反向在途退订（unwatching），不能只等正向
//     watching——否则 Unwatch 的 onClaimed 已摘掉 watchedServices 标记，
//     Close 看不到该服务、不等它就返回；
//  2. 在途 Unwatch 的 StopListenConfig 失败后，onFailure 不得在 Close
//     之后复活 watchedServices 标记；且 Close 把反向 key 纳入清理清单、
//     兜底重试 Stop，监听不得残留。
func TestClose_WaitsInflightUnwatchFailure_NoMarkerRevival(t *testing.T) {
	store := newBlockingStopConfigStore()
	c := newTestClient(t, WithConfigStore(store))
	ctx := context.Background()

	if err := c.WatchService(ctx, "svc-cfg"); err != nil {
		t.Fatalf("WatchService: %v", err)
	}
	if got := store.ListeningCountFor("svc-cfg", "DEFAULT_GROUP"); got != 1 {
		t.Fatalf("precondition: listener count = %d, want 1", got)
	}

	// 1) Unwatch 进入在途退订并在 provider Stop 上阻塞。
	unwatchErr := make(chan error, 1)
	go func() { unwatchErr <- c.UnwatchService(ctx, "svc-cfg") }()
	select {
	case <-store.firstEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("UnwatchService never entered StopListenConfig")
	}

	// 2) 并发 Close：必须先等反向在途退订出结果。
	closeErr := make(chan error, 1)
	go func() { closeErr <- c.Close(ctx) }()
	select {
	case err := <-closeErr:
		t.Fatalf("Close returned before in-flight Unwatch resolved (err=%v)", err)
	case <-time.After(200 * time.Millisecond):
	}

	// 3) 放行首次 Stop（注入失败）：Unwatch 上抛错误，标记不得复活。
	close(store.firstRelease)
	if err := <-unwatchErr; err == nil {
		t.Fatal("expected UnwatchService to surface StopListenConfig failure")
	}
	select {
	case err := <-closeErr:
		if err != nil {
			t.Fatalf("Close should retry StopListenConfig successfully and return nil, got %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Close did not return after in-flight Unwatch resolved")
	}

	c.mu.RLock()
	_, stillWatched := c.watchedServices["svc-cfg"]
	c.mu.RUnlock()
	if stillWatched {
		t.Fatal("close-then-failure revived watchedServices marker on closed client")
	}
	if got := store.ListeningCountFor("svc-cfg", "DEFAULT_GROUP"); got != 0 {
		t.Fatalf("listener residue after Close: count = %d, want 0", got)
	}
	if got := store.stopCallCount(); got != 2 {
		t.Fatalf("StopListenConfig calls = %d, want 2 (in-flight Unwatch + Close retry)", got)
	}
}

// blockingUnsubSubscriber：首次 Unsubscribe 阻塞并失败，后续调用成功并
// 真正移除订阅。用于钉住订阅侧反向在途退订与 Close 的竞态。
type blockingUnsubSubscriber struct {
	mu           sync.Mutex
	active       map[string]bool
	unsubCalls   int
	firstEntered chan struct{}
	firstRelease chan struct{}
	firstOnce    sync.Once
	failFirst    bool
}

func newBlockingUnsubSubscriber() *blockingUnsubSubscriber {
	return &blockingUnsubSubscriber{
		active:       make(map[string]bool),
		firstEntered: make(chan struct{}),
		firstRelease: make(chan struct{}),
		failFirst:    true,
	}
}

func (s *blockingUnsubSubscriber) Subscribe(_ context.Context, serviceName string, _ func([]registry.Instance)) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.active[serviceName] = true
	return nil
}

func (s *blockingUnsubSubscriber) Unsubscribe(ctx context.Context, serviceName string) error {
	s.mu.Lock()
	s.unsubCalls++
	call := s.unsubCalls
	failFirst := s.failFirst
	s.mu.Unlock()

	if call == 1 {
		s.firstOnce.Do(func() { close(s.firstEntered) })
		select {
		case <-s.firstRelease:
		case <-ctx.Done():
			return ctx.Err()
		}
		if failFirst {
			return errors.New("unsubscribe boom")
		}
	}
	s.mu.Lock()
	delete(s.active, serviceName)
	s.mu.Unlock()
	return nil
}

func (s *blockingUnsubSubscriber) unsubscribeCallCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.unsubCalls
}

func (s *blockingUnsubSubscriber) activeCount(serviceName string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.active[serviceName] {
		return 1
	}
	return 0
}

// TestClose_WaitsInflightUnsubscribeFailure_RetriesAndCleans 钉住订阅侧：
// Close 必须等待在途 UnsubscribeService（unsubscribing）出结果再清理；
// 首次退订失败后本地 subscribedServices 已摘除，Close 仍须把该 key 纳入
// 注销清单兜底重试，provider 侧监听不得残留。
func TestClose_WaitsInflightUnsubscribeFailure_RetriesAndCleans(t *testing.T) {
	sub := newBlockingUnsubSubscriber()
	c := newTestClient(t, WithSubscriber(sub))
	ctx := context.Background()

	if err := c.SubscribeService(ctx, "svc-sub", func([]registry.Instance) {}); err != nil {
		t.Fatalf("SubscribeService: %v", err)
	}
	if got := sub.activeCount("svc-sub"); got != 1 {
		t.Fatalf("precondition: active subscriber = %d, want 1", got)
	}

	unsubErr := make(chan error, 1)
	go func() { unsubErr <- c.UnsubscribeService(ctx, "svc-sub") }()
	select {
	case <-sub.firstEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("UnsubscribeService never entered provider Unsubscribe")
	}

	closeErr := make(chan error, 1)
	go func() { closeErr <- c.Close(ctx) }()
	select {
	case err := <-closeErr:
		t.Fatalf("Close returned before in-flight Unsubscribe resolved (err=%v)", err)
	case <-time.After(200 * time.Millisecond):
	}

	close(sub.firstRelease)
	if err := <-unsubErr; err == nil {
		t.Fatal("expected UnsubscribeService to surface provider failure")
	}
	select {
	case err := <-closeErr:
		if err != nil {
			t.Fatalf("Close should retry Unsubscribe successfully and return nil, got %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Close did not return after in-flight Unsubscribe resolved")
	}

	if got := sub.unsubscribeCallCount(); got != 2 {
		t.Fatalf("Unsubscribe calls = %d, want 2 (in-flight Unsubscribe + Close retry)", got)
	}
	if got := sub.activeCount("svc-sub"); got != 0 {
		t.Fatalf("subscriber listener residue after Close: active = %d, want 0", got)
	}
	c.callbackMu.Lock()
	subscribed := c.subscribedServices["svc-sub"]
	callbacks := len(c.instanceCallbacks["svc-sub"])
	c.callbackMu.Unlock()
	if subscribed || callbacks != 0 {
		t.Fatalf("local subscription state residue after Close: subscribed=%v callbacks=%d", subscribed, callbacks)
	}
}
