package client

import (
	"context"
	"testing"
	"time"

	"github.com/oekit/registry"
	"github.com/oekit/registry/registrymocks"
)

// guardedResult 捕获一次调用是否 panic（nil 接口 ctx 解引用在旧实现上是
// runtime panic，recover 后转成可断言的失败证据）。
type guardedResult struct {
	err      error
	panicked any
}

func callGuarded(fn func() error) guardedResult {
	var res guardedResult
	func() {
		defer func() { res.panicked = recover() }()
		res.err = fn()
	}()
	return res
}

func callGuardedAsync(fn func() error) <-chan guardedResult {
	ch := make(chan guardedResult, 1)
	go func() {
		var res guardedResult
		defer func() {
			res.panicked = recover()
			ch <- res
		}()
		res.err = fn()
	}()
	return ch
}

// TestNilCtx_ExportedCtxEntries 表驱动钉住 #426：nns/client 导出 ctx 入口
// 必须做 nil 归一（contextx.OrBackground，与 Close 同口径），不得在
// ctx.Done() 解引用处 panic。
//
// 旧实现红（逐条）：
//   - WatchService(nil)：select 的 <-ctx.Done() 直接 nil 接口解引用 panic；
//   - SubscribeService(nil)：nil ctx 透传给 provider（注册回调内 ctx.Done 崩）；
//   - UnsubscribeService(nil) 在途订阅：awaitSlot 的 <-ctx.Done() panic；
//   - UnwatchService(nil) 在途监听：awaitSlot 的 <-ctx.Done() panic。
//
// 新实现绿：入口 + awaitSlot 统一归一为 context.Background()，全部正常返回。
func TestNilCtx_ExportedCtxEntries(t *testing.T) {
	cases := []struct {
		name string
		run  func(t *testing.T) guardedResult
	}{
		{
			name: "WatchService(nil) 入口直接调用",
			run: func(t *testing.T) guardedResult {
				store := registrymocks.NewConfigStore()
				c := newTestClient(t, WithConfigStore(store))
				defer func() { _ = c.Close(context.Background()) }()
				return callGuarded(func() error { return c.WatchService(nil, "dep-watch-nil") }) //nolint:staticcheck // #426：故意传 nil ctx 验证入口归一
			},
		},
		{
			name: "SubscribeService(nil) 透传非 nil ctx 给 provider",
			run: func(t *testing.T) guardedResult {
				sub := newGateSubscriber()
				close(sub.gate) // 放行注册，旧实现崩在 nil ctx.Done()
				c := newTestClient(t, WithSubscriber(sub))
				defer func() { _ = c.Close(context.Background()) }()
				return callGuarded(func() error {
					return c.SubscribeService(nil, "svc-sub-nil", func([]registry.Instance) {}) //nolint:staticcheck // #426：故意传 nil ctx 验证入口归一
				})
			},
		},
		{
			name: "UnsubscribeService(nil) 等在途订阅",
			run: func(t *testing.T) guardedResult {
				sub := newGateSubscriber()
				c := newTestClient(t, WithSubscriber(sub))
				defer func() { _ = c.Close(context.Background()) }()

				// 首个订阅进入 provider 注册后阻塞（forward 在途槽在位）。
				firstDone := make(chan error, 1)
				go func() {
					firstDone <- c.SubscribeService(context.Background(), "svc-unsub-nil", func([]registry.Instance) {})
				}()
				select {
				case <-sub.entered:
				case <-time.After(2 * time.Second):
					t.Fatal("首个订阅未进入 provider 注册（在途窗口未开启）")
				}

				// 退订以 nil ctx 并发进入：旧实现 awaitSlot panic，新实现停在
				// 在途等待，放行注册后完成退订。
				unsubCh := callGuardedAsync(func() error {
					return c.UnsubscribeService(nil, "svc-unsub-nil") //nolint:staticcheck // #426：故意传 nil ctx 验证入口归一
				})
				var res guardedResult
				got := false
				select {
				case res = <-unsubCh:
					// 旧实现立刻带 panic 返回；新实现不应在注册落地前返回。
					got = true
				case <-time.After(200 * time.Millisecond):
				}
				close(sub.gate)
				if err := <-firstDone; err != nil {
					t.Fatalf("首个订阅失败: %v", err)
				}
				if !got {
					select {
					case res = <-unsubCh:
					case <-time.After(3 * time.Second):
						t.Fatal("UnsubscribeService 未返回")
					}
				}
				return res
			},
		},
		{
			name: "UnwatchService(nil) 等在途监听",
			run: func(t *testing.T) guardedResult {
				store := newGatedConfigStore()
				close(store.stopRelease) // Stop 闸预放行：退订落地后立即回收
				c := newTestClient(t, WithConfigStore(store))
				defer func() { _ = c.Close(context.Background()) }()

				// 监听注册进入 ListenConfig 后阻塞（forward 在途槽在位）。
				watchDone := make(chan error, 1)
				go func() { watchDone <- c.WatchService(context.Background(), "dep-unwatch-nil") }()
				select {
				case <-store.listenEntered:
				case <-time.After(2 * time.Second):
					t.Fatal("监听注册未进入 ListenConfig（在途窗口未开启）")
				}

				unwatchCh := callGuardedAsync(func() error {
					return c.UnwatchService(nil, "dep-unwatch-nil") //nolint:staticcheck // #426：故意传 nil ctx 验证入口归一
				})
				var res guardedResult
				got := false
				select {
				case res = <-unwatchCh:
					// 旧实现立刻带 panic 返回；新实现不应在注册落地前返回。
					got = true
				case <-time.After(200 * time.Millisecond):
				}
				close(store.listenRelease)
				if err := <-watchDone; err != nil {
					t.Fatalf("WatchService 失败: %v", err)
				}
				if !got {
					select {
					case res = <-unwatchCh:
					case <-time.After(3 * time.Second):
						t.Fatal("UnwatchService 未返回")
					}
				}
				return res
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			res := tc.run(t)
			if res.panicked != nil {
				t.Fatalf("nil ctx 归一缺失：调用 panic: %v", res.panicked)
			}
			if res.err != nil {
				t.Fatalf("期望 nil error，实得: %v", res.err)
			}
		})
	}
}
