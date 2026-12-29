package client

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/oekit/concurrency/async"
	"github.com/oekit/logx"
	"github.com/oekit/nns/metadata"
	"github.com/oekit/pkg/contextx"
	pkgerrors "github.com/oekit/pkg/errors"
)

// LocalServiceInit 初始化本地服务，从 Nacos 配置中心拉取服务配置。
//
// 错误语义（#378，对齐同文件 LoadDepService 的聚合上抛口径与门面 GetService
// 的 #77「不静默降级默认超时值」判例）：
//   - **严格**：配置拉取失败（GetConfig 错误）或配置 JSON 损坏
//     （Unmarshal 失败）时，按 LoadDepService 同款口径包装后聚合上抛——
//     此前只 Warn 并返回 nil error，NNSClient.Init 因此对配置失败返回成功，
//     服务以全默认超时/重试静默启动（fail-fast 调用方无从感知）。
//   - 未注入 ConfigStore（非 mock）：维持 Warn + 默认值 + nil——构造期声明的
//     零依赖形态（与 WatchService 的 no-op nil 同源），构造期降级的可查询面
//     见门面 ProviderErr/Degraded（#378 P2）。
//   - Mock 模式：取 localServiceConfig（未配置则默认值），不报错。
//
// 无论错误与否，解析成功的字段与默认值兜底都照常绑定发布（LoadDepService
// 「尽力而为 + 聚合上抛」同款）：错误可见、服务可用，降级与否由调用方决策。
func (c *ServiceClient) LocalServiceInit(ctx context.Context, serviceName string) (*metadata.ServiceBasic, error) {
	nnsLog.Info("initializing local service", "service", serviceName)

	// Mock 模式或有本地配置：构造深拷贝 + 默认值归一化（BindServiceBasic，
	// 与非 mock 路径同口径），内部持有独立副本、对外返回浅拷贝快照（#154
	// 同一契约：返回指针写顶层字段不得污染内部）。
	if c.mockMode {
		var basic *metadata.ServiceBasic
		c.mu.Lock()
		if configured, ok := c.localServiceConfig[serviceName]; ok && configured != nil {
			basic = cloneServiceBasic(configured)
		} else {
			basic = metadata.NewServiceBasic()
		}
		c.mu.Unlock()
		c.BindServiceBasic(serviceName, basic)
		c.mu.Lock()
		c.selfServiceName = serviceName
		c.localService = basic
		c.mu.Unlock()
		return snapshotServiceBasic(basic), nil
	}

	// 网络 IO（GetConfig，SDK 默认 5s 超时）在锁外完成：c.mu 同时保护请求
	// 路径的 GetServiceBasic，持锁跨 IO 会让已就绪服务的请求被未就绪配置
	// 卡住（balancerCache 同类问题已修过，这里是漏网的两处之一）。
	// 历史数据竞争的根源是"锁内发布 c.localService 后继续改共享对象"，
	// 改为本地副本构建完再锁内一次性发布，与 WatchService 回调无竞争。
	basic := metadata.NewServiceBasic()

	var errs []error
	if c.configStore != nil {
		content, err := c.configStore.GetConfig(ctx, serviceName, c.configGroup)
		switch {
		case err != nil:
			errs = append(errs, pkgerrors.Wrapf(err, "get config [%s]", serviceName))
		case content != "":
			if err := json.Unmarshal([]byte(content), basic); err != nil {
				errs = append(errs, pkgerrors.Wrapf(err, "unmarshal config [%s]", serviceName))
			}
		}
	} else {
		nnsLog.Warn("config store not available, using default config")
	}

	c.BindServiceBasic(serviceName, basic)

	c.mu.Lock()
	c.selfServiceName = serviceName
	c.localService = basic
	c.mu.Unlock()

	// "service" 字段在本包的既定语义是服务名字符串（同文件其余日志同口径）；
	// 此前这里塞了 *ServiceBasic 结构体指针，结构化管道按 service 字段
	// 聚类/索引时读到一个 JSON 对象而非字符串，无法按服务名归档（#213）。
	nnsLog.Info("local service initialized", "service", serviceName)
	// 返回浅拷贝快照而非内部活指针：调用方经返回指针写顶层字段（如
	// ConnTimeout）不得污染 c.localService / GetServiceBasic 视图。
	return snapshotServiceBasic(basic), errors.Join(errs...)
}

// LoadDepService 加载依赖服务的配置信息。
// 采用尽力而为策略：即使某个服务加载失败，也会继续加载其余服务。
// 所有遇到的错误将通过 errors.Join 聚合后返回。
func (c *ServiceClient) LoadDepService(ctx context.Context, serviceNames []string) error {
	// GetConfig 网络 IO 在锁外逐服务完成（本地 map 暂存结果），最后持锁
	// 一次性提交——此前整个循环持写锁，任一服务配置慢都会卡住请求路径的
	// GetServiceBasic 与 WatchService 回调。
	var errs []error
	pending := make(map[string]*metadata.ServiceBasic, len(serviceNames))

	for _, sn := range serviceNames {
		dep := metadata.NewServiceBasic()

		// Mock 模式或有本地配置（localServiceConfig 仅构造期写入，只读安全）
		// 深拷贝后再进入统一 Bind 提交，避免与注入对象共享可变嵌套字段。
		if c.mockMode {
			if basic, ok := c.localServiceConfig[sn]; ok && basic != nil {
				dep = cloneServiceBasic(basic)
			}
			pending[sn] = dep
			continue
		}

		if c.configStore == nil {
			nnsLog.Warn("config store not available, using default", "service", sn)
			pending[sn] = dep
			continue
		}

		content, err := c.configStore.GetConfig(ctx, sn, c.configGroup)
		if err != nil {
			errs = append(errs, pkgerrors.Wrapf(err, "get config [%s]", sn))
			pending[sn] = dep
			continue
		}

		if content != "" {
			if err := json.Unmarshal([]byte(content), dep); err != nil {
				errs = append(errs, pkgerrors.Wrapf(err, "unmarshal config [%s]", sn))
			}
		}

		pending[sn] = dep
		nnsLog.Info("dep service loaded", "service", sn)
	}

	// 持锁一次性提交（BindServiceBasic 原地改 basic，必须与发布同帧）
	c.mu.Lock()
	for sn, dep := range pending {
		c.BindServiceBasic(sn, dep)
		c.depService[sn] = dep
	}
	c.mu.Unlock()

	return errors.Join(errs...)
}

// WatchService 监听指定服务的配置变更，返回本次监听注册的结果（#211）。
// 内部做去重：同一 serviceName 只注册一次监听。
//
// 返回值语义：
//   - 监听已落地（含此前已在监听的幂等路径）：nil；
//   - ListenConfig 注册失败：包装了服务名的错误——去重标记已回滚，可直接
//     重试本方法（与 UnwatchService 失败上抛同口径）；
//   - 等待期间 ctx 取消：ctx.Err()（后台注册可能仍会落地，结果不再回传）；
//   - Mock 模式 / 未注入 ConfigStore / Close 后：幂等 no-op，nil。
//
// 等待语义（#211）：注册仍在后台 goroutine 落地（#170 的在途交接语义不变
// ——UnwatchService/Close 照旧等在途槽出结果），本方法等到该次注册出结果
// 再返回：调用方在返回时刻即可判定热更挂没挂上，不再只能从一条 Warn 里猜
// （此前 void 返回 + 仅 Warn，启动「成功」而热更静默失效）。等待只挂在调用
// 方 goroutine 上，不持锁、不改热更回调路径，预算由调用方 ctx 约束。
//
// 在途可见性（#170）：去重标记与在途登记槽（watching）同帧发布——从标记
// 置位起整个注册期（含 ListenConfig 异步落地之前）对 UnwatchService/Close
// 可见，取消必须等注册出结果后再发（否则 dataId 粒度取消对未注册监听是
// no-op，监听随后落地成孤儿）。并发纪律：有在途退订（unwatching 在位）时
// 本方法先等退订出结果再登记——否则本方监听落地后可能被在途退订按 dataId
// 一并拆除，而本地标记已置位 ⇒ 永不重注册 ⇒ 热更静默失联（与 ensureSubscribe
// 等待 unsubscribing 同构）。
func (c *ServiceClient) WatchService(ctx context.Context, serviceName string) error {
	ctx = contextx.OrBackground(ctx)
	if c.mockMode || c.configStore == nil {
		return nil
	}

	watchInflight := c.watchInflight()
	for {
		c.mu.Lock()
		// Close 后（终结语义）直接 no-op：不标记，否则残留去重标记
		if c.closed.Load() {
			c.mu.Unlock()
			return nil
		}
		// #170：有在途退订 ⇒ 等它出结果再登记（不持锁等待）。醒来后重新
		// 决策：退订可能已把标记摘除（本方重新登记）或已回滚（幂等重入）。
		// ctx 取消时直接返回——未登记、未注册，调用方按未监听处理。
		if ucall, ok := watchInflight.inflightLocked(inflightReverse, serviceName); ok {
			c.mu.Unlock()
			if err := awaitSlot(ctx, ucall); err != nil {
				return err
			}
			continue
		}
		if c.watchedServices[serviceName] {
			// 已在监听：有他方在途注册则等它出结果再决策（#211——失败的
			// 注册已回滚标记，醒来后本方接手重试，与 ensureSubscribe 等待
			// 在途注册同构；直接返回 nil 会在「前一个注册失败」时谎报成功）。
			if call, ok := watchInflight.inflightLocked(inflightForward, serviceName); ok {
				c.mu.Unlock()
				if err := awaitSlot(ctx, call); err != nil {
					return err
				}
				continue
			}
			c.mu.Unlock()
			return nil
		}
		if c.watchedServices == nil {
			c.watchedServices = make(map[string]bool)
		}
		c.watchedServices[serviceName] = true
		// #170：在途登记槽与去重标记同帧发布，注册全程对退订/Close 可见。
		call := watchInflight.claimLocked(inflightForward, serviceName)
		c.mu.Unlock()

		async.GoSafe(func() {
			c.watchRegister(ctx, serviceName, call)
		})

		// #211：等本次注册出结果再返回——热更挂没挂上在返回时刻可判定。
		// 注册本体仍在后台落地（不持锁、不改在途交接语义），这里只等结果；
		// ctx 取消即返回，后台注册随后照常完成或失败（标记随之回滚）。
		select {
		case <-call.done:
			if call.err != nil {
				return pkgerrors.Wrapf(call.err, "listen config [%s]", serviceName)
			}
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// watchRegister 是 WatchService 后台注册 goroutine 的主体（#170 自
// WatchService 拆出）：ListenConfig 落地 → 失败回滚去重标记并把错误按
// 「err 先于 close(done)」协议写进在途槽（inflightMachine.fail，#211/#227，
// 供等待中的 WatchService 上抛）；成功后补偿复查（closed **或已被 Unwatch**
// ——标记被摘 ⇒ 取消先于本注册落地成了 no-op，立即补一次 StopListenConfig
// 把竞态窗口收到「注册+补偿」内部）；收场先摘在途槽再唤醒等待者
// （inflightMachine.release——等待者看到「已出结果」终态再决策）。
func (c *ServiceClient) watchRegister(ctx context.Context, serviceName string, call *subscribeCall) {
	// 注册前复查 closed：Close 可能在去重标记之后、goroutine 执行之前
	// 完成快照——此时直接注册会泄漏监听器（无人再 Cancel）
	c.mu.RLock()
	closedBeforeRegister := c.closed.Load()
	c.mu.RUnlock()
	if closedBeforeRegister {
		c.watchInflight().release(inflightForward, serviceName, call)
		return
	}

	err := c.configStore.ListenConfig(ctx, serviceName, c.configGroup, func(data string) {
		nnsLog.Info("service config changed", "service", serviceName)

		basic := metadata.NewServiceBasic()
		if data != "" {
			if err := json.Unmarshal([]byte(data), basic); err != nil {
				nnsLog.Warn("unmarshal changed config failed", logx.ErrKey, err)
				return
			}
		}

		c.BindServiceBasic(serviceName, basic)

		c.mu.Lock()
		if c.localService != nil && serviceName == c.localService.ServiceName.FullName {
			c.localService = basic
		} else if dep, ok := c.depService[serviceName]; ok {
			*dep = *basic
		}
		c.mu.Unlock()

		// 触发配置变更回调：分发时现读回调列表（而非注册时快照），
		// 保证 WatchService 之后注册的回调同样收到事件
		c.mu.RLock()
		callbacks := make([]*ConfigChangeHandle, len(c.configChangeCallbacks))
		copy(callbacks, c.configChangeCallbacks)
		c.mu.RUnlock()

		for _, cb := range callbacks {
			safeInvoke("config", serviceName, func() { cb.fn(serviceName) })
		}
	})
	if err != nil {
		// 回滚去重标记：允许下次 WatchService 重试，
		// 否则启动期一次瞬态失败会永久禁用该服务的配置热更新。
		// （在途槽在位期间 UnwatchService/并发 WatchService 都不会动标记
		// ——前者等待本槽，后者见标记在位走去重——无条件回滚安全。）
		c.mu.Lock()
		delete(c.watchedServices, serviceName)
		c.mu.Unlock()
		// #211：结果先于 close(done) 公布——等待中的 WatchService 据此上抛
		// （inflightMachine.fail 的协议次序，#227 单源）。
		c.watchInflight().fail(inflightForward, serviceName, call, err)
		nnsLog.Warn("listen service config failed", "service", serviceName, logx.ErrKey, err)
		return
	}

	// 注册成功后复查补偿条件（#170 扩展）：closed（Close 可能在注册期间
	// 跑完全部清理——当时 SDK 上还没有该 listener，StopListenConfig 是
	// no-op）**或已被 Unwatch**（在途期标记被摘，取消先于本注册落地同样
	// 是 no-op）——两种情况都立即补一次 Cancel，把竞态窗口收到
	// 「注册+补偿」内部。
	c.mu.RLock()
	compensate := c.closed.Load() || !c.watchedServices[serviceName]
	c.mu.RUnlock()
	if compensate {
		// 有界预算（#405）：与 ensureSubscribe 的补偿注销同口径
		// （watch.go），不得用裸 context.Background()——Close 按预算返回后
		// 后台补偿仍须有界，否则 SDK 挂起即 goroutine + 监听器双泄漏。
		compensateCtx, cancel := context.WithTimeout(context.Background(), closeDefaultTimeout)
		stopErr := c.configStore.StopListenConfig(compensateCtx, serviceName, c.configGroup)
		cancel()
		if stopErr != nil {
			nnsLog.Warn("stop listen config after close failed", "service", serviceName, logx.ErrKey, stopErr)
		}
	}

	c.watchInflight().release(inflightForward, serviceName, call)
}

// UnwatchService 取消指定服务的配置监听（WatchService 的对称退订入口，
// #148）。
//
// 此前配置监听只能随 Close 全量终结：动态增删依赖服务的场景（网关按配置
// 热加载 dep 列表）里，下线服务的监听与 goroutine 只能积累到进程 Close。
// 本入口摘除去重标记并 StopListenConfig（ConfigStore 按 dataId 取消监听，
// Close 路径同款机制），单个服务的配置监听可独立回收。
//
// 未监听过的服务是幂等 no-op（返回 nil）；Mock 模式或未注入 ConfigStore
// 时同样 no-op（与 WatchService 的 no-op 对称）。取消后可重新 WatchService。
//
// 在途等待语义（#170）：监听注册是异步的（WatchService 刚返回时后台注册
// 可能尚未落地）——本方法先等在途注册出结果再取消（等价于把 dataId 粒度
// 取消确定地落在注册落地**之后**），保证返回时监听已回收；落地失败的注册
// （标记已回滚）按未监听幂等 no-op。并发多次 Unwatch 收敛：后来者等首次
// 退订出结果后按「未监听」重入（对 provider 幂等）。
//
// 循环骨架（双向在途等待与收场次序）单源到 inflightMachine.runUnregister
// （#227）；配置侧差异经钩子注入：未监听过幂等 no-op（unmarked）、失败
// 条件回滚去重标记（onFailure）、错误点名服务（invoke 内包装）。
func (c *ServiceClient) UnwatchService(ctx context.Context, serviceName string) error {
	ctx = contextx.OrBackground(ctx)
	if c.mockMode || c.configStore == nil {
		return nil
	}
	return c.watchInflight().runUnregister(ctx, serviceName, unregisterHooks{
		unmarked: func(key string) bool {
			// 未监听过的服务：幂等 no-op（返回 nil）。
			// Close 后同样 no-op（closed 在 c.mu 内与清空 watchedServices
			// 同帧发布）：避免 Close 快照之后才进入的退订再向 provider 发
			// Stop；在途反向槽已由 Close 快照等待并兜底清理。
			if c.closed.Load() {
				return true
			}
			return !c.watchedServices[key]
		},
		onClaimed: func(key string) {
			// 摘除去重标记（与退订槽登记同帧）。
			delete(c.watchedServices, key)
		},
		invoke: func(ctx context.Context, key string) error {
			if err := c.configStore.StopListenConfig(ctx, key, c.configGroup); err != nil {
				return pkgerrors.Wrapf(err, "stop listen config [%s]", key)
			}
			return nil
		},
		onFailure: func(key string) {
			// 失败回滚去重标记：与 WatchService 注册失败的回滚同口径，
			// 允许重试 UnwatchService。不覆盖他人的新标记——唤醒的并发
			// WatchService 可能在回滚前已重新登记（标记在位即不动）。
			// Close 后禁止复活：Close 已清空 watchedServices 且是终结操作，
			// 回滚写回标记会在已关闭客户端上残留幽灵监听标记。
			c.mu.Lock()
			if !c.closed.Load() && !c.watchedServices[key] {
				c.watchedServices[key] = true
			}
			c.mu.Unlock()
		},
	})
}

// safeInvoke 带 panic 隔离地执行用户回调：
// 这些回调运行在 provider SDK 的回调 goroutine 内，用户回调 panic 不允许击穿进程。
func safeInvoke(kind, serviceName string, fn func()) {
	defer func() {
		if r := recover(); r != nil {
			nnsLog.Error("nns callback panicked", "kind", kind, "service", serviceName, "panic", r)
		}
	}()
	fn()
}

// OnConfigChange 注册配置变更回调，返回注销句柄。
// 当 WatchService 检测到服务配置变更时，所有已注册的回调会被触发；
// 回调列表在事件分发时现读，注册顺序不影响事件送达。
// 典型用途：endpoint factory 注册 balancer 缓存重置。
//
// 保存返回的句柄并在组件 Close 时传给 OffConfigChange 注销——长生命周期的
// ServiceClient 会经回调闭包持有注册方，注册方废弃后不注销则无法回收，
// 配置事件也会继续打在死组件上（oekit/nns-endpoint#135）。
func (c *ServiceClient) OnConfigChange(fn func(serviceName string)) *ConfigChangeHandle {
	entry := &ConfigChangeHandle{fn: fn}
	c.mu.Lock()
	c.configChangeCallbacks = append(c.configChangeCallbacks, entry)
	c.mu.Unlock()
	return entry
}

// OffConfigChange 按 OnConfigChange 返回的句柄注销对应回调。
// 幂等：nil 句柄、重复注销或句柄已随 Close 清空均为 no-op。
func (c *ServiceClient) OffConfigChange(handle *ConfigChangeHandle) {
	if handle == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for i, cb := range c.configChangeCallbacks {
		if cb == handle {
			c.configChangeCallbacks = append(c.configChangeCallbacks[:i], c.configChangeCallbacks[i+1:]...)
			return
		}
	}
}
