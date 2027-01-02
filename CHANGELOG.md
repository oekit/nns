## [nacos/v0.3.2] — 2027-01-02

- nacosimpl 并回 registry/nacos 子包——nns/nacos 的 nacosimpl import 迁到 github.com/oekit/registry/nacos/nacosimpl，registry/nacos 升 v0.5.0，不再直接依赖旧模块 registry/nacosimpl（#456）

## [nacos/v0.3.1] — 2027-01-01

- 父模块地板随 nns v0.19.3 同 train 升版（v0.14.2 → v0.19.3）；矩阵依赖地板对齐（concurrency v0.55.8、core v0.25.6、logx v0.20.2、pkg v0.94.4、registry v0.12.4、registry/nacos v0.4.3、registry/nacosimpl v0.3.9）；无 API 变更

## [v0.19.3] — 2027-01-01

- 矩阵依赖地板对齐：concurrency v0.55.7 → v0.55.8、core v0.25.5 → v0.25.6、logx v0.20.1 → v0.20.2、pkg v0.94.3 → v0.94.4、registry v0.12.3 → v0.12.4；无 API 变更

## [v0.19.2] — 2026-12-30

- client 静态实例出口同 addr 去重，与动态发布点同口径（#433）

关联问题单：nns#433。

## [v0.19.1] — 2026-12-29

- 导出 ctx 入口与 awaitSlot 统一 nil 归一（#426）；回调载荷与 GetAllInstances 出口补齐权重归一/addr 去重（#427）

关联问题单：nns#426、nns#427。

## [v0.19.0] — 2026-12-28

- client：updateCache 按 Addr 去重重复实例（保留首条、保序、不改写入参）（#417）；registry：NewRegisterCore nil registrar 守卫补 typed-nil（#416）；README 补 registry import（#418）

关联问题单：nns#416、nns#417、nns#418。

## [v0.18.2] — 2026-12-28

- docs: 修正 doc.go HTTP Endpoint 示例的 import 路径与工厂调用（#411）

关联问题单：nns#411。

## [v0.18.1] — 2026-12-26

- watchRegister 补偿取消改用 context.WithTimeout(closeDefaultTimeout)（#405）

关联问题单：nns#405。

## [v0.18.0] — 2026-12-23

- fix: Deregister 在服务名校验前处理空 registrar 返回 nil，与 Register 对称
fix: Close 快照/等待反向 Unwatch/Unsubscribe 在途操作，onFailure 关闭后不复活标记
fix: LocalServiceInit 返回浅拷贝快照，mock 路径补齐 BindServiceBasic 默认值

## [v0.17.0] — 2026-12-22

- BREAKING(client): 删除零消费本地元数据 API GetLocalColor/SetLocalServiceMeta/GetLocalRegion（及内部 localServiceMeta；灰度路由未实现）

## [v0.16.0] — 2026-12-22

- BREAKING: 删除 WithLocalConfigOptional 兼容开关与配置软降级分支（LocalServiceInit 严格模式唯一）；client buildInstance 适配 core v0.24.0 GetPodIP (string, error)（失败上抛，不再依赖 127.0.0.1 回退）

## [nacos/v0.3.0] — 2026-12-20

- BREAKING(registry): ProviderFunc 契约升格第三返回值 *ProviderStatus（全矩阵实现方仅 nns/nacos，同 PR 迁移；声明对齐 v0.14.0 #321 同款先例）；feat: 门面新增 Degraded()/ProviderErr() 降级可查询面（照 registry/nacos ConfigSource.Err() 先例，appendNacosDefaults 六个降级点 Record 点名组件，#210 不连坐不变）；fix(client): LocalServiceInit 配置拉取失败/JSON 损坏 errors.Join 上抛（此前 Warn 恒 nil——服务以全默认超时静默启动，对齐 LoadDepService 同类口径与门面 #77 不静默降级判例）；软降级保留为显式开关 WithLocalConfigOptional（缺省 false=严格；未注入 ConfigStore 的零依赖形态维持 Warn+默认值+nil 文档承诺面）；feat(metadata): ServiceBasic.ApplyDefaultsIfZero() 零值兜底单源（DefaultConnTimeoutMS/DefaultReadTimeoutMS/DefaultWriteTimeoutMS/DefaultRetry 常量；只回填超时三项，Retry=0 合法不回填），BindServiceBasic 改调（nns#378）

关联问题单：nns#378。

## [v0.15.0] — 2026-12-20

- BREAKING(registry): ProviderFunc 契约升格第三返回值 *ProviderStatus（全矩阵实现方仅 nns/nacos，同 PR 迁移；声明对齐 v0.14.0 #321 同款先例）；feat: 门面新增 Degraded()/ProviderErr() 降级可查询面（照 registry/nacos ConfigSource.Err() 先例，appendNacosDefaults 六个降级点 Record 点名组件，#210 不连坐不变）；fix(client): LocalServiceInit 配置拉取失败/JSON 损坏 errors.Join 上抛（此前 Warn 恒 nil——服务以全默认超时静默启动，对齐 LoadDepService 同类口径与门面 #77 不静默降级判例）；软降级保留为显式开关 WithLocalConfigOptional（缺省 false=严格；未注入 ConfigStore 的零依赖形态维持 Warn+默认值+nil 文档承诺面）；feat(metadata): ServiceBasic.ApplyDefaultsIfZero() 零值兜底单源（DefaultConnTimeoutMS/DefaultReadTimeoutMS/DefaultWriteTimeoutMS/DefaultRetry 常量；只回填超时三项，Retry=0 合法不回填），BindServiceBasic 改调（nns#378）

关联问题单：nns#378。

## [v0.14.2] — 2026-12-10

- feat(api-lifecycle): 根模块与 nacos 嵌套模块接入 API 生命周期清单与门禁（--check-compat-doc）（#348）; ci(security): 启用 CodeQL 定时扫描（oekit/oekit#388）

## [nacos/v0.2.1] — 2026-12-10

- feat(api-lifecycle): 根模块与 nacos 嵌套模块接入 API 生命周期清单与门禁（--check-compat-doc）（#348）; ci(security): 启用 CodeQL 定时扫描（oekit/oekit#388）

## [v0.14.1] — 2026-12-05

- refactor(registry): resolveServiceName/applyRegistrar 薄委托 registry/sdbridge 同名导出（收编 15 行孪生副本；保留 mockGate 惰性求值适配与降级错误载体差异点注释）；行为不变（5 组输入/降级文案/惰性门控对拍测试钉住）。

## [nacos/v0.2.0] — 2026-12-02

- refactor(nacos)!: ProviderFunc 升格错误通道 []func() → []func() error（nns#321 同 train 欠账——sdkClosers 错误不吞，闭包补 nil 适配；hertz/nns/tests 编译撞点即此，发版后抬嵌套地板即全绿）

## [v0.14.0] — 2026-12-02

- refactor(registry)!: RegisterCore 下探接口形态——构造入参放宽为 ereg.Registrar 接口 + 可选钩子，收编 hertz/kitex 直连 Registry 孪生（**BREAKING**，0.x minor 允许 breaking；治理审计 Lane-3 中#4，nns#296 续篇，nns#320）——#296 首发时构造签名硬绑 *nnsclient.ServiceClient，ereg.Registrar 直连形态（hertz/registry 与 kitex/registry/kitex 两仓 ~140 行逐字孪生：同构 struct 字段/四个 With* 选项/toInstance 兜底链/预算化 (反)注册与错误包装）被排除在单源外；本版 NewRegisterCore(reg, opts...) 直连形态（nil registrar 构造期 panic 兜底）+ NewServiceClientCore(c, opts...) ServiceClient 适配缝（Registrar()/MockMode()/GetLocalService() → 三钩子，原 NewRegisterCore(client) 语义逐字迁移），与发现侧 sdbridge.ResolverCore 接口形态对称；新增 WithRegistrarSource/WithMockGate/WithLocalServiceName/WithErrorPrefix 钩子选项与 DefaultServiceName() 访问器。错误前缀参数化（#296 先例承接）：缺省 "nns registry: "（ServiceClient 形态零变化），直连薄壳注入 "hertz registry: "/"kitex registry: "（构造前置 → 预算选项 panic 文案确定性），直连消费方选项构造/类型名/错误形态零 breaking（var _ 编译期断言 + panic 文案运行期钉住）。mock 裁决：直连形态无 mock、不补齐——registrar 构造期固定非 nil、门控分支不可达，给纯适配器补 mock = 新增「静默吞注册」开关；mock 门控随 WithMockGate 钩子保留在 ServiceClient 形态。迁移一行：NewRegisterCore(client, ...) → NewServiceClientCore(client, ...)（org 内消费方实测仅 hertz/nns、kitex/nns 两处构造缝，已随 hertz#452/kitex#397 同 train 迁移；两薄壳 PR 待本版发版后 CI 转绿，主线收口）。

## [v0.13.1] — 2026-12-01

- refactor(client): 实例深拷贝收编 registry.CloneInstances 单源（2026-12-01 通信族审计条目 4，nns#307）；registry 地板随 align 追平
- build: 矩阵依赖地板对齐（registry v0.11.1、nacosimpl v0.3.1、concurrency v0.43.0）+ 全模块 go.sum re-tidy（CI tidy -diff 门禁含嵌套）（tag 快照 CHANGELOG 回填：本版段在打 tag 时漏写，按 matrix-tools #151 先例补记——tag 快照不可动，本段落 main 供审计核验）。

## [v0.13.0] — 2026-11-30

- feat(registry): 新增根模块子包 **nns/registry**（`github.com/oekit/nns/registry`，v0.13.0 首发，oekit#262 台账项；nns#296）——nns 服务（反）注册胶水的框架无关单源，收口 hertz 仓（hertz/nns/registry.go）与 kitex 仓（kitex/nns/kitex/registry.go）治理审计认定的近重复胶水：`RegisterCore`（defaultWeight/defaultServiceName/单次预算配置面）+ `WithDefaultWeight`/`WithDefaultServiceName`/`WithRegisterTimeout`/`WithDeregisterTimeout` 四选项 + 服务名三级兜底链 + mock/降级门控 + 预算化 (反)注册（`BuildInstance`/`RegisterInstance`/`DeregisterInstance` 及 caller-managed ctx 变体 `*Context`）。框架特化面（Hertz/Kitex Info 转换、Registry 接口满足、ctx 扩展点）留在各框架仓薄壳，两仓 refactor PR（refactor/nns-registry-sink）随本包首发同 train。**裁决：根模块子包而非嵌套模块**——下沉面 import 闭包全部是根 go.mod 既有 require（client 同模块 + registry v0.9.0 + pkg），零新增模块，根仓 0 indirect 纪律不破；nacos 嵌套先例的动因（nacos-sdk-go 重依赖隔离）在本面不存在。行为面：错误/panic 前缀统一为 "nns registry: ..."（原 "nns-hertz registry: "/"nns-kitex registry: "；调用方不应解析错误文案）；mock 门控、三级兜底链、缺省预算 3s、缺省权重 10 逐字保持。

关联问题单：治理审计「nns registry 下沉」（hertz/kitex 两仓 8 个同名函数收敛）。
## [nacos/v0.1.0] — 2026-11-30

- feat(nacos): 嵌套模块 github.com/oekit/nns/nacos 首发（nns#289 治理审计 §1.2）——承接自根包迁出的 `nnsnacos.New`（Nacos 焊死的门面构造，签名与行为逐字迁移），依赖 nns v0.12.0、registry/nacos v0.2.0、registry/nacosimpl v0.3.0、logx v0.13.0；nacos-sdk-go v2 + alibaba 全树隔离在本嵌套模块，nns 根保持零第三方。详见 nacos/CHANGELOG.md。

关联问题单：nns#289。

## [v0.12.0] — 2026-11-30

- **BREAKING**（治理审计 §1.2，0.x minor 允许 breaking）：`nns.New(cfg, opts...)`（Nacos 焊死的门面构造）迁入嵌套模块 **nns/nacos**（`github.com/oekit/nns/nacos`，`nnsnacos.New`）——签名与行为逐字迁移（mock 门控、group 灌入、#210 naming/config 独立降级），先例 bootstrap/nacos、registry/nacos。**import 面实测**：NNSClient 本体与 NNSOption 全集零 nacos 类型引用，留根包不动，只迁构造缝。下游迁移一行：`nns.New(cfg, opts...)` → `nnsnacos.New(cfg, opts...)`（返回类型同为 `*nns.NNSClient`）；已知消费方 bootstrap/nacos（newNNSClient 缝，随 nns v0.12.0 同 train）与 nns-endpoint（facade_integration_test.go 测试面）。根包新增 `nns.NewWithProvider(opts, provider)`：provider 装配承接缝（nns/nacos.New 即其唯一内置实现；nil provider = 无注入门面，mock/静态实例形态不受影响）；根 go.mod 摘除 nacos-sdk-go v2 + alibaba 全树，indirect 56 → 0，根仓回归零第三方依赖。Close(ctx) error + sync.Once 单入口语义不变。

关联问题单：nns#289。

同 train 首发：nacos/v0.1.0（嵌套模块首次发版，依赖 nns v0.12.0、registry/nacos v0.2.0、registry/nacosimpl v0.3.0、logx v0.13.0，详见 nacos/CHANGELOG.md）。本版连带 core 地板 v0.19.0→v0.20.0（矩阵地板波对齐）。

## [v0.11.0] — 2026-11-29

- refactor(nns)!: Close 双入口归一为 Close(ctx) error（#279）——删吞 error 的无参 Close() 壳（`_ =` 同时踩 Close 签名与禁止忽略两条硬规则）；CloseWithContext(ctx)→Close(ctx) 改规范名，sync.Once 幂等与内部 5s 封顶行为不变。迁移：defer nnsc.Close() → defer nnsc.Close(context.Background())；CloseWithContext 调用方仅改名。另含 chore: 删除零返回点哨兵 ErrRegistrarUnavailable（#277）。

关联问题单：nns#279。

## [v0.10.2] — 2026-11-23

- build: 依赖地板对齐（矩阵地板波次）——新地板：github.com/oekit/pkg v0.60.0 。零行为变化；已发布产物的 go.mod 地板此前滞后于矩阵登记版本，本版把新地板焊进已发布产物。

## [v0.10.1] — 2026-11-21

- - fix: 降级分支空 stale 快照统一进入静态兜底——注册中心先返回空（非 nil 空切片）后再故障时 WithStaticFallback 不再失效（#251）

关联问题单：nns#251。

## [v0.10.0] — 2026-11-20

- fix(client): 缓存发布点权重归一——updateCache 与 watch 推送对 Weight<=0 回填 registry.DefaultInstanceWeight=10（对齐静态入口 normalizeStaticInstances 口径，提取共用 helper）；此前漏配权重实例到 nns-endpoint/httpx 消费面按 1 处理、kitex/hertz 按 10，混合栈流量分布不一致（#243）
docs(client): GetLocalColor godoc 标注当前无消费方、灰度路由未实现（#243）
⚠ 行为面：provider 推送的 0/负权重实例在缓存快照中现为 10（此前透传 0）；如依赖「0 权重=摘流」语义请直接移除实例（kitex weighted_balancer 对 <=0 整只跳过，回填前漏配即静默无实例）

## [v0.9.4] — 2026-11-19

- - refactor: 客户端常量接 registry 单源——WithConfigGroup 空回填的 "DEFAULT_GROUP" 裸字面量改 registry.DefaultGroup；删除私有常量 defaultStaticWeight=10，normalizeStaticInstances 静态实例回填改 registry.DefaultInstanceWeight（#214 收口在 nns 侧的漏网，此前靠 6 处注释互指对齐，registry 侧调值会静默分叉）（#237）

关联问题单：nns#237。

## [v0.9.3] — 2026-11-18

- client 实例订阅与配置监听两套在途握手状态机单源 inflightMachine——先摘槽再 close(done)、err 先于 close、让位防死锁(#152/#173)协议逐条保持(#227)

关联问题单：nns#227。

## [v0.9.2] — 2026-11-16

- refactor: fmt.Errorf → oekit/pkg/errors 三形态对位替换（#520 替换波）+ 依赖地板抬至 pkg v0.52.0。文案逐字节同形（测试断言零修改），多 %w/%w 居中/哨兵前置形态按仓规保留

## [v0.9.1] — 2026-11-15

- 空 cfg.Group 不再原样透传（#209）：New 对空分组给缺省值，ListenConfig 不再收到空 group
- appendNacosDefaults 失败路径收口（#210）：naming client 创建失败不再提前返回吞掉后续默认值
- WatchService 补错误返回（#211）：ListenConfig 失败从仅 Warn 升为可感知错误，热更失败不再静默
- buildInstance 校验 port 范围（#212）：0/负数/超 65535 在入口拒绝，不再直通 Ser
- LocalServiceInit 收尾日志类型修正（#213）：*ServiceBasic 不再塞进 %s 占位

关联问题单：nns#209、nns#210、nns#211、nns#212、nns#213。

## [v0.9.0] — 2026-11-13

- **BREAKING**：删除 (*ServiceClient).GetRegistrar() 双访问器（#146 终局）——kitex/hertz 适配层已全迁 Registrar()。下游迁移：GetRegistrar() → Registrar()（完全等价）。地板随迁 pkg v0.48.0 / logx v0.11.0 / concurrency v0.36.0。

## [v0.8.2] — 2026-11-13

- fix(client): 订阅/配置两侧在途等待语义统一——幽灵订阅与孤儿监听窗口闭合（#173 #170）。#173：在途订阅槽（subscribing）与回调条目登记同帧发布，覆盖 SubscribeService 全程（登记/等待/去重初始回调/provider 注册）——此前槽在 ensureSubscribe 成为注册方时才登记，登记窗口对退订不可见，退订可整段插队：provider 退订先落地、在途订阅随后注册监听 ⇒ 已退订服务被幽灵复活、退订谎报成功；持槽等在途退订时先让位再等（死锁环闭合），等待者接手注册时补登自己的槽。#170：watching/unwatching 在途槽与订阅侧同构——UnwatchService 先等在途 ListenConfig 落地再 Stop（此前取消先于注册落地成 no-op，监听落地成孤儿：再次 Unwatch 与 Close 全部 no-op，热更回调推到进程结束）；WatchService 见在途退订先等出结果再登记（否则监听被在途退订按 dataId 拆除而标记在位 ⇒ 永不重注册）；注册后补偿条件扩为 closed 或已被 Unwatch；CloseWithContext 快照 watching 槽等出结果再按快照 Stop（#152 同款两层）。回归：-race 旧红新绿均实测（git stash 前后对照）。

关联问题单：nns#173、nns#170。

## [v0.8.1] — 2026-11-13

- 7 单修复批（L9 车道 #171）：Discoverer stale 缓存跳过（#150）、Close 等在途 Subscribe（#152）、Deregister 空名校验（#153）、GetLocalService 浅拷贝（#154）、metadata.Endpoint 孤儿（#156）、扇出锁外遍历 COW（#165）、singleflight 快照契约（#151）；地板对齐 pkg v0.47.0。

## [v0.8.0] — 2026-11-12

- feat(client): OnConfigChange 返回注销句柄 + 新增 OffConfigChange 注销口（#157，oekit/nns-endpoint#135 对侧）——configChangeCallbacks 改存 ConfigChangeHandle 指针包装条目（与 instanceCallbacks 同口径：Go 函数值不可比较、指针可按身份摘除），OnConfigChange 返回句柄，OffConfigChange 按句柄精确注销（nil/重复注销/条目已随 Close 清空均幂等 no-op），事件分发循环适配指针条目、「分发时现读回调列表」语义不变。长生命周期 ServiceClient 不再经回调闭包长持已废弃的 endpoint factory。**BREAKING CHANGE**：OnConfigChange 签名新增返回值 *ConfigChangeHandle——语句式调用完全兼容；把 OnConfigChange 用作函数值再调用的代码需适配（全矩阵无此用法，0.x minor 允许）。

关联问题单：nns#157。

## [v0.7.0] — 2026-11-12

- **BREAKING**（0.x minor 允许 breaking，#139）——删除三个零引用导出成员：`metadata.GRPCOption`（与 nns-endpoint 的 GRPCRequest 重叠）、`ServiceBasic.GetEndpoints`、`ServiceBasic.GetTimeoutRetryConfig`（假维度签名：protocol/serviceName 两参数从不参与匹配）。删前全工作区（含 kitex/hertz/nns-endpoint/httpx/middleware 消费仓）grep 复核零引用；`ServiceBasic.Endpoints` 字段保留，JSON 配置面不变
- **BREAKING**（契约收紧，#149）——`GetInstances`/`GetAllInstances` 返回值及 `SubscribeService` 回调入参收紧为**已发布只读快照**：调用方不得修改实例及 Metadata map（热路径零拷贝的契约代价，编译不受影响，全矩阵消费仓复核均只读使用）；持有旧快照不受后续更新影响（RCU 整体替换）
- fix(client)（#147 [P1]）：`UnsubscribeService` 与 `SubscribeService` 并发竞态——新增 per-service `unsubscribing` 状态，退订期间并发新订阅等待退订落地后再注册，修复「provider 退订拆掉窗口内新监听、本地标记已订阅后永不恢复」的服务路由静默僵死；-race 回归测试（旧实现红/新实现绿）
- feat(client)（#148，minor 增量）：新增 `ServiceClient.UnwatchService(ctx, serviceName)`——配置监听单独退订入口（摘去重标记 + StopListenConfig，失败回滚可重试，幂等 no-op），不再只能随 Close 全量终结
- refactor(client)（#141）：`GetInstances`/`GetAllInstances` 的 6 级降级链双写收敛为 `resolveInstances` 单源（discover 闭包 / cacheWrite / singleflight "all:" 前缀参数化）——优先级对齐从注释纪律变成结构保证
- refactor(client)（#142）：`Register`/`RegisterAs`/`Deregister`/`DeregisterAs` 两两复制收敛为 `registerAs`/`deregisterAs` 私有方法（no-op 守卫、#75 快照缓存口径不变）
- refactor(client)（#143）：静态实例写入口 6 处同构收敛为锁内 `setStaticLocked`（`fallbackMarkKind` 三态：运行期短路写不追改语义标记）+ 门面 `addStaticOpt`；追加/覆盖一律发布全新切片
- refactor(client)（#144）：`ServiceWithName` 兜底块三连复制与 `ServiceConfig` 主干同构收敛为 `fetchServiceConfig` + `defaultBasicWithServiceName`（吞/抛错误面与分阶段错误文案不变）
- refactor(client)（#145）：同包双 logger 统一为 `nnsLog`（component 统一 "nns"，注册路径不再漂移）
- refactor(client)（#146）：`GetRegistrar()` 标记 Deprecated 转发 `Registrar()`（双访问器收敛，kitex/hertz 适配层迁移前保留）
- perf(client)（#149 [P3]）：实例缓存改 RCU 只读快照——`updateCache` 发布即深拷贝解耦 provider 内存、整体替换；读路径零拷贝。基准（100 实例×4 元数据键）：GetInstances 缓存命中 11341 ns/op · 201 allocs/op → 30 ns/op · 0 allocs/op（BenchmarkGetInstances_CacheHit_*）
- build：Go 地板 1.24.0 → 1.26.0（ci.yml go-version 同步 '1.26'）；依赖地板对齐 logx v0.10.0、registry v0.5.15、registry/nacos v0.1.14、registry/nacosimpl v0.2.0（均矩阵地板对齐发布，无功能变更）

关联问题单：nns#139、nns#141、nns#142、nns#143、nns#144、nns#145、nns#146、nns#147、nns#148、nns#149。

## [v0.6.0] — 2026-11-11

- fix(client): RegisterAs godoc 与哨兵声明对齐 no-op success 实现（#126）——#66 起未配置 registrar 为幂等 no-op success，ErrRegistrarUnavailable 仅兼容保留、不再返回（全仓零返回点，errors.Is 分支永不命中）；顺带修正注册路径 no-op 日志误写 "deregister is a no-op" 的复制粘贴错，fallback_test 恒真断言（errors.Is(x,x) 恒真）换成「无 registrar 时恒不返回哨兵」的行为断言

关联问题单：oekit/nns#126。

- fix(client): BindServiceBasic 不再改写显式配置的 <50ms 超时（#127）——只对未配置（<=0）回填默认值，1–49ms 低延迟显式值原样保留（Warn 防呆不改写）；Retry 负值钳 0、>15 不再静默钳 15（改写必留日志）；配置中心原文与生效值一致

关联问题单：oekit/nns#127。

- fix(client): 运行期静态实例入口语义显式化（#128）——新增 AddStaticFallback/SetStaticFallback 兜底语义入口（热加备用地址不再切断注册中心发现）；AddStaticInstance/SetStaticInstances 切到静态短路时 Warn 点明后果、已有 fallbackOnly 语义标记跟随不被改写；文档补写发现路径影响

关联问题单：oekit/nns#128。

- fix(client): GetAllInstances 与 GetInstances 容错/静态语义同口径（#129）——短路判定、失败 stale/静态兜底、空结果兜底、mock/无 discoverer 降级分支全对齐（结果不写入健康视图缓存），同一配置两个发现入口不再给出不同实例面、管理/监控路径不再注册中心一错到底

关联问题单：oekit/nns#129。

## [v0.5.17] — 2026-11-10

- - build: 依赖地板对齐（第二轮发版后 floor sync，无代码变更）

## [v0.5.16] — 2026-11-10

- - build: 依赖地板对齐（floor sync，无代码变更）

## [v0.5.15] — 2026-11-10

- - build: 依赖地板对齐（floor sync，无代码变更）

## [v0.5.14] — 2026-11-10

- - fix(client): ensureSubscribe 等待在途注册时不再提前摘除自身回调条目——并发订阅同一服务后到者回调可正常触发，ctx 取消才回滚（#104）

关联问题单：nns#104。

## [v0.5.13] — 2026-11-08

### fix(client): 订阅等待者 ctx 取消回滚自身条目（#95）+ closed 原子化（#96）

#95：等待在途注册时 ctx 超时返回，回调条目按指针身份摘除（泄漏实测复现，回归钉独立通道断言）；
#96：closed bool 改 atomic.Bool（Close 持 c.mu 写、SubscribeService 持 callbackMu 读，两把锁无 happens-before）。

## [v0.5.12] — 2026-11-09

- fix(client): client.New() 零值 cacheExpiry 回填 30s 缺省——容错层恢复生效（#94）

关联问题单：nns#94。

## [v0.5.11] — 2026-11-08

- build: 依赖地板对齐——本版把 oekit 依赖地板抬到各依赖当前最新已发布版本（matrix-tools/scripts/align_floors.py 维护轮）

## [v0.5.10] — 2026-11-07

- fix(client): Register/RegisterAs 成功后缓存实例快照——Deregister 不再重新推导身份，IP/Group 漂移不再静默注销失败（#75）
- docs(client): RunWithLifecycle 调用顺序契约修正——server 先注册再 RunWithLifecycle，关停序「先反注册后关 server」兑现（#76）
- fix(nns): GetService 返回真实错误 + 新增 ServiceConfig（错误不吞、ErrConfigStoreUnavailable 哨兵）；Required 注册失败中止启动的部分在 bootstrap/nacos 侧落地（PR #106）（#77）

关联问题单：nns#75、nns#76、nns#77。

## [v0.5.9] — 2026-11-06

- **BREAKING** fix(client): mock/未启用注册发现时 Register/Deregister 改为幂等 no-op success（[#66](https://github.com/oekit/nns/issues/66)）——此前返回 ErrRegistrarUnavailable，消费方无法区分「真故障」与「本来就没注册器」，被迫自维护 `Enabled && !MockMode` 门控布尔并保证注册/注销对称（每个用 nns 的服务重复这套判断；octopus main.go 的 nnsSelfRegister 布尔即此形态）。修法（issue 方案 2）：没注册器 = 幂等 no-op success（与 `nns.enabled: false` 的「不注册」语义对齐，mock 开箱即用）；真故障（Nacos 连不上）走 registrar 内部 error 路径仍可区分。**升级可见**：依赖 ErrRegistrarUnavailable 判定的消费方需改为直接调用（no-op 已成功）；哨兵保留供兼容
- fix(client): 注册路径拒绝回环 Pod IP（[#68](https://github.com/oekit/nns/issues/68)）——`GetPodIP` 的 127.0.0.1 静默回退（网卡枚举失败）被注册链直接消费：实例以回环地址进 Nacos，discover 拿到永远拨不通的地址，根因被彻底掩盖——注册一个不可达的地址比注册失败更坏。修法：`buildInstance` 对 ""/127.0.0.1/::1 报错拒注册（错误信息点名「网卡枚举失败，请显式指定 host ip」）；回退在 GetPodIP 仍是已声明行为，只在注册消费面拒绝

关联问题单：nns#66、nns#68。

## [v0.5.8] — 2026-11-06

- build: 矩阵依赖地板对齐（维护轮 #233）

## [v0.5.7] — 2026-11-03

- fix(nns): 静态实例 Weight<=0 统一回填默认权重 10——与 registry.Apply/InfoFrom 同口径，漏配一字段不再「无可用实例」（#61）

关联问题单：nns#61。

## [v0.5.6] — 2026-11-02

- 抬嵌套模块地板 github.com/oekit/registry/nacosimpl v0.1.0 → v0.1.1（oekit/oekit#104）

## [v0.5.5] — 2026-11-01

- fix(nns): LocalServiceInit 元数据解析失败降级而非硬失败（dataId 撞车不再拖垮整个服务发现）

## [v0.5.4] — 2026-10-29

- build: 依赖地板对齐——concurrency 抬到 v0.23.2

## [v0.5.3] — 2026-10-28

- fix(client): `SubscribeService` 的 check-then-act 竞态——`subscribedServices` 在调用 provider **之前**就置位 ⇒ 后到的并发订阅方直接返回 success，可前一个注册随后失败并回滚 ⇒ 后一个以为订阅成功、实际没人注册监听 ⇒ 回调永远不再被触发（永久失联）。修法：拆出「注册中」状态（`subscribing`），后到者等待在途注册的结果，失败则接手重试；多个等待者同时醒来时只有一个能拿到注册资格 ⇒ provider 只被注册一次

## [v0.5.2] — 2026-10-28

- fix(metadata): `GetTimeoutRetryConfig(protocol, serviceName, api)` 的文档写「根据协议、服务名和接口名获取超时重试配置」，但规则项 `TimeoutRetry` 只有 `Api`/`Type` 两个维度、**没有协议与服务名字段** ⇒ protocol 与 serviceName 两个参数被**静默忽略**。照文档理解会以为「换个协议查到的规则不同」，实际拿到的是同一条规则。文档改为写明真实匹配口径（只有 api 参与匹配）并说明两个参数为何保留；加用例把该口径钉成可执行的事实（文档若改成参与匹配，用例当场红）

## [v0.5.1] — 2026-10-28

- fix(nns): 关闭流程的 ctx **无界** ⇒ SDK 不响应时 `Close()` 永久挂住（关闭流程要调 SDK 的 `Unsubscribe`/`StopListenConfig`，此前内部用 `context.Background()`，调用方既拿不到返回值也无从得知卡在哪一步）；且关闭错误只记日志、调用方拿不到任何错误。新增 `CloseWithContext(ctx) error`（`NNSClient` 与 `client.ServiceClient` 各一个）：ctx 透传给调用方、`Close()` 入口走默认 5s 上限、关闭错误原样返回。**`Close()` 签名与幂等语义不变**（仍是无参、共享同一个 `sync.Once`），消费方不需要改调用点

## [v0.5.0] — 2026-10-25

- feat(client): 多端点服务名注册——RegisterAs / DeregisterAs 让同一 SDK 连接注册多个服务名（HTTP + RPC 双端点），新增 Registrar() / Discoverer() 逃生口（#30）
- feat(client): 注册中心优先、静态地址兜底——新增 FallbackOrder / WithFallbackOrder / WithStaticFallback，GetInstances 降级链扩到六级；既有 WithStaticInstances 短路语义不变，既有调用方零行为变化（#31）

## [v0.4.4] — 2026-10-21

- 改用嵌套模块 registry/nacos 与 registry/nacosimpl——registry v0.5.0 起不再提供这两个子包（import 路径不变，由独立 module 提供）；registry 地板 v0.4.1 → v0.5.0

## [v0.4.3] — 2026-10-19

- build: 矩阵内依赖地板对齐（align_floors 不动点）：concurrency v0.5.4 → v0.17.0、core v0.7.0 → v0.9.2、logx v0.6.0 → v0.7.0

## [v0.4.2] — 2026-10-18

### docs：包 overview 移除已删除的 MakeHTTPEndpoint 示例（[oekit/oekit.github.io#12](https://github.com/oekit/oekit.github.io/issues/12)）
- doc.go「创建 HTTP Endpoint」段仍展示拆分时已移除的 `nnsc.MakeHTTPEndpoint`——
  pkg.go.dev 包首页照抄会编译失败。改为现行形态：nns-endpoint 模块
  `endpoint.NewHTTPEndpointFactory(nnsc.ServiceClient())`（工厂由调用方持有），
  并注明背景。纯文档零代码改动

# Changelog — oekit/nns

由 ekit v0.34.0（git.enjoye.top/enjoydream/ekit，冻结维护）拆分而来。所有 notable 变更记录如下。

## [v0.4.1] — 2026-10-18

- fix(deps): logx 地板 v0.5.0 → v0.6.0、core 地板 v0.6.0 → v0.7.0、registry 地板 v0.4.0 → v0.4.1（零代码改动）

## [v0.4.0] — 2026-10-17

### Breaking
- **包提升至模块根**：
  - `github.com/oekit/nns/nns` → `github.com/oekit/nns`
  - `github.com/oekit/nns/nns/client` → `github.com/oekit/nns/client`
  - `github.com/oekit/nns/nns/metadata` → `github.com/oekit/nns/metadata`
  仅移动目录与导入路径，代码零逻辑变化
- 依赖升级：registry v0.4.0（SPI 包提升至模块根）

## [v0.3.5] — 2026-10-17

- concurrency 地板 v0.5.2 → v0.5.4

## [v0.3.4] — 2026-10-17

- fix(deps): 内部依赖地板全量对齐最新——concurrency v0.5.2、core v0.6.0、logx v0.5.0、registry v0.3.1；go 最低版本降至 1.24.0——prometheus 家族（client_golang v1.23.2/procfs v0.19.2）、x/crypto v0.48、x/net v0.50、x/sync v0.19、x/sys v0.41、x/text v0.34、grpc v1.80、genproto/rpc 20260120、httpsnoop v1.0.4 锁 go1.24 兼容版

## [v0.1.0] — 2026-10-15

自 ekit v0.34.0（git.enjoye.top/enjoydream/ekit，冻结维护）拆分而来的初始公开版本，完成拆分稳定化：模块路径统一为 `github.com/oekit/nns`，多轮拆分/合并收敛至当前模块边界，组织基建（共享 CI workflow、golangci v2、Dependabot）就位。