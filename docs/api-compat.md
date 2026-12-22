# API 兼容口径

> **口径单源**：三档分级、breaking 定义、`since`（承诺起点）复算公式、嵌套模块边界与 `symbols` `remove` 纪律统一见 [`oekit/matrix-tools/docs/api-lifecycle-guide.md`](https://github.com/oekit/matrix-tools/blob/main/docs/api-lifecycle-guide.md)。

本仓按 oekit 的 api-lifecycle 治理清单管理导出面稳定性：各模块的
`api-lifecycle.yaml` 是声明面，各包 package doc 的 `// 生命周期: <级别>` 标记是
可执行面，`matrix-tools/scripts/api_lifecycle_gate.py` 在 CI 对根模块与嵌套模块
各跑一次门禁，双向核对「清单 ↔ 包注释标记 ↔ 生产包集合」三处一致（新增包未
登记 / level 与标记不一致 / 标记缺失或重复 ⇒ 红），并开启 `--check-compat-doc`
核对本文承诺表与两份清单的 level / since 逐条一致。

## 三档定义

- **Experimental**：可随时改、删、拆，不承诺任何兼容；升级风险自负。适用于
  消费方为零、接口仍在演进，或测试辅助类的包。
- **Stable**：同一 minor 线内只允许 additive（新增导出符号、新增方法且给零值
  默认实现、新增错误值）；跨 minor 需要破坏性变更时，先走降级流程（降为
  Experimental + 公告）再改——降级是承诺的兑现方式，不是违约。
- **Deprecated**：本身仍按 Stable 兼容，但必须给替代符号与迁移路径；删除只
  发生在 minor 版本边界，且 CHANGELOG 必须带 BREAKING 段。

`breaking = 改已有导出符号的签名 / 改可观测语义 / 改默认值 / 删导出符号`。
修 bug（行为向文档已声明的语义收敛）不算 breaking。

## 本仓承诺

| 模块 | 包 | 级别 | since | 说明 |
|---|---|---|---|---|
| 根模块 | `.` | Stable | v0.16.0 | NNS 治理门面（NNSClient/NewWithProvider/RegisterAs/Subscribe；v0.16.0 删 WithLocalConfigOptional） |
| 根模块 | `client` | Stable | v0.17.0 | 治理核心 ServiceClient（多级降级链 + Provider 注入；v0.16.0 删 WithLocalConfigOptional 与软降级分支；v0.17.0 删零消费本地元数据 API GetLocalColor/SetLocalServiceMeta/GetLocalRegion） |
| 根模块 | `metadata` | Experimental | v0.8.0 | 元数据类型与常量（仅 nns-endpoint 测试消费，生产消费方为零） |
| 根模块 | `registry` | Stable | v0.14.1 | 服务（反）注册胶水单源（RegisterCore/NewServiceClientCore；hertz/kitex 直连薄壳生产消费） |
| nacos | `.` | Stable | v0.3.0 | Nacos 默认装配构造（bootstrap 生产接线；预填发版回改，见下文 since 口径） |

`since`（承诺起点）的口径 = **当前级别承诺的起点**：最后一次已公告 breaking 的
**下一发布版**；从未 breaking 的包取首次落地的已发布版本（两份
`api-lifecycle.yaml` 台账同口径，本表逐条对齐台账）。嵌套模块走**自己的 tag
线**（`nacos/vX.Y.Z`，台账剥前缀记 `vX.Y.Z`），拿顶层 `vX.Y.Z` 判嵌套模块会
得到错误的首现版本。复算方法：

```sh
# 根模块包（如 client）：
sha=$(git log --diff-filter=A --format=%H -- client | tail -1)
git tag --contains "$sha" --sort=v:refname | grep -E '^v[0-9]+\.[0-9]+\.[0-9]+$' | head -1

# 嵌套模块 nacos（按 nacos/ 前缀过滤）：
sha=$(git log --diff-filter=A --format=%H -- nacos | tail -1)
git tag --contains "$sha" --sort=v:refname | grep -E '^nacos/v[0-9]+\.[0-9]+\.[0-9]+$' | head -1
```

**nacos 预填自披露**：nacos 最后一次已公告 breaking 是 `nacos/v0.2.0`
（ProviderFunc 升格 `[]func() error`，nns#321），即当前最新 tag——「下一发布
版」尚未发布，本清单随下一发布版首发，台账与本表预填 `v0.3.0`；发版落地时
须核对实际版本号并**同 PR 回改台账与本表**（registry/nacos 先例：
`nacos/v0.4.1` 携带清单发布时，原预填的 `v0.5.0` 按纪律回改）。

Stable 承诺覆盖：导出符号的存在性、签名、文档化的可观测语义。不覆盖：未导出
符号、内部实现、日志/错误文案的逐字措辞（除非 godoc 明确将其声明为契约）。

本波无 Deprecated 包，也无已标 `// Deprecated:` 的导出符号；两份清单的
`symbols` 段均为空。

## 分级依据（可复算）

消费方口径：oekit 工作区内除 nns 自身外的全部 git 仓（含
matrix-tools/scripts/cross_org_consumers.json 登记的跨 org 候选），逐仓扫
HEAD 源码里 `github.com/oekit/nns` 及其子包的 import（生产 import 与
`_test.go` 分列；`oekit/matrix.go` 的元数据字符串不算 import）；计数单位 =
消费方仓数 + import 文件数。同仓嵌套模块（nacos）对父仓的消费属于模块边界内
自用，不计外部下游。

- **根包 `.`**：4 个仓——生产 1 个 import 文件 + 测试 6 个（bootstrap 1+3、
  hertz 0+1、kitex 0+1、nns-endpoint 0+1）。已公告 breaking：v0.11.0 Close
  归一、v0.12.0 nns.New 迁入嵌套模块、v0.14.0 ProviderFunc 升格
  `[]func() error`（#321，与 nacos/v0.2.0 同 train）、v0.16.0 删
  `WithLocalConfigOptional` 兼容选项（Init 配置失败严格上抛成为唯一路径）
  ⇒ Stable，承诺自本波目标发布版本 **v0.16.0** 起。
- **client**：3 个仓——生产 7 个 import 文件 + 测试 12 个（hertz 2+1、
  kitex 2+4、nns-endpoint 3+7）。已公告 breaking：v0.5.9/v0.8.0/v0.9.0、
  v0.11.0 Close/CloseWithContext 归一为 Close(ctx) error + 删零返回点哨兵
  ErrRegistrarUnavailable（#279/#277）、v0.16.0 删 `WithLocalConfigOptional`
  选项与软降级分支（LocalServiceInit 配置失败严格聚合上抛唯一路径）、
  v0.17.0 删三个零消费/无路由效果的本地元数据 API（`GetLocalColor` /
  `SetLocalServiceMeta` / `GetLocalRegion`）及内部 `localServiceMeta` 存储
  （全工作区 grep 复核零引用）⇒ Stable，承诺自本波目标发布版本
  **v0.17.0** 起。
- **metadata**：生产消费方 0 个仓（唯一消费面是 nns-endpoint 的 4 个测试
  import 文件）；v0.7.0 删零引用导出成员（#139）⇒ 按口径书「生产消费方为
  零的包默认标 Experimental」，承诺起点记最后 breaking v0.7.0 的下一发布版
  v0.8.0。
- **registry**：2 个仓——生产 4 个 import 文件 + 测试 2 个（hertz 2+1、
  kitex 2+1）。v0.13.0 首发收编两仓孪生胶水，v0.14.0 已公告 breaking
  （RegisterCore 下探接口形态，消费方同 train 迁移）；v0.14.1 仅薄委托重构、
  导出面零变化 ⇒ 接口形态已定型，Stable，承诺自 v0.14.1 起。
- **nacos `.`**：2 个仓——生产 1 个 import 文件（bootstrap/nacos/nns.go 的
  nnsnacos.New 唯一焊点）+ 测试 2 个（hertz/nns/tests、nns-endpoint）。
  v0.1.0 拆分首发（签名行为逐字迁移），v0.2.0 已公告 breaking（ProviderFunc
  错误通道升格）；此后导出面零变化 ⇒ Stable，承诺自最后 breaking 的下一发布
  版（预填 v0.3.0，见上文自披露）。

## 嵌套模块各自成册

`nacos/` 自带 `go.mod`（module `github.com/oekit/nns/nacos`）与独立 tag 线
（`nacos/vX.Y.Z`），是**独立模块**：根模块清单不登记它的包，它有自己的
`nacos/api-lifecycle.yaml`，CI 对两个模块各跑一次门禁（`for mod in . nacos`；
判据按各自 `go.mod` 读 module 路径，replacement 只允许指向本模块内的符号），
`--check-compat-doc` 对嵌套模块自动向上查找本文件的承诺表（「模块」列为
`nacos` 的行）。

## 维护纪律

- 新增生产包 ⇒ 同步登记对应模块的 `api-lifecycle.yaml` + 在 package doc 加
  标记，否则 CI 的 API Lifecycle job 判红；
- 包定级变更（升/降级）⇒ 同步改清单、包注释标记与本文档；
- 退役导出符号 ⇒ 源码标 `// Deprecated:` 并在清单 `symbols:` 段登记
  since/remove/reason/replacement，到期未删即门禁红；
- **嵌套模块发版与 `since` 核对**：每次嵌套模块发版前确认该版携带对应
  `api-lifecycle.yaml` 且 `since` 与实际发布版本线一致；若先前曾预填未来
  版本号，须在发版时回改为实际携带清单的发布版本（nacos 台账头部的预填
  自披露即按此纪律执行）。
- **台账与本文档同 PR 改**：任一模块台账的 `since` 变更时，本文的汇总表必须
  同 PR 更新（registry#354 的教训）。
