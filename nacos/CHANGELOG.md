# Changelog — oekit/nns/nacos

由 oekit/nns v0.12.0 拆分而来（治理审计 §1.2：`nns.New`——Nacos 焊死的门面
构造——独立成模块，nacos-sdk-go v2 及 alibaba 传递树隔离在此，nns 根仓回归
零第三方依赖；先例 bootstrap/nacos、registry/nacos）。

## [v0.3.2] — 2027-01-02

- 随本次 train 一并发布（只发嵌套模块，父模块本次不发版）

## [v0.3.1] — 2027-01-01

- 随本次 train 一并发布（只发嵌套模块，父模块本次不发版）

## [v0.3.0] — 2026-12-20

- 跟随 nns v0.15.0 发版（release_train 嵌套 train）（nns#378）

关联问题单：nns#378。

## [v0.2.1] — 2026-12-10

- 跟随 nns v0.14.2 发版（release_train 嵌套 train）

## [v0.2.0] — 2026-12-02

- 随本次 train 一并发布（只发嵌套模块，父模块本次不发版）

## [v0.1.0] — 2026-11-30

- **BREAKING**（对 nns 根包而言）：`nns.New(cfg, opts...)` 迁入本模块为 `nnsnacos.New(cfg, opts...)`——签名与行为逐字迁移（mock 门控、group 灌入、#210 naming/config 独立降级语义）；返回类型同为 `*nns.NNSClient`，NNSClient/NNSOption 留根包。依赖：nns v0.12.0、registry/nacos v0.2.0、registry/nacosimpl v0.3.0、logx v0.13.0。下游迁移：`nns.New(cfg, opts...)` → `nnsnacos.New(cfg, opts...)` 一行 import 改名。

关联问题单：nns#289。
