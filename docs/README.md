# 文档索引

[同花顺季度财务三表](tasks/data_source/hithink_quarterly/runbook.md) · [迁移记录](changes/hithink-quarterly.md)

[跨项目输入输出与 Git 边界](architecture/project-boundaries.md) · [排序数据实施计划](tasks/rank/ranker_inputs/plans/issue-11-ranker-inputs.md) · [验证记录](changes/issue-11.md)

[排序一期输入对账](tasks/rank/ranker_inputs/runbook.md)

当前配置统一为 TOML；本文档集合不提供旧 JSON 配置的安装或运行入口。

## 公共文档

| 文档 | 用途 |
| --- | --- |
| [项目 README](../README.md) | 从零部署、依赖、配置和快速运行 |
| [公共架构](architecture/overview.md) | 模块边界、数据流向、调用关系和扩展规则 |
| [跨项目职责边界](architecture/project-boundaries.md) | quant_etl、Hephaestus-Forge 和 Atropos 的数据、训练、推理职责 |
| [CHANGELOG](../CHANGELOG.md) | 按版本归纳的变更摘要 |
| [开发约定](../AGENTS.md) | 代码、测试、配置、分支与文档维护要求 |

## 任务文档

任务目录与源码的业务领域及任务名称对应。新增模块时新增表项，不复用其他模块的文档。

| 领域 / 模块 | 数据契约 | 运行手册 | 执行计划 | 变更记录 |
| --- | --- | --- | --- | --- |
| data_source / adjustment_factor | [数据契约](tasks/data_source/adjustment_factor/data-contracts.md) | [运行手册](tasks/data_source/adjustment_factor/runbook.md) | [#1 构建历史全集](tasks/data_source/adjustment_factor/plans/issue-1-build-full-history.md) | [issue #1](changes/issue-1.md) |
| data_source / minute_history | [数据契约](tasks/data_source/minute_history/data-contracts.md) | [运行手册](tasks/data_source/minute_history/runbook.md) | [#3 分钟数据倒序构建](tasks/data_source/minute_history/plans/issue-3-build-minute-history.md) | [issue #3](changes/issue-3.md) |
| data_source / inference_history | [schema 2 字段字典](tasks/data_source/inference_history/data-contracts.md) | [运行手册](tasks/data_source/inference_history/runbook.md) | — | [issue #3](changes/issue-3.md) |
| recall / word2vec_dataset | — | — | [#7 Word2Vec 数据集详细设计](tasks/recall/word2vec_dataset/plans/issue-7-word2vec-project-implementation.md) | [issue #7](changes/issue-7.md) |

2000–2025 年训练数据的缓存、构建、续跑和验收见 [离线 PIT 回刷](tasks/data_source/minute_history/offline-backfill.md)。

PIT 分钟价格跳变的全量审计范围、北交所因子映射异常及复权口径见 [2026-12-11 审计记录](tasks/data_source/minute_history/price-jump-audit-20261211.md)。 修复、重刷验收和回测用法见 [#6 执行计划](tasks/data_source/minute_history/plans/issue-6-fix-pit-bse-factor-mapping.md)。

2000–2025 年相邻交易日收盘跳变的扫描总量、严格连续交易日分类、根因及当前重刷状态见[全量审计记录](tasks/data_source/minute_history/adjacent-day-audit-20261211.md)。

## 命名与新增规则

### Issue #3 当前状态

| 领域 / 模块 | 执行计划 | 变更记录 | 状态 |
| --- | --- | --- | --- |
| data_source / minute_history | [#3 分钟数据倒序构建](tasks/data_source/minute_history/plans/issue-3-build-minute-history.md) | [issue #3](changes/issue-3.md) | 解析、验收及监督逻辑已实现；10证券样例已交付；年度正式数据以各年acceptance报告为准 |

分钟任务的输出schema、单位、精度和缺失语义见[数据契约](tasks/data_source/minute_history/data-contracts.md)；执行门槛、命令、倒序规则和进度位置见[运行手册](tasks/data_source/minute_history/runbook.md)及[#3执行计划](tasks/data_source/minute_history/plans/issue-3-build-minute-history.md)。

本账号接口样本、研究用途及限制见 [Tushare特征实测](tasks/data_source/minute_history/tushare-feature-assessment.md)。

2025本轮网络性能证据、延后字段及原因，以及2026-12-02按dataMCP schema按交易日批量取daily/daily_basic方案，见 [Issue #3 执行速度与延后特征](tasks/data_source/minute_history/plans/issue-3-2025-performance-and-deferred-features.md)。逻辑已通过模拟测试；MCP数据请求因40101 token过期未能实测全市场速度，2000年起覆盖尚未验证；年度状态以运行报告为准。

```text
docs/
├── README.md
├── architecture/
│   └── overview.md
├── tasks/
│   └── <domain>/
│       └── <task>/
│           ├── data-contracts.md
│           ├── runbook.md
│           └── plans/
│               └── issue-N-<purpose>.md
└── changes/
    └── issue-N.md
```

- 公共文档放公共目录，模块手册与契约放对应任务目录。
- 执行计划必须带 issue 编号和用途，例如 `issue-1-build-full-history.md`。
  同一模块以后可有多个计划；不同 issue 不覆盖同一份计划。
- 文件名采用小写短横线；领域与任务目录保留源码模块名，便于代码和文档相互定位。
- 新增或迁移文档时更新本索引及相对链接；实现变化同步更新 CHANGELOG 和任务变更记录。
- 不为尚未开展的任务创建空目录或占位文档。
