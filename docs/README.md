# 文档索引

当前配置统一为 TOML；本文档集合不提供旧 JSON 配置的安装或运行入口。

## 公共文档

| 文档 | 用途 |
| --- | --- |
| [项目 README](../README.md) | 从零部署、依赖、配置和快速运行 |
| [公共架构](architecture/overview.md) | 模块边界、数据流向、调用关系和扩展规则 |
| [CHANGELOG](../CHANGELOG.md) | 按版本归纳的变更摘要 |
| [开发约定](../AGENTS.md) | 代码、测试、配置、分支与文档维护要求 |

## 任务文档

任务目录与源码的业务领域及任务名称对应。新增模块时新增表项，不复用其他模块的文档。

| 领域 / 模块 | 数据契约 | 运行手册 | 执行计划 | 变更记录 |
| --- | --- | --- | --- | --- |
| data_source / adjustment_factor | [数据契约](tasks/data_source/adjustment_factor/data-contracts.md) | [运行手册](tasks/data_source/adjustment_factor/runbook.md) | [#1 构建历史全集](tasks/data_source/adjustment_factor/plans/issue-1-build-full-history.md) | [issue #1](changes/issue-1.md) |

## 命名与新增规则

### 规划中的任务

| 领域 / 模块 | 执行计划 | 变更记录 | 状态 |
| --- | --- | --- | --- |
| data_source / minute_history | [#3 分钟数据倒序构建](tasks/data_source/minute_history/plans/issue-3-build-minute-history.md) | [issue #3](changes/issue-3.md) | 规划；代码与正式数据未实施 |

分钟任务已有 [样本数据契约](tasks/data_source/minute_history/data-contracts.md) 和 [预检/样本手册](tasks/data_source/minute_history/runbook.md)。已实现预检与样本，年度生产仍被真实数据缺口及未认证保障阻止。

本账号接口样本、研究用途及限制见 [Tushare特征实测](tasks/data_source/minute_history/tushare-feature-assessment.md)。

2025本轮网络性能证据、延后字段及原因见 [Issue #3 执行速度与延后特征](tasks/data_source/minute_history/plans/issue-3-2025-performance-and-deferred-features.md)。年度实现已存在并实际运行，是否完成以运行报告为准；上方早期规划状态不代表当前实现状态。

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
