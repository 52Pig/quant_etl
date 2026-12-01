# issue #3 变更记录

关联：[issue #3](https://github.com/52Pig/quant_etl/issues/3)

## 2026-12-01：建立执行计划

- 原因：分钟数据任务需要符合项目目录约束、可逐步执行的方案及明确验收门槛。
- 新增 [执行计划](../tasks/data_source/minute_history/plans/issue-3-build-minute-history.md)，记录输入输出、精度、量额口径、Tushare接口及字段盘点、时点关联、磁盘/进程控制和年度倒序执行。
- 2025样本自动验收与用户人工确认前，不启动年度全量。命令明确标记为待实现，不假称接口已有。
- 只修改任务文档、索引与 CHANGELOG；未修改处理代码、正式配置或市场数据，未开始全量解析。
- 校验：文档链接与围栏、Git差异格式；issue关联与后续实现以本分支提交追踪。
