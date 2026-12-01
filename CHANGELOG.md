# Changelog

本文件记录项目面向使用者的版本变更，按 Added / Changed / Fixed 归类。未发布内容放在 Unreleased；正式发布时再归档版本与发布日期，不用本地运行日期冒充软件版本发布。

## [Unreleased]

### Added

- issue #3 预检/样本实现：26年ZIP哈希和因子覆盖盘点、Tushare有界请求与压缩离线缓存、字段探测清单、Decimal分钟复权JSONL、独立正反转换和量额/日线对照。
- 2025样本及真实阻塞报告：299只当年证券缺同代码固定锚点；样本原始量额与供应商日线有差异，未放行年度全量。

- issue #3 分钟数据处理执行计划：2025至2000倒序、独立分支、Tushare字段覆盖与时点盘点、样本人工门槛及逐年验收；尚未实施处理代码。

- 按 src/modules/<领域>/<任务>/ 组织数据处理模块；当前提供历史全量复权因子构建与校验任务。
- 唯一正式配置、脱敏模板、输入哈希和逐证券覆盖 manifest。
- requirements.txt 安装入口，新环境部署步骤与标准库依赖说明。
- 架构数据流向图、模块调用关系图、运行/数据契约/验收文档。
- 任务级变更记录与同步维护约定，详见 [issue #1 记录](docs/changes/issue-1.md)。

### Changed

- 清除旧 JSON 配置忽略规则，明确仅支持 TOML；增加 JSON 配置拒绝测试，相关文档同步更新。JSON manifest 与控制台汇总不变。

- 唯一配置迁移为 TOML，保留原参数与秘密值；Python 3.11+ 用 tomllib，3.9/3.10 安装 tomli 条件依赖。manifest 和控制台结果仍是 JSON。

- 文档按公共架构与任务领域分目录；执行计划使用 plans/issue-N-<purpose>.md，新增文档索引，避免任务增多后覆盖同名全局计划。

- 统一 CLI 根据注册表分发任务；复权处理位于 src/modules/data_source/adjustment_factor/pipeline.py。
- 路径、日期、编码、文件规则、超时和进度参数统一由配置提供。
- CI 先升级 pip，通过 requirements 安装并检查依赖、入口、测试与语法；限制安装重试和作业总时间。
- README 补齐从克隆、虚拟环境、pip 升级到正式运行和验收的流程。

### Fixed

- 合并前 review 加固快照校验：拒绝缺少必要字段或无有效证券的快照，校验归档日历日期；重复日期归档先完整分组再选择，消除遍历顺序依赖。

- 基准短代码不再自动补零生成证券，改为隔离并留痕。
- 使用 Decimal 精确比较复权因子，避免浮点精度掩盖冲突。
- 校验结果与 manifest 的证券集合、逐证券覆盖和总量对照。

### Verification

- 新建 Windows / Python 3.9.6 虚拟环境中安装成功，依赖检查通过，13 项测试通过。
- 本次文档与安装改动未重刷市场数据；历史数据运行证据和验证边界保留在任务记录。
- 以上内容在开发分支，尚未声明版本发布、PR 合并或远端 CI 成功。

关联：[issue #1](https://github.com/52Pig/quant_etl/issues/1)。后续代码变更需同步追加本文件与对应的 docs/changes/issue-N.md。
