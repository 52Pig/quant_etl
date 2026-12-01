# issue #1：历史全量复权因子任务变更记录

关联：[issue #1](https://github.com/52Pig/quant_etl/issues/1)

工作分支：`codex/issue-1-adjustment-factors`

状态：实现与本地数据验收已有记录；PR 尚未建立，尚未合并 main。

本记录与任务修改同批维护。版本摘要见 [CHANGELOG](../../CHANGELOG.md)，当前方案见 [架构设计](../architecture/overview.md)。真实配置、源数据及运行 manifest 仅保留本地，不随记录上传。

## 1. 需求与决定

把历史基准及后续每日快照合并为每只证券一个复权因子 CSV，既支持存量证券也支持新增证券；代码归属以行内字段为准，因子冲突不能静默选值。

约定一个小任务一个模块目录，主处理逻辑尽量保留一个脚本。当前目录为 `src/modules/data_source/adjustment_factor/pipeline.py`，公共入口是 `modules.cli`。配置只保留一个正式文件，通过 tasks 分段管理任务，远端只有脱敏 example。

正式输出使用临时 staging 完整校验后发布，不自动生成长期中间目录或备份。曾经为重建手工保留的旧输出备份与程序 staging 是两回事：此前备份删除操作被执行策略拦截，未记录为删除成功；其当前磁盘状态应另行检查，不能从本次文档修改推断已清理。

## 2. 已有代码变更

| 提交 | 修改目的与范围 | 验证或影响 |
| --- | --- | --- |
| f114e9a | 初始化本地 ETL、数据契约、测试和 manifest | 建立只读输入及原子发布流程 |
| e5fdd55 | 加固代码规范与新增证券处理 | 不猜测合并历史或异常证券归属 |
| 9643a45 | 统一正式配置与脱敏模板 | 正式 token 不跟踪到远端 |
| 98e0b3a | 基准短代码隔离，补充测试 | 不再补零生成猜测证券；当时 4 项测试通过 |
| cf4f988 | 合并主处理逻辑、运行参数配置化、精度与校验加固 | 当时 8 项测试通过；全量数据重建与独立校验已完成 |
| 25cd822 | 统一 CLI、任务注册和配置分段 | 12 项测试通过，提交引用 Refs #1，数据未重刷 |
| dcf8c23 | 按指定的领域/任务目录迁移，更新入口和文档 | 13 项测试通过，默认配置路径回归通过，数据未改动 |

这些记录描述当次状态，不宣称早期提交具备之后才加入的全部能力。可使用 `git show <提交>` 核查差异。

## 3. 本次变更：部署、依赖与完整文档

日期：2026-12-01。该记录与本次实现同批提交；对应提交可用下方 git log 查询，无需在提交内容中伪造自身哈希。

修改原因：原 README 缺少从零安装说明，缺少 requirements 入口，架构没有数据流/调用图，代码变更也缺少统一记录。

| 涉及文件 | 修改内容 |
| --- | --- |
| requirements.txt | 通过 -e . 安装项目，依赖声明不重复 |
| pyproject.toml | 显式声明空运行依赖、补充 README 包元数据 |
| .github/workflows/ci.yml | 先升级 pip、通过 requirements 安装，检查依赖与入口，并设置作业超时和网络重试上限 |
| README.md | 从零部署、配置字段、数据准备、运行验收和文档导航 |
| docs/ARCHITECTURE.md | 模块边界、Mermaid 数据流/调用图、运行限制与扩展规则 |
| docs/DATA_CONTRACTS.md | 输入输出、重复处理、Decimal 与 manifest 的准确契约 |
| docs/RUNBOOK.md | 执行、校验、日志、终止、恢复和无安装入口 |
| docs/EXECUTION_PLAN.md | 范围、验收阶段、历史结果与未验证边界 |
| AGENTS.md | 要求代码变更同步更新 CHANGELOG 和任务记录 |
| CHANGELOG.md / 本文 | 标准变更摘要及任务明细 |

接口与数据影响：

- 不修改业务处理函数，不更改输入/输出 schema，不增加配置文件。
- 不重刷正式数据，不改变已有 CSV 或 manifest。
- 首次安装需要支持 PEP 660 的 pip；README 明确先升级 pip。
- 当时项目运行与测试只使用 Python 标准库；之后的 TOML 迁移增加低版本 Python 条件依赖，见后续记录。
- 本次创建的 .venv 是本项目运行环境，并非行情中间数据，不提交 Git。

## 4. 本次实际验证

环境：Windows PowerShell / Python 3.9.6，新建项目 .venv。

- 起初新环境 pip 21.1.3 不支持 editable 安装，安装失败；升级到 pip 26.0.1 后重新安装成功。该故障及解决步骤已写入 README。
- 从 requirements 安装本项目成功，pip check 报告无依赖冲突。
- 已安装 quant-etl 控制台入口帮助正常。
- 使用 python -I -m modules adjustment-factors --help 验证安装入口，不依赖 PYTHONPATH。
- 使用同一新环境、隔离模式运行 13 项测试，全部通过。
- 8 份 Markdown 文档、23 个本地链接、两段 Mermaid 图定义的代码围栏和旧模块路径检查通过；Python 语法及 git diff --check 通过。图形未额外运行浏览器渲染验收。
- CI 矩阵配置为 Python 3.9 / 3.13；本机没有执行 Python 3.13，不声明远端 CI 已通过。

## 5. 已有数据验收证据

此前本地正式构建记录：5,744 个基准 CSV、306 个快照 ZIP，输出 6,174 个证券 CSV、19,083,359 行，其中 5,586 个文件末日为 20261130。6,050 个输入哈希核对通过，独立全量校验通过。此证据没有因为本次文档或模块目录调整而重新生成。

当前验证不证明逐证券逐交易日完整性，也不证明与外部供应商逐值一致；短代码隔离和日期分布需要业务审阅。详情见 [验收计划](../tasks/data_source/adjustment_factor/plans/issue-1-build-full-history.md)。

## 6. 回退、交付与后续

代码回退通过审阅提交并创建回退提交进行，不对正式数据目录做隐含回滚。配置模板新增字段时应同步本地结构，但不覆盖已有凭据。

提交用 Refs #1 关联 issue。PR 的 Closes #1 只能用于完整解决方案，合并到默认分支后才自动关闭。当前没有已经合并的 PR，不能把推送分支写成合并完成。

查看本记录对应历史：

```powershell
git log --oneline -- docs/changes/issue-1.md CHANGELOG.md
git log --oneline --grep="Refs #1"
```

后续任何代码修改，追加本任务记录的变更原因、文件、影响、实际验证和未完成项，并同步更新 CHANGELOG。后续独立任务创建自己的 issue-N.md，不把全部项目历史堆入本任务。

## 7. 文档归档调整（2026-12-01）

原因：全局 EXECUTION_PLAN 等命名无法区分后续多个模块及多个执行任务。

- 公共架构迁到 `docs/architecture/overview.md`。
- 复权任务契约和运行手册迁到 `docs/tasks/data_source/adjustment_factor/`。
- 本任务计划迁到该目录的 `plans/issue-1-build-full-history.md`。
- 新增 `docs/README.md` 统一索引，开发规则要求新增计划按 issue 和目的命名。
- 已同步修正文档链接；此前变更表中的旧路径描述当时的历史位置，并非当前入口。
- 本次只调整文档、命名约定及索引，不修改配置、处理逻辑和市场数据。
- 验证：提交前检查全部 Markdown 本地链接、代码围栏、旧路径引用和 Git 差异格式。

## 8. 唯一配置迁移至 TOML（2026-12-01）

- 原因：配置由人维护，需要注释、清晰任务分段及 Windows 路径表达。
- 修改：pipeline.load_config 使用 tomllib，Python 3.9/3.10 使用 tomli；唯一正式配置为 config/quant_etl.toml，远端模板为 quant_etl.example.toml。
- 参数结构与数值不变，本地秘密不输出、不提交；原 JSON 在逐值核对成功后删除，避免维护两份正式配置。
- pyproject.toml 新增 tomli 条件依赖，requirements 仍引用项目，不重复声明版本。
- 全部使用说明和测试改为 TOML；manifest.json 及控制台 JSON 保持原契约。
- 不重建、不改动正式市场数据。JSON 配置不再兼容；部署者应迁移现有配置并重新安装 requirements。
- 验证：提交前执行全量测试、配置逐值与脱敏结构核对、依赖/入口、文档链接和 Git 差异检查。实际结果见本次提交说明。
- 本次 Python 3.9.6 虚拟环境 requirements 安装与 pip check 通过；15 项测试覆盖原有行为及 TOML 注释、Windows 原样路径、凭据加载、非法格式拒绝。已完成原 JSON/TOML 全字段逐值核对及脱敏模板一致性检查。

## 9. 清理旧 JSON 配置残留（2026-12-01）

- 核查 config 目录只剩正式 TOML 和脱敏 TOML，代码仅用 TOML 解析，无 JSON 配置回退；旧配置已在上次迁移核对后删除。
- 删除旧 JSON 配置忽略规则，补充拒绝 JSON 配置的回归测试。
- 同步 README、开发约定、文档索引、架构、数据契约、运行手册、计划和 CHANGELOG。
- 旧命令别名、历史证券代码规则不属于 JSON 配置兼容，本次不改变；JSON manifest 与命令输出继续保留。
- 不修改正式行情数据。提交前运行 16 项测试、文档链接与差异格式检查。
