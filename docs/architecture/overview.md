# 架构设计

排序输入核对由 CLI 调用 rank.ranker_inputs.pipeline，读取历史 PIT 和当日推理分区。可选回放仅在临时副本调用 inference_history.convert。报告保存到 `output/rank/temp/audits/ranker_inputs/`，标准输出返回结果和路径。训练数据另按[项目交付约定](project-boundaries.md)写入 `output/rank/datasets/`。

## 1. 目标与边界

### inference_history

CLI 调用 `inference_history.pipeline.main`。模块以已验收 PIT 日文件和对应年度 manifest 为行情输入，以推理目录内的旧日文件为覆盖核对依据。通过单日校验后，在原路径原子发布 schema 2 JSONL。

```mermaid
flowchart LR
  CLI["modules.cli → inference_history.pipeline.main"]
  ZIP["年度 ZIP、逐股因子、缓存"] --> PIT["minute-history：离线 PIT 构建与验收"]
  PIT --> MIGRATE["convert：保留 d，投影 i"]
  CLI --> MIGRATE
  CLI --> REBUILD["rebuild_legacy_range → _tdx_bars"]
  INPUT["旧日文件、Hermes TDX MAC、因子与股本"] --> REBUILD
  MIGRATE --> OUTPUT["原路径发布 schema 2 日文件"]
  REBUILD --> OUTPUT
```

实现与运行入口见 [离线 PIT 回刷](../tasks/data_source/minute_history/offline-backfill.md)及 [推理目录运行手册](../tasks/data_source/inference_history/runbook.md)。

### minute_history 当前实现边界

每日输出与原始归档分离：行情OHLCV读取只读分钟ZIP，复权读取本地历史adj和prepare-factors生成的最新映射；Tushare是daily/daily_basic日线与每日估值、量比、换手率、股本等字段的唯一供应商。daily/daily_basic按交易日一次批量读取并按代码匹配，不逐股票日查询，也不添加接口未声明的limit/offset分页。其余可选增强接口可延后。i.features不承载历史事件/财报/席位列表或缓存索引。完整Tushare归档仍为独立任务。

用户指定两步流程后：先生成最新adj映射，再用daily_adj/latest_adj乘价格；日级weight保存比值、offset=0。已移除公司行为价格路径。年度build按Tushare接口说明按trade_date单次批量获取daily/daily_basic依赖，并执行源记录逐日算术核验、文件读回哈希和原子发布。旧现金平移截图结论不适用于此口径；首次全年实际状态以报告为准。

新增 `src/modules/data_source/minute_history/pipeline.py`，共享CLI仅注册该模块，配置仍为唯一TOML，不复制因子任务实现。

```mermaid
flowchart LR
    C[唯一TOML] --> I[inventory: ZIP目录和哈希/因子存在性]
    C --> F[features: 有界Tushare探测]
    F --> K[独立目录的压缩响应缓存/字段清单]
    Z[只读年度ZIP] --> S[sample: 逐证券流式读取]
    A[历史因子与固定锚点] --> L[prepare-factors: 最新adj映射和来源清单]
    L --> S
    C --> Y[AnnualMetadata: Tushare交易日历]
    Y --> BM[按交易日单次批量取daily/daily_basic]
    C --> PIT[同日BaoStock名称/行业快照，仅作历史缺项回退]
    PIT --> MI
    BM --> MI[按代码/日期索引并审计覆盖]
    BM --> YC[dataset独立压缩原始响应缓存]
    C --> EN[可选Tushare增强接口/跳过策略]
    EN --> YC
    MI --> BLD[build_year: ZIP按股票和日期流式读取]
    L --> BLD
    Z --> BLD
    BLD --> AV[verify_annual_day: 对序列化输出独立算术复核]
    AV --> ST[年度唯一staging日文件]
    ST --> RV[validate_year: 读回哈希/行数/顺序/源和依赖哈希]
    RV --> PUB[原子发布YYYY目录]
    K --> S
    S --> O[YYYY-sample JSONL: 行情和紧凑当日特征]
    S --> M[report_dir: manifest和依赖哈希]
    O --> V[独立CSV读取与反算/量额/日线校验]
    Z --> V
    A --> V
    V --> R[验收/人工对照/真实差异报告]
    R --> G{自动通过和人工确认?}
    G -->|否| B[阻止年度全量]
    G -->|是| P[仍需认证年度缓存及全量验收器]
```

调用：`modules.cli.main → minute_history.main → Job(TOML) → inventory / features / sample / validate_sample`。
prepare_factors生成最新adj映射及哈希来源清单；sample调用read_days、factor_series、daily_metadata、legacy_record与legacy_transform_record；validate_sample独立读取源CSV、历史因子和映射验算比值与回放，不请求公司行为。
API请求统一 api_request，稳定请求键缓存、超时/有界退避、秘密不进入缓存键。
Tushare 调用由 `api_request` 先读取原始响应缓存。需要访问网络时，首发和重试经同一报告目录中的 SQLite 限速状态取得发送时机，再向供应商发送请求。

年度调用：main(--supervise)→归属子进程build_year→AnnualMetadata.prepare(日历+按交易日单次批量取daily/daily_basic)→按代码/交易日匹配→daily_metadata→名称/行业回退（有效期Tushare记录→同日BaoStock快照→显式标记的当前快照）→legacy_record→verify_annual_day→validate_year→原子发布。BaoStock快照必须日期精确匹配，源更新日不得晚于快照日，快照哈希记录为数据依赖；它只提供其行业分类，不伪装为申万多级板块。成功Tushare原始响应按交易日缓存；批量结果代码/日期错配或重复会失败，触及6000行上限则整批作不可认证缺失，不使用可能截断的部分响应；服务失败按配置记缺口。可选增强接口受cache_only_apis/skip_tushare_enrichment控制。supervisor有归属记录和硬超时终止树；内存索引受总行数和RSS预算约束，年度只写一份staging行情。每10只证券把已完成JSONL偏移和输入签名原子写入`build-checkpoint.json`；失败重启校验ZIP、程序、配置、因子、元数据响应及证券顺序后，从最近提交点续跑，未提交尾部截断。正式年份拒绝覆盖。供应商差异按block或report_source_preserved处理；缺非核心元数据保留股票并标未知，源量价转换错误阻止发布。`run`按end_year至start_year倒序逐年调用build_year，build_year要求较新年度已有full_year_source_pass验收，不并行跨年。

本项目是可扩展的本地量化数据处理工具集。按 `src/modules/<业务领域>/<任务>/` 划分任务，每个小任务有一个主处理脚本。统一入口负责分发，任务负责业务规则；配置、测试、数据产物各自独立。

当前包含 `data_source/adjustment_factor` 和 `data_source/minute_history`。不引入尚无实际需求的调度服务、数据库、消息队列或通用 ETL 框架。业务处理使用标准库及低版本 Python 的 TOML 解析兼容库，安装信息与将来的运行依赖以 `pyproject.toml` 为准。

## 2. 模块划分

| 位置 | 职责 |
| --- | --- |
| `src/modules/__main__.py` | python -m modules 入口 |
| `src/modules/cli.py` | TASKS 注册表、旧命令映射、任务分发 |
| `src/modules/data_source/adjustment_factor/pipeline.py` | 本任务配置解析、读取、合并、校验和发布 |
| `config/quant_etl.toml` | 唯一本地配置；按 tasks 分段，共享凭据在根节点 |
| `config/quant_etl.example.toml` | 与本地同结构的脱敏模板 |
| `tests/` | 独立任务测试与入口测试 |
| `CHANGELOG.md` | 面向版本的变更摘要 |
| `docs/changes/issue-1.md` | 本任务实现与验证记录 |

主脚本内通过函数及不可变 dataclass 分隔职责，目录隔离不同任务。仅当多个真实任务需要相同行为时才提取公共模块，不为单个小任务提前拆成大量文件。

## 3. 数据流向图

```mermaid
flowchart TD
    C["唯一配置 quant_etl.toml"] -. "路径、日期、编码、执行参数" .-> L["load_config"]
    B["历史基准 CSV"] --> R["read_baseline：逐行校验、证券归属"]
    Z["每日快照 ZIP"] --> S["select_snapshot_archives：日期范围及重复归档选择"]
    S --> T["read_snapshot：CRC、解码、日期与因子检查"]
    L -.-> R
    L -.-> S
    L -.-> T
    R --> M["证券代码集合取并集；同证券同日精确比较与合并"]
    T --> M
    M --> W["临时 staging-PID：排序后的逐证券 CSV"]
    R --> H["输入哈希、覆盖统计、异常处理记录"]
    T --> H
    H --> J["staging 内 manifest.json"]
    W --> V["validate：结构、日期、代码、因子与 manifest 一致性"]
    J --> V
    V --> G{"校验通过？"}
    G -->|是| P["os.replace：临时目录原子改名为正式输出"]
    G -->|否| F["异常退出并清理本次 staging"]
    P --> O["正式目录：逐证券 CSV 和 manifest.json"]
```

输入只读，基准后新增证券也进入输出集合。staging 是最终输出的临时名称，成功后直接改名，不再复制一份长期中间数据。程序拒绝覆盖已有正式目录，也不会自动创建备份。

## 4. 调用关系图

```mermaid
flowchart TD
    E["quant-etl 控制台命令"] --> CLI["modules.cli.main"]
    PY["python -m modules"] --> ENTRY["modules.__main__"]
    ENTRY --> CLI
    CLI --> REG["TASKS 查找并 import_module"]
    REG --> MAIN["adjustment_factor.pipeline.main"]
    DIRECT["直接执行 pipeline.py"] --> MAIN
    MAIN --> ARG["parser：build / validate 与 --config"]
    ARG --> CONF["load_config → AdjustmentFactorConfig"]
    CONF --> WHICH{"子命令"}
    WHICH -->|build| BUILD["build"]
    WHICH -->|validate| VALID["validate"]
    BUILD --> SEL["select_snapshot_archives"]
    BUILD --> RS["read_snapshot"]
    BUILD --> RB["read_baseline"]
    RS --> ROW["validate_row / normalize_factor"]
    RB --> ROW
    BUILD --> MERGE["_insert：Decimal 精确冲突检查"]
    BUILD --> WRITE["write_factor_csv / atomic_write_json"]
    BUILD --> VALID
    VALID --> RB
    BUILD --> PUBLISH["os.replace 发布目录"]
    BUILD --> CLEAN["异常处理：清理本次 staging"]
    MAIN --> JSON["输出 JSON 汇总；失败返回非零状态"]
```

`validate` 命令会读取配置，但不会调用 `build`，也不会修改数据。manifest 存在时对照文件集合、行数和起止日期；单独验证裸 CSV 目录时可没有 manifest，因此 `manifest_present` 必须单独检查。

## 5. 配置与依赖

任务配置位于 `tasks.adjustment_factors`。路径、日期、文件匹配规则、编码、超时与进度间隔属于运行参数；证券代码、CSV 字段与冲突拒绝规则属于数据契约，不作为随意关闭的开关。完整参数见 [README](../../README.md)。

`credentials` 为共享配置节点。当前离线复权任务不调用 Tushare，token 可以为空，且不写入 manifest。相对数据路径按工作目录解析，部署建议使用绝对路径。

配置统一使用 TOML 的 tasks 分段，不再读取 JSON 配置；旧命令名仍保留兼容映射。新的文档统一使用任务命名空间。包安装与命令分发不要求加载其他任务的业务实现。

仓库与本地均不保留旧 JSON 配置或其忽略规则；配置解析没有 JSON 回退。
旧命令映射仅涉及命令名称，并不提供 JSON 配置兼容。

`requirements.txt` 安装本项目；`pyproject.toml` 声明 Python 3.9/3.10 的 tomli 条件依赖、Python 版本与 setuptools 构建后端。测试使用 unittest 标准库，当前不需要额外的开发依赖文件。

## 6. 生命周期与运行限制

1. 校验配置及目录，拒绝已有正式输出。
2. 创建本次 PID 对应的 staging，读取快照并索引基准。
3. 按证券逐个合并、排序、写出，输出有界进度信息。
4. 写 manifest，完整校验，再发布。
5. 捕获失败时删除本次 staging，并重新抛出错误。

`max_runtime_seconds` 目前在构建循环边界协作检查，不是强制中断单次文件 I/O 的硬超时，也不约束独立校验命令。若部署环境要求严格墙钟时限，应由调用进程监督并在超时后结束其子进程；不能只结束等待就宣称任务停止。

同一输出目录不支持并发构建，不能让多个作业竞争发布。强制结束、断电或系统崩溃可能留下 staging；清理前必须核对目录归属与进程状态。当前没有自动断点续跑。

## 7. 文档归档

公共架构在 `docs/architecture/`；任务文档按源码的领域/任务层级放到
`docs/tasks/<domain>/<task>/`，手册与契约描述该模块的当前行为。
执行计划放在任务下的 `plans/issue-N-<purpose>.md`，用 issue 和目的区分，
同一模块可以累积多个计划，不覆盖其他任务或其他 issue 的计划。
文档文件用小写短横线命名，领域/任务目录与 Python 模块的下划线名称一致。
版本摘要仍在根目录 CHANGELOG，任务变更记录仍按 issue 保留。
完整入口见 [文档索引](../README.md)。

## 8. 扩展任务与变更追踪

新增任务步骤：

1. 建立 `src/modules/<领域>/<任务>/`，在该目录放主处理脚本和必要的包入口。
2. 实现 `main(argv)` 及可独立测试的处理/校验函数。
3. 在 `cli.TASKS` 注册命令，配置添加 `tasks.<任务名>`，仍只保留一个正式配置。
4. 添加合成数据测试，更新 README、相关契约和运行说明。
5. 更新 `CHANGELOG.md` 及 `docs/changes/issue-N.md`，提交引用 `Refs #N`。

issue 描述问题与验收；分支承载实现；提交通过引用建立可追踪关系；PR 汇总方案和证据。只有完整解决方案使用 `Closes #N`，且合并到默认分支后才会自动关闭。数据 manifest 记录输入与产物，不代替代码变更文档。

排序试制由 CLI 调用 rank.ranker_inputs.dataset。features 读取交易日历、身份映射、上市区间和 PIT 分钟数据，经 stage、bars、features 和 shards 按日写入试制目录。checks 回放固定日。audit 单独调用 index 建无标签窗口及入口，再由 labels 左连接监督，verify 核对 v2 和输入文件，capacity 对比年度清单及磁盘预算。两步均不接收召回文件。试制清单的 acceptance_status 为 unverified。
