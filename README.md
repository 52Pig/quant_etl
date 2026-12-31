# quant_etl

[同花顺季度财务三表](docs/tasks/data_source/hithink_quarterly/runbook.md) 使用 `quant-etl hithink-quarterly --help` 查看参数。

[排序一期交付约定](docs/architecture/project-boundaries.md)将本地核对结果与正式数据集分开。`output/` 不随 Git 分发。

[排序输入核对](docs/tasks/rank/ranker_inputs/runbook.md)使用现有推理配置，运行 `quant-etl ranker-inputs --date YYYYMMDD`。

量化数据处理项目。按“业务领域 / 任务”组织模块，每个小任务保留一个主处理脚本；统一命令入口、统一 TOML 配置，保留可追踪的数据校验与任务变更记录。

当前模块：`src/modules/data_source/adjustment_factor/pipeline.py`。它把历史基准 CSV 与后续每日快照 ZIP 合并为每只证券一个历史复权因子 CSV，支持新增证券和同日冲突检查。处理过程只读本地源数据，不依赖在线行情接口。

## 文档导航

完整目录见 [文档索引](docs/README.md)。任务文档按领域和任务归档，执行计划再按 issue 单独命名。

| 文档 | 用途 |
| --- | --- |
| [架构设计](docs/architecture/overview.md) | 模块边界、数据流向图、调用关系图和扩展方法 |
| [数据契约](docs/tasks/data_source/adjustment_factor/data-contracts.md) | 输入格式、合并规则、输出与 manifest 的含义 |
| [运行手册](docs/tasks/data_source/adjustment_factor/runbook.md) | 构建、校验、进度、失败恢复和日常操作 |
| [执行与验收计划](docs/tasks/data_source/adjustment_factor/plans/issue-1-build-full-history.md) | 本任务范围、验收标准、已有结果和验证边界 |
| [版本变更](CHANGELOG.md) | 按版本归纳的变更摘要 |
| [issue #1 变更记录](docs/changes/issue-1.md) | 修改原因、涉及文件、提交和验证结果 |
| [开发约定](AGENTS.md) | 分支、模块、配置、测试及变更记录要求 |

## 1. 环境与依赖

- Python 3.9 或以上；Git；有权限访问本私有仓库的 GitHub 账号。
- 以下部署命令以 Windows PowerShell 为准，在项目根目录执行。路径包含空格时加引号。
- Python 3.11+ 使用标准库 tomllib；Python 3.9/3.10 自动安装 tomli。无需安装 pandas、Tushare 或数据库。
- `pyproject.toml` 是包元数据与依赖声明的唯一来源；`requirements.txt` 通过 `-e .` 安装本项目，不重复维护另一份第三方依赖列表。
- 构建后端是 setuptools，首次安装需要下载构建工具；安装完成后，本数据任务可以离线运行。CI 配置覆盖 Windows / Python 3.9、3.13，实际 CI 结果以 GitHub Actions 为准。

输入数据不包含在 Git 仓库中，必须自行准备。磁盘需容纳原始输入和一份最终输出；临时 staging 在发布时直接改名，不再复制一份输出。程序不自动创建长期备份。

## 2. 从零安装

当前实现尚在开发分支，先检出该分支：

```powershell
git clone --branch codex/issue-1-adjustment-factors git@github.com:52Pig/quant_etl.git
Set-Location quant_etl
python --version
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install --upgrade pip
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe -m pip check
.\.venv\Scripts\quant-etl.exe --help
```

分支合并到主分支后，普通部署可省略 clone 的 `--branch` 参数。已有工作目录则先进入该目录，不要重复 clone 或覆盖已有配置。

上述命令直接使用虚拟环境中的解释器，不需要激活环境或修改 PowerShell 执行策略。先升级 pip 是必要的兼容步骤：部分 Python 3.9 安装附带的旧版 pip 不支持本项目的 editable 安装。

网络受限时可使用 `pip --timeout 20 --retries 1` 控制安装等待；不要把镜像账号或访问凭据写入仓库。

## 3. 初始化唯一配置文件

配置只支持 TOML，不保留 JSON 配置文件或 JSON 解析兼容分支。
数据产物 manifest.json 和控制台 JSON 汇总继续使用原格式。

仅第一次安装时复制脱敏模板：

```powershell
if (-not (Test-Path config\quant_etl.toml)) {
    Copy-Item config\quant_etl.example.toml config\quant_etl.toml
}
notepad config\quant_etl.toml
```

TOML 支持注释和任务分段；Windows 路径推荐使用单引号原样字符串，日期用带引号的 YYYYMMDD 字符串。模板中有示例路径，必须按机器实际位置确认或修改。正式文件被 Git 忽略；模板与正式文件保持相同结构，模板中的密码、token 留空。

本任务配置段是 `tasks.adjustment_factors`：

| 相对该配置段的参数 | 含义 |
| --- | --- |
| `paths.baseline_dir` | 历史基准 CSV 目录 |
| `paths.snapshot_root` | 递归扫描每日 ZIP 的根目录 |
| `paths.output_dir` | 正式输出目录，构建前必须不存在 |
| `adjustment_factors.baseline_cutoff` | 基准数据截止日，YYYYMMDD |
| `adjustment_factors.snapshot_end` | 快照截止日，YYYYMMDD，必须晚于基准截止日 |
| `adjustment_factors.encoding` | 输出 CSV 编码 |
| `adjustment_factors.baseline_encoding` | 基准 CSV 编码 |
| `adjustment_factors.snapshot_encoding` | ZIP 内 CSV 编码 |
| `adjustment_factors.baseline_pattern` | 基准文件匹配规则，例如 *.csv |
| `adjustment_factors.snapshot_pattern` | 快照文件匹配规则，例如 *.zip |
| `execution.max_runtime_seconds` | 构建循环的协作式超时检查上限，秒 |
| `execution.progress_every_snapshots` | 每处理多少个快照报告一次进度，正整数 |
| `execution.progress_every_files` | 每处理多少个基准文件或证券报告一次进度，正整数 |

共享凭据位于根节点 `credentials`。目前 `credentials.tushare_token` 在本离线任务中不发起接口调用，可以为空。数据路径建议使用绝对路径；相对路径按进程工作目录解析，不按配置文件所在目录解析。

## 4. 准备输入

1. 基准目录包含历史 CSV，必要列为 `code,date,adj_factor`，记录日期不晚于配置的基准截止日。
2. 快照根目录下放置 `YYYY-MM-DD.zip`，每个 ZIP 只有一个非目录成员 CSV；记录日期必须与 ZIP 名称对应。
3. 配置的快照截止日必须有可用 ZIP。基准之后新增的证券会自动生成新文件，不要求事先存在基准 CSV。
4. 合并按行内证券代码归属，不按源文件名猜测代码。短代码、历史代码与重复归档规则见[数据契约](docs/tasks/data_source/adjustment_factor/data-contracts.md)。

## 5. 执行与验收

```powershell
.\.venv\Scripts\python.exe -m modules adjustment-factors build --config config\quant_etl.toml
if ($LASTEXITCODE -ne 0) { throw "构建失败，请检查日志" }

.\.venv\Scripts\python.exe -m modules adjustment-factors validate --config config\quant_etl.toml
if ($LASTEXITCODE -ne 0) { throw "校验失败，请检查输出" }
```

安装后也可用 `.\.venv\Scripts\quant-etl.exe adjustment-factors build --config config\quant_etl.toml`。两个入口调用相同任务模块。

输出目录包含 `<证券代码>.csv` 和 `manifest.json`。CSV 列固定为 `code,date,adj_factor`，按日期排序且唯一，证券文件名保留交易所后缀，例如 `000001.SZ.csv`。

命令失败返回非零退出码；仅看到 CSV 或进度日志不代表成功。正式验收需同时确认退出码、完整 manifest 和独立校验结果。输出已存在时拒绝覆盖；需要重建时，应先明确保留或清理旧输出的策略，不能直接在正式文件上追加修改。

详细故障处理、日志与终止方法见[运行手册](docs/tasks/data_source/adjustment_factor/runbook.md)。独立校验检查结构及 manifest 一致性，不代表已经对照交易日历或外部行情源逐项核实。

## 6. 开发与持续集成

```powershell
.\.venv\Scripts\python.exe -W error::ResourceWarning -m unittest discover -s tests -v
.\.venv\Scripts\python.exe -m compileall -q src tests
```

测试使用临时目录和合成数据，不依赖私人输入或生产输出。CI 使用同一份 `requirements.txt` 安装，检查依赖、入口、测试和语法编译；不在 CI 中访问本地行情目录。

```text
src/modules/
├── cli.py
└── data_source/
    └── adjustment_factor/
        └── pipeline.py
config/
├── quant_etl.example.toml    # 提交到 Git
└── quant_etl.toml            # 仅本地
tests/
docs/
└── changes/issue-1.md
pyproject.toml
requirements.txt
```

新增任务时，在 `src/modules/<领域>/<任务>/` 增加独立模块，在 `cli.TASKS` 注册入口，在同一配置中新增任务段，并补充测试及任务变更记录。公共代码只在确有多个任务复用时提取。

所有代码变更在独立分支完成；提交使用 `Refs #N`，完整解决方案的 PR 使用 `Closes #N`。合并到默认分支时才会自动关闭 issue。每次修改需同步维护对应的 `docs/changes/issue-N.md`，不能只留提交标题。

## 7. 常见问题

## 分钟历史任务（issue #3）

入口为 `python -m modules minute-history`。配置集中于唯一的 `config/quant_etl.toml`，共享token与服务地址仅保存在本地配置；仓库中的example不含凭据。
从零部署、输入输出、字段schema、验收门槛和2025→2000逐年倒序步骤见[运行手册](docs/tasks/data_source/minute_history/runbook.md)、[数据契约](docs/tasks/data_source/minute_history/data-contracts.md)和[#3执行计划](docs/tasks/data_source/minute_history/plans/issue-3-build-minute-history.md)。

接手历史训练数据请从 [2000–2025 离线 PIT 回刷](docs/tasks/data_source/minute_history/offline-backfill.md) 开始。推理目录的本地迁移和 2026 在线重建见 [运行手册](docs/tasks/data_source/inference_history/runbook.md)及 [schema 2 字段字典](docs/tasks/data_source/inference_history/data-contracts.md)。
年度入口已实现：先用 `prepare-factors`生成最新adj映射，再对每年运行 `build --year YEAR --supervise`，通过`validate-year`并确认该年`acceptance.json`为`full_year_source_pass`后再进入更早一年。行情进度看`report_dir/YEAR/progress.json`，指标请求进度看`metadata_progress.json`，进程身份看`execution.json`；测试和样例通过不代表全历史完成。

按用户指定的两步复权流程：`prepare-factors`生成代码→最新adj映射，解析时以`daily_adj/latest_adj`乘价格，offset固定0；不依赖公司行为。输出保持旧`i/d/code/name`结构、11列分钟顺序和`hs_quant_base_YYYYMMDD.json`文件名（内容为JSONL）。市值、流通市值、换手率等缺口与日线供应商差异分别记录，不修改源量额凑齐。2025之后的年份运行状态以年度报告为准。

### 常见问题对照

| 现象 | 排查方向 |
| --- | --- |
| editable 安装报缺少 setup.py | 先在虚拟环境升级 pip，再安装 requirements |
| No module named modules | 确认用同一虚拟环境执行安装和运行；直接从源码运行的替代方式见运行手册 |
| 找不到配置或数据目录 | 确认工作目录、--config 参数及配置中的路径 |
| output already exists | 构建拒绝覆盖已有输出，先制定旧输出处理策略 |
| snapshot end date unavailable | 确认截止日期及对应 ZIP，不要伪造或补写因子 |
| 冲突、CRC 或编码错误 | 按错误上下文排查源文件，不能跳过错误后声明全量完成 |

项目许可证见 [LICENSE](LICENSE)。`.venv`、数据、日志、manifest 与正式凭据均不提交到远端。

排序数据试制使用 `quant-etl ranker-dataset`。先配置本机 TOML 中的 `tasks.ranker_dataset` 和 `tasks.inference_history`，再按[排序输入手册](docs/tasks/rank/ranker_inputs/runbook.md)执行。试制包未签发，不能直接用于训练。
