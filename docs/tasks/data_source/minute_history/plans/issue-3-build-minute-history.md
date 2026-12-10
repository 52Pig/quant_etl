# Issue #3：历史分钟数据倒序构建计划

关联：[issue #3](https://github.com/52Pig/quant_etl/issues/3)

分支：`codex/issue-3-minute-history`。实现入口：`src/modules/data_source/minute_history/pipeline.py`。本计划列出执行步骤、前置条件、产物与验收门槛；字段级格式以同目录的[data-contracts.md](../data-contracts.md)为规范，运行参数以唯一本地TOML为准。

## 目标与边界

从原始年度分钟ZIP及本地历史复权因子构建量化训练行情。年度按2025、2024、……、2000的顺序逐年执行，每年必须先独立发布并通过验收，才开始更早一年。样例人工检查已完成；用户明确要求不因年度循环而在2025完成后停止。

每个交易日输出一个`hs_quant_base_YYYYMMDD.json`文件，内容是原有JSONL格式：每行`{六位代码: {"i": ..., "d": [...], "code": "代码.市场", "name": ...}}`。`d`保持原11列，不重复保存原始OHLC；每日市值、换手率、PE(TTM)、量比和股本等字段按数据契约记录。完整Tushare原始归档、公告/财报历史以及不适合每日重复存放的数据不属于本任务。

## 输入与路径

实际路径不写死在代码中，均来自`config/quant_etl.toml`：

| 配置键 | 当前用途 |
| --- | --- |
| `tasks.minute_history.paths.source_root` | 年份原始分钟ZIP的父目录，文件名为`YEAR.zip` |
| `tasks.minute_history.paths.factor_dir` | 历史每日复权因子文件目录 |
| `tasks.minute_history.paths.anchor_file` | 统一最新因子锚点CSV |
| `tasks.minute_history.paths.latest_factor_file` | `prepare-factors`生成的代码→最新因子映射 |
| `tasks.minute_history.paths.output_root` | 年度行情输出根目录 |
| `tasks.minute_history.paths.report_dir` | 年度进度、清单、缺口、差异与验收报告 |
| `tasks.minute_history.paths.annual_cache_dir` | 必要的Tushare年度响应缓存，与行情目录分离 |
| `tasks.minute_history.exclusions` | 逐代码配置有证据的排除项与原因；当前000022.SZ/000043.SZ为债券，600849.SH按用户要求排除，601313.SH按用户确认标记源数据异常 |
| `start_year`, `end_year`, `anchor_date` | 年份闭区间和统一复权锚点；当前2000、2025、20261130 |

ZIP和因子输入只读。程序不解压为长期中间行情，不在输出目录写入adj依赖，不在每日`i`重复存储历史响应。年度失败只可清理本次PID命名且确认归属的staging，不能删除已有年份或依赖缓存。

## 当前已实现的流程

1. `inventory`检查年份归档、证券成员、哈希、因子文件和锚点覆盖。
2. `prepare-factors`读取锚点快照，生成最新因子映射与来源manifest；快照缺代码时只可使用同证券、锚点日期以前的最后一条历史因子，并记录实际日期和来源。
3. `sample`用配置清单的10只证券及2025-01-02生成可检查样例；`validate`独立从源CSV、历史因子、锚点和Tushare缓存复核，不以主解析器自身结果证明正确。
4. 年度`build`先检查样例验收、年度顺序、目标目录、空间、源证券因子覆盖和请求限制；必要日级`daily`/`daily_basic`按交易日批量请求后按代码关联。可选Tushare特征受TOML控制，缺失记状态/报告，不删除源行情证券，不用0或近似源补值。
5. 逐证券读取年度ZIP至EOF；按`daily_adj/latest_adj`计算复权weight，OHLC价格乘weight、offset为0；成交量和成交额不复权，按契约转换为手和万元。每条记录序列化前复算价格、回放、量额、字段精度和11列结构。
6. 临时结果只写`output_root/.YEAR.staging-PID`。完成覆盖、行数、文件哈希、顺序、输入/依赖哈希和独立验收后原子发布到`output_root/YEAR`。
7. `validate-year`检查已发布年度的manifest、产物哈希与结构；它不替代年度报告记录的源算术验证。

## 倒序执行步骤

执行前置条件：当前工作分支不是`main`；本地正式配置凭据可用且不回显；`prepare-factors`成功；当前样例代码/配置一致并通过验证；样例人工验收及特征范围确认已记录；先运行全范围`budget`。若总预算未通过，只可逐年运行且每一年的构建空间检查必须通过、保留`execution.min_free_bytes`。当前待运行年度的ZIP成员必须全部有复权锚点/历史日因子，除有原因的显式排除外。inventory可以列出更早年度缺口；允许先运行因子完整的较新年度，但到第一个有缺口的年份必须暂停，不能跨年跳过。

从项目根目录开始。每条命令检查真实退出码，失败时不得继续下一个步骤：

```powershell
.\.venv\Scripts\python.exe -m modules minute-history prepare-factors --config config\quant_etl.toml
.\.venv\Scripts\python.exe -m modules minute-history inventory --config config\quant_etl.toml
.\.venv\Scripts\python.exe -u -m modules minute-history sample --year 2025 --refresh-sample --config config\quant_etl.toml
.\.venv\Scripts\python.exe -u -m modules minute-history validate --year 2025 --config config\quant_etl.toml
.\.venv\Scripts\python.exe -m modules minute-history budget --config config\quant_etl.toml
```

然后对配置范围逐年执行，顺序固定为`2025→2024→…→2000`：

```powershell
.\.venv\Scripts\python.exe -u -m modules minute-history build --year YEAR --supervise --config config\quant_etl.toml
.\.venv\Scripts\python.exe -m modules minute-history validate-year --year YEAR --config config\quant_etl.toml
```

当年`report_dir/YEAR/acceptance.json`为`full_year_source_pass`且正式目录验证通过后，才将`YEAR`减1。若年份目录已存在，先`validate-year`：通过就登记为已验收并继续；失败则保留原件并调查，禁止覆盖。年度报错、超时、空间不足、因子覆盖失败或无进度时，停止当前年份和更早年份，修复后从该年份重新构建；用户要求“不要在2025完成后停止”不代表忽略质量失败。

## 年度验收与交付

每年需检查：

- 输入与输出证券/日期/分钟键覆盖一致；不静默剔除退市证券、代码变化证券或缺Tushare指标证券。
- 所有有效源分钟均通过日期、时间顺序、OHLC包络、量额非负与ZIP完整性检查。
- 复权公式、`adjustment_weight`及反向回放独立复算；量额恢复为股/元后守恒；成交额日差异按配置阈值和源精度证据分别报告。
- 所有浮点字段符合最大精度，无NaN/Infinity/科学计数法；纯六位顶层键，旧`i/d/code/name`结构，`d`恰为11列，输出文件命名包含正确日期。
- `manifest.json`记录源、因子、程序、配置、API依赖哈希及证券日/分钟数；`acceptance.json`写覆盖、舍入、缺口、差异、发布状态。
- `supplier_differences.csv`、`tushare_metadata_gaps.csv`及缺失汇总文档单独审阅。`full_year_source_pass`不表示Tushare特征完整或供应商精确parity。

## 进度、时间和资源

年度命令通过`--supervise`运行归属子进程，硬超时来自`execution.max_runtime_seconds`，当前为24小时/年。单次Tushare请求仍有独立超时、有限重试和退避；全进程仍有内存、总行数、磁盘保留和worker树终止限制。`execution.json`记录父子PID、完整命令、开始时间、退出码；`progress.json`记录阶段、证券进度、证券日、分钟数、最后代码和耗时。元数据请求另有`metadata_progress.json`，不得把它当作行情解析进度。

长任务每隔一段时间记录两次progress快照，以计数/耗时增量核实速率。年度结束报告须记录单年实际总耗时；全范围结束后汇总总墙钟时间与逐年时间。任务创建staging前检查预估输出大小、当前可用空间和保留空间；构建中也持续检查空间、内存、总行数、句柄数和超时。没有可靠性能数据时不预报完成时刻。

超时/取消后按`execution.json`核实本任务worker及其后代已经退出。年度暂存固定为`.YEAR.staging`，每10只证券保存一次原子检查点；重启时校验源ZIP、配置、程序、复权因子、元数据响应和证券顺序签名，截断检查点之后的未提交尾部并续跑。任何签名或文件校验不符都保留现场并失败，不自动删除或覆盖。正式年份始终拒绝覆盖。

## 尚需由年度执行报告证明的事项

样例仅证明所选10只证券和一个交易日，不证明2000-2025全市场输入、Tushare每日覆盖、行业PIT、供应商量额parity或总耗时。每一项按年度报告记录真实结果；如某年不满足上面的完整性门槛，后续年度不启动并清楚记录停止原因。
