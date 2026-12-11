# 历史分钟数据运行手册

2000–2025 年训练用 PIT 产物请从 [离线回刷](offline-backfill.md) 开始。普通前复权路径的最新锚点与时点模式的首因子分别配置和验收。

## 前置条件

在项目根目录按[项目README](../../../../README.md)创建环境并安装依赖。所有路径、年份范围、锚点、精度、Tushare参数、超时和资源限制都来自本地唯一配置 `config/quant_etl.toml`；提交仓库的 `quant_etl.example.toml` 不含真实凭据。不要把token放在命令行或日志中。

运行前确认：

1. 当前分支不是`main`，样例由当前代码及配置生成并通过`validate`，人工确认及特征覆盖确认已在本地配置中记录。
2. `prepare-factors`生成的最新因子映射、历史因子输入和锚点文件存在；因子冲突/缺失不得靠默认1或跳过股票解决。
3. 目标年份不存在，或先用`validate-year`检查已发布年。正式年份拒绝覆盖；不要删除或重命名已有结果来绕过验证。
4. `budget`确认全范围空间；如果全范围预算未通过，只能逐年继续，并要求每年`build`自带的估算及剩余空间检查通过。当前待运行年份自身不得有未解决源证券/因子缺口，输入ZIP/因子均只读。更早年份的缺口只阻止到达该年份，不倒过来阻止已通过本年检查的较新年份。

## 单年执行

基础资料可在分钟构建之外预取，按配置的 `basic_metadata_prefetch_workers` 并发年度任务，逐年检查原始年度ZIP中的证券代码，按该年最后一个Tushare开市日查询有效名称、申万行业和板块成员，并复用/填充Tushare原始响应缓存。缺少Tushare历史分类时，可读取 `historical_metadata_root/YEAR/metadata_YYYYMMDD.jsonl` 中日期完全匹配的BaoStock快照。快照的`source_update_date`必须不晚于`asof_date`，来源哈希随证券结果记录。命令支持中断后继续，已完整记录跳过，缺项保留状态并在再次运行时重试。

```powershell
.\.venv\Scripts\python.exe -u -m modules minute-history prefetch-basic-metadata --start-year 2000 --end-year 2022 --supervise --config config\quant_etl.toml
```

总进度位于 `report_dir/basic_metadata_prefetch/progress.json`，每年进度位于 `report_dir/basic_metadata_prefetch/YEAR/progress.json`，逐代码结果位于同目录的 `records.jsonl`，年度汇总位于 `manifest.json`。原始成功响应及哈希保存在配置指定的 `annual_cache_dir`。名称、行业名称和板块列表都齐全时计为 `complete`；仅存在配置中明确列出的日期范围和证券代码例外时计为 `complete_with_exceptions`，其他缺项仍计为 `partial`。目前仅接受十只证券在2000-2005年的行业名称和板块列表缺项，名称继续保留；分钟输出将行业名称写为 `null`、板块列表写为 `[]`，并在 `i.basic_metadata_exception` 记录原因。该例外不改变分钟行情、复权因子、成交量或成交额校验，也不延伸到其他日期。分钟解析仍使用其原有逐日有效期判断，并可复用已缓存的历史接口响应。

PowerShell示例（每条命令都检查退出码）：

```powershell
.\.venv\Scripts\python.exe -m modules minute-history prepare-factors --config config\quant_etl.toml
.\.venv\Scripts\python.exe -u -m modules minute-history sample --year 2025 --refresh-sample --config config\quant_etl.toml
.\.venv\Scripts\python.exe -u -m modules minute-history validate --year 2025 --config config\quant_etl.toml
.\.venv\Scripts\python.exe -m modules minute-history budget --config config\quant_etl.toml
.\.venv\Scripts\python.exe -u -m modules minute-history build --year 2025 --supervise --config config\quant_etl.toml
.\.venv\Scripts\python.exe -u -m modules minute-history repair-year-metadata --year 2025 --config config\quant_etl.toml
.\.venv\Scripts\python.exe -m modules minute-history validate-year --year 2025 --config config\quant_etl.toml
```

`repair-year-metadata`只用于已经发布且manifest哈希匹配的年度目录。它先保留已有行业名称及层级，再用本地名称/行业/板块快照补空值。北交所旧代码先通过Tushare `bse_mapping(o_code=旧代码)`转换为`920xxx.BJ`，所有历史基础资料查询使用新代码。名称优先按`namechange`有效期选择；行业/板块优先按交易日有效区间选择申万`index_member_all`。`bak_basic`用于其数据覆盖期内的历史名称和行业，Tushare资料说明该接口自2023-05-18起有数据；该日以前继续使用申万成员等来源。仍缺行业时用`stock_basic.industry`；THS、DC、TDX成员兜底分别以`ths_member(con_code=...)`、`dc_member(con_code=..., trade_date=...)`、`tdx_member(con_code=..., trade_date=...)`查询。成员接口返回的板块代码再按对应指数接口解析成名称。`stock_basic`或THS当前快照必须标记非历史时点范围。缺项继续记录来源状态并阻止年度验收；不推测名称或分类。逐日文件原子替换，保留分钟数组、更新manifest并登记响应缓存依赖；运行结束重新校验年度输出。支持从`metadata-repair-checkpoint.json`断点继续。年度构建也使用这套回退逻辑。

首次批处理前应运行`inventory`确认年份ZIP、证券成员和因子覆盖。`prepare-year`是可选预取；`build`会准备并复用成功的年度Tushare缓存。样例当前配置为2025-01-02的10只证券；刷新样例只允许替换哈希确认属于本任务的样例。样例输出仍使用既有`hs_quant_base_YYYYMMDD.json`文件名及JSONL内容。

## 多年倒序运行

日级缓存由 `market_daily_workers` 限制单年并发，示例为 4 路。同一 `report_dir` 下的分钟历史任务通过 `tushare-rate.sqlite3` 共用 `tushare_requests_per_minute` 上限。首发与重试都经过限速，成功缓存可直接复用。示例为 200 次/分钟，按账号和代理额度配置。运行中的进程启动时读取配置，重启日级缓存队列后从已成功响应继续。

唯一TOML中的`start_year`、`end_year`限定范围；默认年度顺序由`Job.years()`按`end_year`至`start_year`递减。年度行情互相独立，每年可单独启动；只有输入因子和样例验收通过、且该年度磁盘余量满足要求时才构建。多个年度可并行运行，但必须限制年度数和每年API并发，避免超过供应商限流及内存、磁盘预算。`annual.allow_parallel_years=true`时允许越过较新年度状态独立启动；每个年度仍须各自完成`full_year_source_pass`并通过`validate-year`。

全范围budget按样例外推输出大小；其状态`blocked_disk_budget`表示当前盘无法容纳全范围估算及安全余量。`annual.output_source_multiplier`按2025十证券样例的输出/源比率1.5718再加安全余量向上取2.0，单年构建开始前按该系数加总源ZIP大小并保留`execution.min_free_bytes`。逐年可继续到空间检查失败为止；失败后不降低20GiB余量、不删除已有用户数据，也不启动下一年。全范围报告估算需要约459.4GB，D盘可用约452.3GB且需保留20GiB，因此完整26年范围仍有约28.6GB预算缺口。

每年执行`build --year YEAR --supervise`，确认该年`report_dir/YEAR/acceptance.json`状态为`full_year_source_pass`后，再执行下一个更早年份。已存在的年份先运行`validate-year`；若已通过则不重建，若不通过则保留并查明原因，不能静默覆盖。单年硬超时由`execution.max_runtime_seconds`控制，当前配置为24小时；超时后核实本任务进程树已退出及失败staging归属，再决定修复和重跑。成功API依赖缓存可复用。任务过程的状态、耗时、股票/证券日/分钟数在`progress.json`，supervisor的worker PID、命令、开始时间和退出码在`execution.json`。

## 复权因子预检

预检仅要求含有成交量或成交额的证券交易日具备精确复权因子。全天`vol=0`且`amount=0`的占位行会由分钟解析器省略，因此无需查询或补入该日复权因子；非零成交日仍要求精确的本地或Tushare因子，不能按相邻日推算。

后续年度进入分钟解析前，先运行：

```powershell
.\.venv\Scripts\python.exe -u -m modules.data_source.minute_history.factor_preflight --year YEAR --config config\quant_etl.toml
```

预检逐只流式读取年度ZIP的真实分钟日期，与本地历史因子CSV核对；只对实际源数据存在且因子缺失的证券日，按交易日复用Tushare全市场`adj_factor`响应并写入因子CSV。每条写入都记录在`report_dir/YEAR/adj-factor-auto-repairs.jsonl`，扫描和修复进度在`factor-preflight-progress.json`。没有精确Tushare行、因子文件异常、目标年度已开始构建，或会修改未完成年度检查点时，预检失败并阻止build。预检不会创建中间行情文件。

当前已启动的2023年度任务无法回到预检阶段；它仍使用逐证券精确补因子机制。后续2022至2000队列会在每年build前运行预检，并在build和`validate-year`通过后再进入更早年份。

## 数据来源与完整性

年度分钟解析遇到本地CSV缺某证券某交易日因子时，会按`trade_date`查询全市场Tushare `adj_factor`，只接受交易日期正确、证券代码唯一且因子为正的精确记录；将其原子写入本地历史因子CSV、刷新prepared因子清单，并把原始响应纳入年度依赖与`adj-factor-auto-repairs.jsonl`审计。按日缓存可供同日其他证券复用。供应商查询失败或没有该证券的精确行时，任务保留断点并失败；不得用相邻日推算或默认1。手工补因子时也遵循相同验证要求，并重新运行`prepare-factors`后续跑。

- 分钟行情逐证券读取`source_root/YEAR.zip`，不解压成持久中间行情；历史复权adj从`factor_dir`读取，统一锚点从`anchor_file`读取。
- 证券成员以ZIP为准；只有唯一TOML的`[tasks.minute_history.exclusions]`明确列出并附原因的代码才排除。目前明确排除债券`000022.SZ`、`000043.SZ`、用户要求删除的`600849.SH`，以及用户确认属于源数据异常的`601313.SH`。其他缺因子证券保持阻塞，不能静默漏掉。
- 每日`daily`和`daily_basic`按Tushare文档支持的`trade_date`批量读取并按证券代码关联；按`market_daily_workers`有界并发，当前默认每个年度2路，响应完成后由单线程校验、合并和记录进度。daily_basic至少覆盖普通/自由流通换手率、量比、流通股本、PE(TTM)、总市值、流通市值。每日指标失败按当前配置留缺口，不删行情证券，不用其他来源、前后日值或0补齐。某字段缺失/null必须从status、coverage和缺口报告辨别。
- `annual.skip_tushare_enrichment=true`只控制可选增强特征；daily/daily_basic仍由年度批量逻辑处理。`training_daily_apis`白名单目前控制资金流、融资融券、大宗汇总和涨跌停价等扩展组，失败原因留在报告和对应状态，不转成0。
- Tushare请求成功响应与哈希保存在`annual_cache_dir`或配置的缓存目录，不写入每日行情目录；缓存只能证明对应参数/日期已有响应，不能证明全历史覆盖。
- 日终指标`feature_cutoff=after_close`；不把日终换手、量比、市值或PE当作同日盘中信息。详细字段、单位、精度和缺失语义见[数据契约](data-contracts.md)。

## 输出与验收

- 行情：`output_root/YEAR/hs_quant_base_YYYYMMDD.json`；每个交易日一个JSONL文件，每行一个证券对象，保持旧`{六位代码: {i,d,code,name}}`结构。
- 报告：`report_dir/YEAR/`中的`progress.json`、`execution.json`、`metadata_manifest.json`、`manifest.json`、`acceptance.json`、`supplier_differences.csv`、`tushare_metadata_gaps.csv`及缺失汇总文档。
- 年度数据只在`output_root/.YEAR.staging`写临时结果。每完成`checkpoint_every_securities`只证券（默认10只）就刷新JSONL和报告文件，并原子写入`report_dir/YEAR/build-checkpoint.json`。异常退出后保留暂存数据；重启时核对代码前缀、程序/配置/ZIP/因子/API依赖签名，再按已提交文件偏移截去未提交尾部，从最近检查点继续。正式`output_root/YEAR`始终不被续跑覆盖。
- 源分钟文件中全天所有分钟`vol=0`且`amount=0`的证券日表示停牌/无成交占位行。读取器仍完整校验时间顺序、数值和ZIP CRC，但不生成日线记录，也不要求该日复权因子或日级Tushare行情；当日部分分钟有成交时整日原样保留，包括其中为零的分钟行。
- 15:00尾盘记录是收盘竞价记录，收盘价可能在有成交量和成交额时仍落在该行low/high之外。对`15:00`记录只要求open位于low/high内，close原样保留。其他时间点仍执行严格OHLC包络检查，源回放逐值验收。
- 发布前在年度staging内补齐并校验每条记录的`name`、`industry_name`和非空`sector_list`。数据优先取有效期匹配的Tushare历史记录，再用配置的本地名称与板块快照补充。若仍有任一证券日缺项，年度构建失败并保留staging和检查点，不发布不完整目录；修复来源后可从检查点继续。
- `validate-year`也会逐条确认这三个基础字段，确保旧年度或人工修改后的输出不能以行情校验通过代替基础资料验收。已发布年度使用`repair-year-metadata --year YEAR`原子补写JSONL并更新manifest哈希，完成后重新执行严格年度验收。
- 基础资料修复进度在`report_dir/YEAR/metadata-repair-progress.json`，包含已完成日文件、当前日文件、已处理记录数和各字段补齐数。
- Tushare代理返回429/5xx或连接池暂不可用时，同一接口进入配置的`provider_cooldown_seconds`冷却期，避免对耗尽的上游池重复重试。`namechange`、`stock_basic`、`index_member_all`失败会写入`historical_metadata_failures.jsonl`并标记具体状态，分钟解析继续。失败不得记为成功的空响应。年度严格验收仍要求每条记录名称、行业和分类列表完整。修复任务保留当前JSONL文件内每250条记录的临时检查点，重启时校验并续写该文件；已完整的日文件按哈希跳过。
- PIT 北交所构建使用 `paths.canonical_factor_dir` 和 `paths.annual_cache_dir/bse_mapping`。按 920 代码查同一证券的首因子与精确交易日因子，输出保留 ZIP 源代码，manifest 记录因子文件及映射哈希。配置规范归档后，如缺唯一映射、因子文件或精确日期，先核查归档和缓存。解析不会自动修改规范归档。有关重刷及 600580.SH 隔离见[相邻日审计](adjacent-day-audit-20261211.md)。
- 接口返回结构合法且业务成功的空响应会按请求哈希缓存并跨年度复用。只有代理明确返回失败或缓存不存在时才重请求，避免重复查询成功的空结果。
- 逐日补齐的Tushare `adj_factor`响应属于单只证券的复权因子修复证据，不纳入年度全局续跑签名；检查点会逐只核验所有已提交证券的因子CSV哈希。已提交证券因子变化仍会阻止续跑，未提交证券的新因子修复不会使已提交前缀失效。
- 暂存目录和检查点必须同时存在；若签名不匹配、文件比检查点短、代码顺序变化或任一依赖变化，程序会拒绝续跑并保留现场。不要手工删除、改名或编辑检查点/暂存文件；如确实要从头构建，先按`execution.json`确认所属进程均已退出，再由负责人明确处置该年度暂存结果。
- `supplier_difference_policy=report_source_preserved`保留源分钟值并报告与Tushare日线的差异；源精度分类不等于供应商逐值一致。`full_year_source_pass`也不等于每日特征无缺失或供应商parity通过，须单独审阅`acceptance.json`、差异文件和缺口报告。
- 金额、价格、市值等单位与精度以契约及TOML为准。绝不通过修改源值凑齐供应商日线。

## 进度、超时与停止

检查`report_dir/YEAR/progress.json`中的`phase`、`securities_completed/total`、`security_days`、`minutes`、`last_code`和`elapsed_seconds`。`metadata_progress.json`仅表示元数据请求进度，不等于行情解析进度。比较两次快照的计数/耗时增量判断真实速度；CPU使用率也应根据采样区间增量计算。

需要中止时，先读`execution.json`核实完整命令和worker PID，再按该PID终止进程树；不得按python进程名批量终止。确认子进程退出后检查`progress.json`、`build-checkpoint.json`和staging；存在且签名有效的检查点可续跑，缓存也会保留供请求复用。完成/失败/超时后核实本任务进程无残留。

## 离线验证时点数据

在项目根目录使用同一个 TOML。可先执行样例、验收样例，再构建同年数据。

~~~powershell
python -m modules minute-history sample --year 2025 --point-in-time --supervise
python -m modules minute-history validate --year 2025 --point-in-time --supervise
python -m modules minute-history build --year 2025 --point-in-time --supervise
python -m modules minute-history validate-year --year 2025 --point-in-time --supervise
~~~

该模式从年度分钟 ZIP、逐股因子和已缓存响应读取。数据和报告分别落在配置的 output_root 与 report_dir 下的 point-in-time 子目录，保留旧口径数据与断点。年度报告记录行情回放验证和基础资料缺项。训练输入按盘中时间截断分钟序列，仅关联较早交易日的 i.post_close。


### Repair basic metadata in the point-in-time output

Run `python -m modules minute-history repair-year-metadata --year 2025 --point-in-time --supervise --config config/quant_etl.toml`. Read file counts and missing-value rates in the annual reports. The repair uses a per-file checkpoint and preserves the original minute arrays.

The 2014 source exception for `000562.SZ` at `2014-08-18 11:30:00` is exact-value scoped. A changed close, volume, amount, or OHLC field does not match the exception and remains a validation error.

### Backfill point-in-time minute turnover

Run `python -m modules minute-history repair-minute-turnover --year 2025 --point-in-time --supervise --config config/quant_etl.toml`. Repeat in descending year order. Rerun the same command after interruption. The per-year report contains the turnover checkpoint, execution record and estimated and missing minute counts.

### Daily indicator backfill

Run `python -m modules minute-history repair-daily-indicators --year 2025 --point-in-time --supervise --config config/quant_etl.toml` after the minute-turnover writer completes for the same year. Yearly progress and missing-value counts are in `daily-repair-progress.json`.

### 已发布 PIT 价格修复和回测读取

运行 `python -m modules minute-history repair-pit-prices --year 2025 --point-in-time --supervise --config config/quant_etl.toml`。受影响年份为 2025 至 2021、2003 和 2002。同一年只运行一个写任务。任务复用 ZIP、因子及已发布日文件，逐日核验后原子替换，未受影响证券行按原字节复制。中断后使用相同命令续跑。进度和进程记录为 `price-repair-progress.json` 和 `price-repair-execution.json`，检查点为 `price-repair-checkpoint.json`。暂存索引在任务完成后删除。

在同一轮回测中固定年度 manifest。用 `modules.data_source.minute_history.point_in_time.load_backtest_day(path, manifest)` 读取交易日，校验日文件哈希，排除隔离日并按 920 代码合并北交所记录，映射重复行的分钟数组不一致时拒绝使用。用同一版市场交易日历逐日推进：

~~~python
from modules.data_source.minute_history.point_in_time import (
    adjacent_session_returns,
    intraday_feature_minutes,
    intraday_reference_features,
    load_backtest_day,
    post_close_features_for_next_session,
    recover_raw_price,
)

previous = load_backtest_day(previous_path, previous_manifest)
current = load_backtest_day(current_path, current_manifest)

record = current["000001.SZ"]
available_minutes = intraday_feature_minutes(record, "20250103103000")
reference_features = intraday_reference_features(record)

# 收盘后形成的特征只在下一个市场交易日开始前可用。
features = post_close_features_for_next_session(
    current, "20250103", "20250106", trading_dates
)

# 收益标签必须跨连续市场交易日。
returns = adjacent_session_returns(
    previous, current, "20250102", "20250103", trading_dates
)

# 成交模拟使用从 PIT 价格回放出的原始报价。
raw_close = recover_raw_price(
    current["000001.SZ"]["i"]["post_close"]["bar_close"],
    current["000001.SZ"]["i"],
)
~~~

盘中特征保留零量额分钟的时间、量额和换手字段。价格用此前最后一笔有成交分钟的收盘价估值，当日还没有成交时价格留空。涨跌按估值序列重算。展示用名称、行业和板块不进入特征。成交撮合单独使用有成交的原始报价参考。分钟收盘后产生的信号从下一根可成交分钟起撮合，零量额分钟和隔离日无法成交。历史涨跌停、临停、费用和可成交规则由回测引擎处理。

交易日历使用本地 Tushare `trade_cal` 的 `is_open=1` 日期。跨缺日、停牌或隔离日时留空单日标签并重置短期滚动窗口。已有持仓可用最后可用价格标记为停牌估值，保留持仓直到出现可交易行情。需要含分红的持仓损益时，撮合使用原始报价，现金及股数变更使用当时生效的公司行动，避免与复权收益重复计入。

价格回放中，若展示用资料快照已更新，验收报告记录发布时与当前的哈希。原 manifest 的依赖哈希保留。严格年度验收仍要求依赖一致。

If PIT parsing leaves a resumable staging directory after dated industry metadata was withheld, run the versioned staging metadata repair before resuming the build. It uses the accepted `basic_metadata_prefetch/YEAR/records.jsonl`, restores dated cached SW membership where available, updates committed output offsets, and preserves each minute array byte-for-byte.

2013 ???????? 27 ? 11:30 OHLC ??????? 000522.SZ?000527.SZ?000562.SZ??????????????????????????????????????????????????????????????????????????
