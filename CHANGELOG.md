# Changelog

本文件记录项目面向使用者的版本变更，按 Added / Changed / Fixed 归类。未发布内容放在 Unreleased；正式发布时再归档版本与发布日期，不用本地运行日期冒充软件版本发布。

## [Unreleased]

- Refs #13 为 Python 3.13 选择提供 Windows 预编译包的 NumPy 2.1.3，保持 3.9 的依赖范围。

- 新增 `hithink-quarterly`，从 Financial-API 迁入季度三表导出与 PIT 元数据生成脚本，详见[迁移记录](docs/changes/hithink-quarterly.md)。

- Refs #11 一期新增 Hep 召回池微调对照，ETL 保持全市场单份交付。

- Refs #11 将排序试制和独立对账移至 `output/rank/temp/`，正式版本统一从 `datasets/{version}/manifest.json` 读取。

- 排序一期新增从交易日历首日开始的分月小样、断点恢复、历史名称 ST 判定、上市日龄校验和独立历史成交核对。详见 [Issue 11](docs/changes/issue-11.md)。

- Refs #11 排序历史训练 f003 启用当日 SW2 同行指标、行业残差和联合残差。实时推理对账延期。

- Refs #11 增加上一交易日流通股本估值和申万二级同行合成，按交易日历判断监督成熟。
- Refs #11 以冻结状态表修正资格，按独立交易日重建短期和长期监督。增加分钟双源对账、交易日历校验和全期标签文件审计记录。

- Refs #11 增加排序一期无标签特征试制、监督对账及 CPU 分批读取验证。试制清单禁止训练和发布。

- Refs #11 合并重复标签文件，约定磁盘预检和分片复用。

- Refs #11 训练与无标签推理均按全市场交付，召回映射只在 Atropos 内存中完成。

- Refs #11 将排序训练主表改为全市场日截面，按日发布无标签全市场索引。

- Refs #11 明确排序数据快照、共享特征复用、换池对齐和模型版本交付规则。

- Refs #11 新增排序分钟输入双源对账和临时回放，按运行保存本地审计报告到 output/rank/temp/audits/。

### Added

- Refs #3: document the offline 2000–2025 PIT backfill and inference schema 2, including field types, units, source lineage, checkpoints and validation.

- Refs #3: add a bounded Hermes TDX backfill for 2026 inference files with previous-session turnover inputs and daily publication reports.

- Refs #3: add an offline inference-history migration that maps accepted historical minute files to the current daily inference schema.

- Refs #3: handle overlapping historical name announcements in point-in-time builds and record unresolved name conflicts.

- Refs #3: add offline point-in-time minute prices with an early historical anchor, and move end-of-day data under post_close for historical training.

- Refs #3: use configured exact-date BaoStock name/industry snapshots as a provenance-tracked fallback for historical metadata gaps, without carrying later classifications into earlier dates.
- Refs #3: add an independently resumable, bounded-year basic-metadata prefetch for dated security names, SW industries, and board memberships; report per-security completeness and reuse successful Tushare response caches.
- Refs #3: record the user-approved 2000–2005 industry/sector source gap for ten securities as a date-limited metadata exception; preserve names, emit null/empty classification fields with an explicit reason, and keep other annual metadata validation strict.

### Changed

- Refs #3: set the credential-free example TOML to the verified legacy Tushare SDK endpoint; the local token remains untracked.
- Refs #3: raise bounded basic-metadata prefetch concurrency from three to four years after checking the current run has reliable progress and no proxy errors.

### Fixed

- Refs #6：按交易日续跑已发布 PIT 文件的价格回放，保留原始量额、既有元数据及换手率。新增回测读取校验、源异常日过滤和北交所代码归并。
- Refs #6: repair and validate affected 2000–2025 PIT prices, quarantine nine 600580.SH source-error days, and prevent nonconsecutive or quarantined labels. Expose causal intraday prices and verified pre-session reference features for backtests.

- Refs #6: map legacy Beijing Stock Exchange symbols to their canonical 920 adjustment-factor series in PIT minute builds, track mapping/factor hashes, and quarantine nine fingerprint-verified 600580.SH source-error days. A 2000–2025 adjacent-close audit identified 68 strict consecutive-session moves of at least 50%; historical outputs still require rebuild and annual validation.

- Refs #6：按精确的证券、时间及原始值匹配，在分钟解析入口修正 600026.SH 的 2003-04-25 11:06 最高价与收盘价，并处理 11:13 的零成交尖点。

- Refs #3: revert first-observed-trade minute truncation and preserve every source minute on active days.


- Refs #3: pace Tushare network attempts across annual worker processes, including retries, while serving local cache hits immediately. Increase the per-year daily fetch window to four workers.

- Refs #3: resume 2018 and 2017 minute builds after recording their exact 11:30 source OHLC exceptions. Treat 15:00 records as closing-auction records even when volume and amount are nonzero, preserving source close while retaining strict validation for other times.
- Refs #3: exclude full-day zero-volume and zero-amount source placeholders from adjustment-factor preflight. These dates are omitted by the minute parser, so they do not require an adjustment factor or Tushare daily features.
- Refs #3: record all 21 observed 11:30 source OHLC inconsistencies across 2019 and 2020. Each exception requires an exact match of all six source values and preserves the original values in processing.

- Refs #3: preserve two verified source-minute OHLC records whose close is one tick outside the reported high/low. The exceptions are exact code/date/time entries, retain raw values, and do not relax validation for other source rows.
- Refs #3: treat proxy upstream-pool 429/5xx responses for historical name and industry APIs as explicit provider-unavailable metadata, so transient proxy failures no longer abort minute parsing. Keep strict annual acceptance for names, SW industry, and board lists except the configured dated source-gap records, and checkpoint metadata repair within the active day file every 250 records.
- Refs #3: open a bounded per-API cooldown after exhausted transient retries to avoid hammering a Tushare proxy pool that reports `upstream_pool_exhausted`.
- Refs #3: reuse schema-valid successful empty historical metadata responses from the request-hash cache across years instead of querying the proxy again.
- Refs #3: map legacy BSE symbols with `bse_mapping` before historical lookups, use mapped 920 codes for SW and backup-basic queries, and add documented industry fallbacks without overwriting existing non-empty classifications.
- Refs #3: query THS, DC, and TDX stock memberships through `con_code` and resolve returned board codes to names only for records still missing a sourced sector list.
- Refs #3: retry atomic JSON replacement up to five times with short backoff after transient Windows permission locks, preserving a hard failure when the lock persists.
- Use unique temporary paths for concurrent Tushare cache writes so independent metadata prefetch and minute builds cannot collide on a shared request key.
- Refs #3: treat source security-days whose complete minute tape has zero volume and amount as halted/no-trade days, while still reading and validating every source row and ZIP CRC; preserve zero-activity minutes inside days that have trading activity.
- Refs #3: preserve zero-volume 15:00 closing-auction prices that differ from the final traded range, as confirmed against Tushare daily and minute records; keep the exception limited to the 15:00 zero-volume/zero-amount row.
- Refs #3: separate stable source/config/factor resume identity from mutable cached supplier-response hashes so an approved code-policy migration can resume its committed prefix when successful cache responses refresh; committed factors and output offsets remain hash-checked.

### Performance

- Refs #3: fetch date-batched `daily` and `daily_basic` market features with bounded per-year concurrency (default 2 workers), while keeping response validation and joins single-threaded. Existing request-hash caches are reused.
- Refs #3: allow independent annual builds when `allow_parallel_years` is enabled; each year keeps its own disk reserve and acceptance checks.
- Refs #3: raise Decimal computation precision to 80 after replay validation exposed an incorrect half-tick rounding result; add a regression test for the exact boundary case.

### Changed

- Refs #3：年度输出和样例共用本地名称/申万分类快照；`sector_list`按样例写入申万一至三级，一级行业同时写入`industry_name`。新增可断点续跑的`repair-year-metadata`，逐行修复已发布年度的`i`元数据并同步manifest哈希，校验分钟数组未变。
- Refs #3：年度分钟解析遇到本地因子单日缺行时，按交易日批量读取Tushare `adj_factor`，仅接受代码/日期精确唯一且为正的供应商记录，再原子补入本地CSV并更新prepared因子清单；原始响应进入年度依赖清单，逐条修复写审计JSONL。供应商无精确行仍阻断，禁止相邻日推算。

- Refs #3：单年supervisor/worker硬时限由12小时改为24小时，匹配批量Tushare实测延迟；单接口重试/超时、内存/行数/磁盘限制和进程树监督保持有界。正在运行的进程不热加载新上限。
- Refs #3：年度单年磁盘估算系数从4.0调整到2.0，与十证券样例实测输出/源字节比1.5718及全范围budget的25%安全系数对齐；20GiB硬剩余空间限制不变。全范围预算仍可阻止无法容纳完整范围的执行。
- Refs #3：年度build在开始Tushare元数据准备前立即覆盖旧progress状态为`preparing_metadata`，避免新任务刚启动时读到上次的`full_year_source_pass`。元数据请求细节继续从`metadata_progress.json`读取。
- Refs #3：为Tushare补充字段组逐日期写`metadata_progress.json`与日志，显示当前字段、日期、已完成数和状态，避免基础daily表下载结束后补充组请求看似无进度。
- Refs #3：年度inventory与build统一应用唯一TOML中的显式证券排除清单；manifest/验收分别记录源成员、纳入、排除数量和原因。按用户确认排除债券000022.SZ/000043.SZ及600849.SH；未配置排除的缺因子证券仍阻止构建。新增年度集成回归覆盖。
- Refs #3：daily/daily_basic从逐证券请求改为依据dataMCP schema按交易日单次全市场请求并按代码关联；样例和年度任务共用该逻辑，不使用接口未声明的limit/offset。请求协商gzip并安全解压；`skip_tushare_enrichment`只延后可选增强，核心量比/换手率指标继续从Tushare读取。模拟测试覆盖批量/压缩响应；MCP返回40101且SDK正确参数探测超时，未实测全市场速度/历史覆盖。
- Refs #3：2025-01-02十证券样例将daily_basic拆为核心字段组和PE TTM/总市值/流通市值字段组，两组各批量返回5,369行；10只样例均有市值、流通市值、换手率和量比。20项量额差异保留并分类为source_precision_consistent，supplier_parity_verified仍为false；未启动年度回刷。
- Refs #3：年度daily_basic同步按核心字段组及市场字段组两次批量取数，关键市值/PE TTM不再依赖此前超时的宽字段单请求；补充组失败逐日记录为字段缺失。
- Refs #3：每日指标覆盖增加`null_source_fields`，区分供应商明确空值与未请求/缺列。核实万科A 20250102 TTM归母净利润约-194.02亿元，因此PE(TTM)保持null；训练填补需在train fold内完成并保留mask，不填0或复制普通PE。

### Documentation

- Refs #3：统一分钟行情schema v3文档，明确旧JSONL文件命名/结构、所有`i`字段、11列`d`数组、单位、精度、复权与缺失语义；运行手册和执行计划更新为2025到2000逐年倒序、每年验收后再继续。索引与架构图同步修正；本次未运行年度构建。
- Refs #3：根据dataMCP实时清单核实接口参数/单次返回上限及gzip传输要求；实际数据查询被40101 Token过期拒绝，未宣称接入后已成功获取数据或性能改善。
- Refs #3：用用户提供的新凭据复核兼容SDK端点；单股指定日和单股全年区间成功，全市场逐交易日查询超时，确认需改为复用dataset或按证券区间独立归档。
- Refs #3：记录 2000–2025 PIT 分钟价格跳变审计，区分北交所旧代码因子映射异常、原始源异常及特殊交易日大幅波动；明确 PIT 使用首因子锚定的后复权式累积口径，并标注未修复的因子映射问题。 Refs #6：补充北交所因子归档覆盖、代码重叠证据和回测使用规则。

### Changed

- Refs #3：先交付10只不同沪深股票样例而不以旧全年输出验收。结果含10条JSONL记录/2,400分钟/239,721字节，名称和行业非空；价格4位、金额万元6位、调整比率16位。独立样例校验通过，供应商parity未验证，Tushare特征明确延后；48项测试通过。
- Refs #3：恢复先前排查时误补的复权因子行。按原基线和快照重建6,174文件候选，5,897文件字节完全一致，其余277文件只多出2,938条插入行、共同记录值一致；已恢复因子原件并清理临时候选。
- Refs #3：进一步落实速度优先；`annual.skip_tushare_enrichment=true`时完全略过逐股Tushare和本地缓存查询，仅在输出/报告标记`deferred_performance`。保留分钟源、复权因子、价格/量额校验。上一轮37只/分钟，禁用元数据后的吞吐待实跑验证。
- Refs #3：全年复跑确认Tushare已cache-only/offline；修复缺失元数据状态在每个交易日重复读磁盘的问题，失败状态改为每只证券内存复用，缺失记录与证据不变。补齐001285.SZ上市首日20250930的本地历史因子1.0后重启；旧进程停止于307/5748、604秒且未发布。45项测试通过，优化后的吞吐待新进程实测。
- Refs #3：最终年度取数策略收紧为全部Tushare依赖cache-only并强制offline，基础估值/量比/股本等无缓存记录延后；不等待网络。全缓存轮112秒推进64只/369万分钟，全年尚未完成，原因/后续补充已写仓库专项文档。
- Refs #3：记录未缓存股票区间301秒/只瓶颈，本轮6组非基础接口改为cache-only，缺缓存标deferred_performance；保留daily/daily_basic取数，不承诺已消除网络耗时。新增仓库性能/延后字段说明，44项测试通过。
- Refs #3：按用户要求全部Tushare特征失败/缺失不阻断源行情；失败或异常响应不使用其值，按股票/日期/字段写tushare_metadata_gaps.csv和动态tushare-missing-data.md。日历失败仅保留源日期范围、标未验证；源分钟/复权因子/量价校验仍严格。
- Refs #3：涨跌停、资金流、融资融券、大宗接口传输/服务失败明确记request_failed但不阻断行情；不按10%或市场粗略估算涨跌停，返回触限/日期身份错误仍阻断。43项测试通过。
- Refs #3：历史名称接口503不再中断年度行情；失败单列证据，i.historical_name_status=request_failed且名称未知，绝不冒充合法空响应。仅namechange允许非阻塞，核心日线和价格量额校验仍阻止失败；42项测试通过。
- Refs #3：按dataMCP核对的接口参数改为按股票取全年并立即解析，移除全市场月查询/通用limit-offset假设；满返回上限按日期二分，单股内存索引有界。实测逗号多代码在资金流可用、日线/每日指标返回空，不跨接口复用该假设。41项测试通过，年度任务重启，完成情况以实际报告为准。

- Refs #3：补齐prepare-year/build/validate-year年度入口：全市场有界分页依赖、超时后单次小页回退、ZIP流式解析、序列化结果源算术核验、文件读回与原子发布、硬超时监督。依赖保存dataset独立目录；非核心指标缺失不删除股票，大宗重复记录标歧义不汇总。41项测试通过，2025首次全年任务已启动，未宣称完成。

- Refs #3：按用户指定恢复两步因子流程：prepare-factors保存最新adj映射，解析用当日adj/最新adj乘价格；不再使用dividend现金平移。587代码回退同代码历史末条并记录日期/哈希，2025全部5,748只匹配；5日样例已按新口径重建，旧截图价格认证不再适用。

- Refs #3：为全部输出数值设置分类小数位上限，覆盖VWAP/价格/因子/股本/成交量和嵌套特征；JSON去尾零，价格反算超限拒绝输出。37项测试与5日9,948个小数值检查通过，分钟值保持一致；源量额差异未解决。

- Refs #3：每日特征改为数值白名单，仅保留资金流、融资融券、涨跌停价和大宗当日汇总；移除重复历史事件、财报、席位明细、缓存索引及未验收技术指标，新增features_schema_version=2。移除事件采集配置，全量Tushare归档另立任务。5日离线重建后442,940字节降至131,790字节，分钟数组和其他i值完全一致；36项测试通过，原10项量额源差异仍阻止全量。

### Added

- Refs #3: handle overlapping historical name announcements in point-in-time builds and record unresolved name conflicts.

- Refs #3: add offline point-in-time minute prices with an early historical anchor, and move end-of-day data under post_close for historical training.

- issue #3每日训练特征分组、daily_basic字段覆盖审计和离线依赖缓存；事件/财报历史与未认证供应商技术指标已从每日结果移除，现行准入见数据契约。不宣称26年完整特征已抓取。

- issue #3字段/单位/精度/换手率/行业/缺失与验收的数据契约讨论稿；拟schema3，待确认后统一实施，不宣称样本已完整符合。

- issue #3 预检/样本实现：26年ZIP哈希和因子覆盖盘点、Tushare有界请求与压缩离线缓存、字段探测清单、Decimal分钟复权JSONL、独立正反转换和量额/日线对照。
- 2025样本及真实阻塞报告：299只当年证券缺同代码固定锚点；样本原始量额与供应商日线有差异，未放行年度全量。

- issue #3 最初阶段的分钟数据执行计划（历史记录）：当时处理代码尚未实施；该状态已由后续实现与年度报告取代。

- 按 src/modules/<领域>/<任务>/ 组织数据处理模块；当前提供历史全量复权因子构建与校验任务。
- 唯一正式配置、脱敏模板、输入哈希和逐证券覆盖 manifest。
- requirements.txt 安装入口，新环境部署步骤与标准库依赖说明。
- 架构数据流向图、模块调用关系图、运行/数据契约/验收文档。
- 任务级变更记录与同步维护约定，详见 [issue #1 记录](docs/changes/issue-1.md)。

### Changed

- issue #3样本应用单位/精度规则：金额万元、市值亿元、百分比4位；删除xt_bk和同义重复项，历史行业/二三级归属补齐。38接口54组探测形成特征用途及历史时点限制文档；不宣称全历史特征已采集。

- 清除旧 JSON 配置忽略规则，明确仅支持 TOML；增加 JSON 配置拒绝测试，相关文档同步更新。JSON manifest 与控制台汇总不变。

- 唯一配置迁移为 TOML，保留原参数与秘密值；Python 3.11+ 用 tomllib，3.9/3.10 安装 tomli 条件依赖。manifest 和控制台结果仍是 JSON。

- 文档按公共架构与任务领域分目录；执行计划使用 plans/issue-N-<purpose>.md，新增文档索引，避免任务增多后覆盖同名全局计划。

- 统一 CLI 根据注册表分发任务；复权处理位于 src/modules/data_source/adjustment_factor/pipeline.py。
- 路径、日期、编码、文件规则、超时和进度参数统一由配置提供。
- CI 先升级 pip，通过 requirements 安装并检查依赖、入口、测试与语法；限制安装重试和作业总时间。
- README 补齐从克隆、虚拟环境、pip 升级到正式运行和验收的流程。

### Fixed

- Refs #3: revert first-observed-trade minute truncation and preserve every source minute on active days.


- issue #3按用户实际旧文件修正：日文件hs_quant_base_YYYYMMDD.json、纯六位顶层代码、内部交易所代码、成交量单位手、第11列同日股本口径分钟换手率。扩展5个样本日，逐分钟量额按单位还原守恒、价格回放通过，保留供应商源差异。

- issue #3：纠正因子比值与客户端前复权混同，000001.SZ/20250102改按已实施现金分红累计平移，价格/涨幅/振幅与截图匹配；恢复旧版i/d JSONL容器及11列分钟布局。结果目录仅一个JSONL，报告独立保存；量额源差异仍明确阻止验收。

- 合并前 review 加固快照校验：拒绝缺少必要字段或无有效证券的快照，校验归档日历日期；重复日期归档先完整分组再选择，消除遍历顺序依赖。

- 基准短代码不再自动补零生成证券，改为隔离并留痕。
- 使用 Decimal 精确比较复权因子，避免浮点精度掩盖冲突。
- 校验结果与 manifest 的证券集合、逐证券覆盖和总量对照。

### Verification

- 新建 Windows / Python 3.9.6 虚拟环境中安装成功，依赖检查通过，13 项测试通过。
- 本次文档与安装改动未重刷市场数据；历史数据运行证据和验证边界保留在任务记录。
- 以上内容在开发分支，尚未声明版本发布、PR 合并或远端 CI 成功。

关联：[issue #1](https://github.com/52Pig/quant_etl/issues/1)。后续代码变更需同步追加本文件与对应的 docs/changes/issue-N.md。


- Add resumable point-in-time basic metadata repair from hash-verified daily legacy files. Preserve minute bytes and mark backfilled fields as display-only.

- Backfill point-in-time minute turnover from the immediately preceding session using a resumable annual command.

- Restore the full daily indicator set in point-in-time output via an offline-first, resumable daily metadata repair.
- Preserve prefetched historical display names when their announcement date is unavailable, avoiding a PIT build failure on missing `name_date`.
- Add two exact-value 2014 OHLC source exceptions for 000562.SZ so the PIT year can resume at its committed prefix.

- Retain dated historical SW industry memberships in point-in-time output and recover interrupted staging from accepted metadata prefetch records.
- 2013 PIT ZIP ?????? 27 ??? OHLC ??????????????????????????????

- Preflight the remaining PIT minute archives for known source OHLC anomalies and resume 2012 from its committed checkpoint.


Handle verified full-day blank minute placeholders and resume the 2009?2000 PIT queue.
