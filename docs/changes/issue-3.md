# issue #3 变更记录

## 历史分钟数据交接文档

- [离线回刷](../tasks/data_source/minute_history/offline-backfill.md)覆盖 2000–2025 年输入、缓存、逐年构建、验收、修复和续跑。
- 补充 [历史 PIT 契约](../tasks/data_source/minute_history/data-contracts.md) 和 [推理 schema 2 字典](../tasks/data_source/inference_history/data-contracts.md)，记录字段含义、类型、单位、精度与时点规则。README 和架构文档已链接到任务入口。

## 2026-12-08 撤回多余的首笔成交分钟截断

- 逐列复核 2025 年 d 数组未发现分钟数值使用后续分钟或日终数据。先前将未来筛选风险外推为首笔成交截断，属于不必要的额外规则，现已撤回。
- 时点模式恢复保留源文件中有交易日的全部分钟行，包括首笔成交前源文件已有的零成交分钟及首笔成交后的零成交分钟。没有任何成交的整日仍按既有规则跳过。
- 新增回归测试确认：对有交易的日期保留首笔成交前后源分钟；全天零成交日期不输出。
- 2024、2023 成品此前按错误的首笔成交截断生成，现按恢复后的规则重建并复验。

## 2026-12-07 修复分钟训练版历史名称记录重叠

- 601368.SH 的两条公告有效期重叠，名称均为绿城水务。相同名称沿用最早已公开的有效公告。不同名称冲突时，将名称留空并记录状态，行情继续解析。
- 使用本地缓存核对 2025-06-25 和 2025-06-26，均取 2015-06-12 已公开的名称。增加同名重复、异名冲突和当日公告过滤回归用例。
- 核对年度输入签名与已提交前缀后，从 3,770 只股票的断点恢复 2025 年离线任务。

## 2026-12-07 修正分钟训练数据的未来信息

- 2025 年新增离线时点模式，按逐股最早的历史因子归一化分钟价，日终字段集中在 i.post_close。
- 保留原有 JSONL 文件命名、分钟列顺序、量额及精度。名称按历史公告证据保留，缺少可用日期的分类留空，分钟换手率等待可验证的盘前股本。
- 2025-01-02 十只股票的 2,400 条源分钟已完成独立回放校验。供应商历史修订仍缺少逐版本证据。

## 2026-12-07 恢复 2016–2000 分钟构建队列

- 2018、2017 已通过原始分钟源回放和基础资料验收。队列从 2016、2015 继续，保留已发布年度和已有断点。
- 2016、2015 各有 244 个交易日，分别核对了 732 笔日级请求及响应路径。预检串行补写共享的逐股复权因子，随后按年份并行执行分钟构建。
- 本地队列通过进程命令区分日级缓存和分钟构建，通过年度输出根目录定位年度暂存目录。
- 这一批使用原有前复权行情口径。最新因子锚点可能纳入历史交易日之后的公司行为。训练特征的逐时点行情和历史分类仍需单独验收。

## 2026-12-07 优化 Tushare 日级缓存采集

- 同一报告目录下的进程共用请求间隔限制，初次网络请求和重试都计入，缓存命中直接返回。
- 日级采集每年最多 4 路并发。示例配置为 200 次/分钟，本地按用户提供的 15000 积分档设置为 400 次/分钟，给代理和其他调用留出余量。代理的实际限额、响应速度和提速幅度需以运行记录为准。

## 2026-12-06 修正 2018、2017 分钟源行情校验

- 2018 年发现 18 条、2017 年发现 9 条 11:30 源记录的收盘价超出该分钟 low/high 一档或少数多档。已按代码、日期、时间和六个原始值逐条加入配置白名单，保留源值，不修正价格、成交量或成交额。
- 两年还发现 15:00 记录的收盘竞价价在有成交量、成交额时也可能超出该分钟 low/high。此前解析器只允许量额为零的15:00记录，现改为对15:00收盘竞价只校验open位于low/high，close原样保留。其他时间点仍严格校验OHLC包络。
- 2018、2017已有检查点和暂存文件保留，修复后从各自已提交股票前缀续跑，不删除已生成数据。
- 验证：新增非零成交量15:00收盘竞价回归测试，现有分钟解析测试集应全部通过。年度构建完成后继续执行`validate-year`。

## 2026-12-06 修正零成交占位日阻断复权预检

- 2018 年 `000511.SZ / 20180102` 与 2017 年 `000033.SZ / 20170103` 的源分钟行全天成交量、成交额均为零。分钟构建会省略这类停牌/无成交占位日，因此无需这些日期的复权因子。
- 复权预检扫描源ZIP时现按`vol`或`amount`是否非零收集日期，同时仍验证每行日期格式、年份和顺序。真实有成交的日期仍必须取得精确因子。
- 2018、2017预检此前因此误报Tushare缺少精确记录并退出，修正后需要重新扫描，再继续两年分钟构建。
- 验证：新增全天零成交日期过滤回归测试，并运行分钟解析测试集。

## 2026-12-06 续查 2019 和 2020 的分钟价格异常

- 扫描两个年度的原始 ZIP，2020 年发现 8 条、2019 年发现 13 条收盘价越过源最高或最低价的记录，均发生在 11:30。每条例外用证券、时间戳、四个价格、成交量和成交额精确匹配。
- 例外仅表示已确认源字段之间存在矛盾。保留源价格和量额，按原复权规则转换。这些记录的真实分钟价格仍待独立逐笔数据核验。2020 年 300782.SZ 的收盘价低于源最低价 0.90 元。
- 两年各保留 250 只股票的检查点，新增的 19 条例外均位于尚未提交的股票，继续使用已完成的日级缓存。

## 2026-12-06：记录两条源分钟OHLC包络异常

- 2019 `000004.SZ / 2019-02-21 11:30:00` 和 2020 `000576.SZ / 2020-04-09 11:30:00` 的源记录分别出现 `close` 比 `low` 低 0.01 元。原始成交量和成交额均正常。
- 配置增加精确到年份、证券和时间戳的源异常白名单，只保留原始 OHLC，不修正 high/low，不放宽其他分钟记录的包络校验。
- 两个年度任务已因这两条源异常停止，修复后应从现有 staging 断点续跑。单元测试 87 项通过，`git diff --check`通过。

## 2026-12-06：接受早期行业与板块历史源缺口

- GitHub与本地来源核查后，2000-2005年这10只证券没有可确认的同期行业和板块记录。按用户确认，不用当前分类或后续年份分类倒填，也不排除证券本身。
- 唯一TOML配置新增按证券代码和日期限定的元数据例外。股票名称仍须有效，`industry_name`写`null`、`sector_list`写`[]`，输出`i.basic_metadata_exception`及`accepted_historical_source_gap`状态供下游识别。其他日期和证券继续执行原有基础资料验收。
- 基础资料预取将此类记录标记为`accepted_metadata_exception`，年度状态显示`complete_with_exceptions`；未覆盖的字段仍属于`partial`。
- 2021分钟构建另有复权输入变化导致的断点错误：已写入1,061,606个证券日后在`920167.BJ`停止，报错为`history changed after prepare-factors`。接续时应按当前复权文件重新生成准备清单，再利用既有staging断点续跑。2022-2025均有年度验收记录。
- 验证：87项单元测试通过，`git diff --check`通过；正式年份输出尚未改写。2021断点续跑仍待执行。

## 2026-12-04：补齐缺失基础元数据并设为年度验收门槛

- 复核发现此前元数据回填仅覆盖本地快照已有内容：2025已生成文件仍有名称、行业、板块缺失。本地快照缺值时，年度性能开关又把`namechange`和申万历史成分查询一并跳过。
- 修正为本地快照优先；名称、行业或板块缺失时，按证券代码只请求一次Tushare历史接口并缓存响应，按交易日有效区间取值。申万`out_date`当天仍属于旧分类，区间首尾均包含；`namechange`无事件记录时精确回退到`stock_basic(ts_code=...)`。价格、分钟量额及分钟数组不变。可选资金流、融资融券、大宗交易等接口仍可跳过。
- 已发布年度运行`repair-year-metadata`时也采用相同补源逻辑，原子更新逐日JSONL和manifest，并把每条数据响应作为依赖留档。Tushare无匹配记录时保留schema字段的null/空字符串并写`no_matching_records`、`source_coverage_incomplete`，将缺项记入年度缺口报告；继续解析分钟行情，不按名称猜测或用其他股票分类替代。重复/冲突记录、错误证券代码等结构问题仍失败。
- 验证：测试覆盖响应缓存复用、名称主表回退、申万`out_date`边界和无匹配时不阻断。实际Tushare抽查`000040.SZ / 20250102`可取名称和申万一至三级；`001391.SZ / 20250102`验证旧分类结束日边界；`873833.BJ / 20240102`之前会阻断、现已越过并继续解析。`300114.SZ`仍无供应商名称/分类记录，缺口会明示，不伪造值。

## 2026-12-04：年度输出补齐本地基础元数据

- 原因：样例流程带有本地名称/行业/板块快照，年度常规Tushare路径没有将该快照传入输出组装器，导致2025正式输出与样例的`name`、`industry_name`、`sector_list`不一致。
- 修正年度元数据传递；`sector_list`按既有样例写入申万一至三级，申万一级也保留在`industry_name`。增加`repair-year-metadata`命令，读取已发布JSONL逐行回填本地快照中可用字段，保留未知值，不虚构分类；逐文件原子替换、记录断点并更新manifest输出哈希/快照依赖。
- 修复过程断言每条记录的分钟数组在内存中保持不变，结束后执行年度manifest、因子和依赖校验。每个日期文件原子替换，检查点含修复策略签名及待提交哈希，支持中断后恢复。
- 本地来源覆盖检查：2025源证券5,748只中，名称约覆盖5,469只、行业约覆盖5,470只、申万二/三级分类约4,038只；其余证券保留空值并计入修复报告，不根据名称或其他股票推断分类。
- 实际修复：首轮回填名称1,269,807条、行业1,269,876条、板块981,059条；按样例补全申万一级后，又有955,301条`sector_list`更新。分钟数组未重算。
- 验证：61项单元测试通过；2025-01-02样例10只证券的名称、行业、板块及来源/日期字段90项逐一对照，差异为0。243个输出文件完成年度校验，共1,317,780个证券日、316,266,961条分钟；价格回放、量额、输出哈希和依赖校验通过。验收的`provider_parity_pass`仍为false，保留1,295,407项供应商差异及48,128项Tushare元数据缺口。

## 2026-12-04：2024复权因子源缺行修复

- 2024解析在`301580.SZ`、`20240626`处失败。历史因子文件从`20240627`开始，未用次日值推算。
- Tushare `adj_factor`按证券和交易日精确查询返回唯一记录`301580.SZ / 20240626 / 1.0`；原始响应已在本地请求缓存留存。将该行原子插入本地历史因子CSV，行数590，无重复日期。文件SHA256由`db5e69d2aa229784d762efc63981de9727cb49b195c4be7276bbfa76b00ef3f4`变为`475cc71838d61b5b448008cc9ac46bfbf6aee420c5eb1234088de293f0a44d45`；请求缓存SHA256为`d5c325fe53baf2ed2e159f6a538885df81f6668360e39b1d6f28ff66ec51c634`。
- 保留2,850只证券已提交断点；缺因子股票尚未进入完成前缀。断点签名仅迁移到当前元数据代码版本，并在报告保存迁移前后签名和迁移理由；恢复后仍执行全年的价格回放、量额与输出哈希校验。
- 验证：Tushare响应代码/日期唯一匹配，因子CSV插入后读回校验通过；2024断点续跑中。
- 继续检查同一交易日后发现12只源证券的`20240626`因子缺行、分钟源各有240条。用Tushare全市场`adj_factor(trade_date=20240626)`响应逐只唯一匹配后，仅向缺行文件插入12条实返因子；不改任何已有值。将`prepare-factors`重跑并保留3,000只证券断点续跑。上述新增因子只早于2025行情区间；2025 manifest中14只相关股票的全历史文件哈希同步刷新，并重验通过。
- 当前2024续跑已越过`600136.SH`，进度3,209/5,441只证券；仍在执行。

## 2026-12-04：解析时自动修复精确因子缺行

- 复核再次失败的`920002.BJ / 20240530`：Tushare按日全市场`adj_factor`返回5,364条，其中精确记录为`1.0`；2025历史报告也曾记录该证券的因子覆盖缺口。根因是本地历史CSV单日缺行，不能按相邻日值推算。
- 年度解析新增按交易日的Tushare全市场因子响应复用。只接受正确交易日、唯一证券代码、正因子；原子补入本地CSV，更新内存及磁盘prepared因子清单，把原始缓存登记为年度依赖并写入`adj-factor-auto-repairs.jsonl`。既有自动修复审计在断点恢复时重载为依赖。
- 若API失败、响应结构不合法或供应商无该证券当日因子，仍停止并保留断点；不会填默认值、借邻日或静默跳过。
- 验证：新增自动补入/manifest更新/审计依赖测试和无精确记录拒绝测试；执行结果待记录。

## 2026-12-03：输出契约定稿及倒序执行说明

- 原因：样例schema已升至v3，但文档仍把它标成讨论稿；字段表、旧年度性能策略、实际代码与运行步骤有互相矛盾的描述，无法据文档独立生成或验收数据。
- 将`data-contracts.md`整理为当前规范，逐项记录旧JSONL外层键、`i`全部字段与类型、`d`的11列、单位、小数上限、公式、来源及null/状态语义；明确输出文件仍为`hs_quant_base_YYYYMMDD.json`且内容是JSONL。
- 重写`runbook.md`和issue #3执行计划，记录配置路径、输入输出、复权公式、空间/超时/进程追踪、年度门槛、已有目录策略以及2025→2000逐年验收命令。同步文档索引与架构数据流/调用关系说明。
- 本次为文档一致性修正，不改变解析实现、配置值或数据。完成后须复查字段字典与`legacy_transform_record`实际生成字段、运行命令与CLI一致，再开始年度数据处理。
- 验证：56项单元测试通过；更新文档中的本地链接全部存在；样例实际`i`字段62项逐一对应契约，`d`固定11列；`git diff --check`通过。旧报告显示上一轮2025解析完成但Tushare每日指标覆盖为0且行情目录已被删除，该历史报告不作为本轮数据。

## 2026-12-03：年度构建应用明确证券排除清单

- 原因：全量inventory发现历史分钟ZIP含债券`000022.SZ`、`000043.SZ`和用户明确要求删除的`600849.SH`，而当前代码只在inventory备注排除原因、年度build仍将其作为缺因子股票，导致盘点和构建口径不一致。
- 在唯一TOML及example中记录上述三只代码及用户确认的排除原因；年度构建与盘点共用排除规则。年度manifest/验收返回原始证券数、纳入证券数、排除数和代码原因，不修改ZIP或静默丢弃成员。
- 新增年度小型集成测试：债券源成员无因子文件时仍明确列入排除，剩余有效股票照常通过全量build和validate。
- 全量inventory重新执行后，仅余2012–2018的`601313.SH`共7个证券年缺历史文件与锚点；该证券没有被排除。Tushare `adj_factor`返回合法空响应，`stock_basic` L/P/D查询均未找到该代码；2018 ZIP仍包含该名称成员，故在澄清前不能把它静默过滤或猜测为其他代码。
- 全范围磁盘估算约459.4GB，D盘可用约452.3GB且要求保留20GiB，因此全历史预算未通过。单年开始前仍有每年空间门槛；可运行预算允许的较新年份，达到保留空间后停止。
- 验证：56项单元测试通过，2025样例重新`validate`仍为`automatic_sample_pass`，26年inventory及budget报告已刷新。年度行情未因磁盘预检和601313缺口而跳过检查。

## 2026-12-03：按用户确认排除601313.SH源异常

- 证据：2012–2018 ZIP成员包含`601313.SH`，但本地无历史复权文件/锚点；受限Tushare查询`adj_factor`返回0行，证券主表`stock_basic`的L/P/D集合也均未找到代码。该代码不能通过当前来源建立可信复权价格。
- 用户确认将其标记为源数据异常并排除；在本地配置及脱敏example的`[tasks.minute_history.exclusions]`增加该代码及原因。年度manifest将记录每年实际出现的排除代码和来源成员计数，不改写ZIP。
- 更新数据契约、运行手册、执行计划及排除清单测试。当前2025构建已在运行中，启动的worker读取的是启动时配置；从下一年度worker起使用新的排除清单。
- 验证：57项测试及`git diff --check`通过；全范围inventory重跑为`inventory_ready`，26年未解决证券年缺口为0，所有排除代码和数量已写报告。budget仍因全范围空间不足标记`blocked_disk_budget`；逐年构建按独立空间门槛继续。

## 2026-12-03：年度进度初始化

- 构建启动时旧`progress.json`仍显示上轮`full_year_source_pass`，但本轮在准备日级Tushare数据。修改年度入口，在元数据请求前先写`phase=preparing_metadata`及进程/目标信息；接口请求明细仍写`metadata_progress.json`。
- 增加回归检查，确认元数据准备开始前已经重置行情进度状态。
- 验证：56项单元测试及`git diff --check`通过。当前2025 worker在代码改动前启动，已单独将其`progress.json`修正为`preparing_metadata`；后续年度进程会使用更新后的代码。

## 2026-12-03：按实测样例修正年度空间估算

- `budget`测得2025十只样例输出/源未压缩字节比为1.5718。原年度构建参数4.0会把单年输出空间估计放大到实测的2.54倍，可能在磁盘仍足够时过早阻断。
- 本地正式配置与脱敏example的`annual.output_source_multiplier`统一为2.0，约比样例比率多27%；全范围估算仍额外按`safety_multiplier=1.25`留出空间，单年构建仍保留`min_free_bytes=20GiB`硬门槛。
- 全范围budget当前估算约459.4GB，D盘可用约452.3GB；全26年仍未满足估算加保留空间的要求。逐年运行在每年独立检查通过时继续，达到硬余量后停止。
- 验证：配置解析、文档更新待本轮最终检查；2025进程使用启动时已加载的系数4.0，本次调整从后续年度生效。

## 2026-12-03：补充每日指标组的进度跟踪

- 发现全市场daily/daily_basic基础字段组和每日市值/PE TTM补充字段组分阶段取数；补充组原先不更新`metadata_progress.json`，可能在网络等待时让用户看到过期日期/无进度。
- 每个补充字段组请求前后均写当前交易日、接口、字段组、状态、完成数、总数、缓存行数和工作集，并输出日期级进度日志。增加无网络测试验证状态写入与字段合并。
- 验证：57项单元测试及`git diff --check`通过。当前正在运行的2025 worker不热加载此代码，遇到补充阶段时用其原始依赖缓存文件数及外层执行状态核查。

## 2026-12-03：年度监督时限匹配批量接口延迟

- 2025实际批量获取速度到2025-02-13为49个成功接口请求/约47分钟，逐日daily及daily_basic均约5,380行；该速度下基础字段和市值补充组可能贴近原12小时worker上限。
- 配置及example将`execution.max_runtime_seconds`改为24小时；单次接口仍有90秒超时、最多4次尝试及退避，supervisor继续硬终止worker树；8GiB内存、2,000万行、20GiB磁盘保留不变。
- 当前已经运行的2025 worker是启动时读取的12小时配置，不受修改影响；已成功的API缓存可供超时后的受监督重跑复用。后续年份使用24小时配置。
- 验证：待测试和配置一致性核查后补录。

## 2026-12-02：按Tushare接口说明批量获取日线及每日指标

- 原因：逐股请求日线/每日指标请求数过多；当前本地缓存稀疏，不能用零散命中冒充完整覆盖。用户要求这类每日指标只采用Tushare。
- 根据dataMCP `describe_apis`核实：`daily`、`daily_basic`均支持`trade_date`全市场查询，单次最多6000条，schema未声明`limit`/`offset`。修改 `minute_history/pipeline.py` 为每接口每交易日单次请求，按证券代码建当日索引后关联分钟记录。原始成功响应保存在既有Tushare依赖缓存中，不另建行情中间目录。
- `skip_tushare_enrichment=true`现在仅跳过可选增强接口，不再跳过daily/daily_basic；量比、普通/自由流通换手率及股本按Tushare字段映射写入。请求失败显式记录缺口；错日期、重复代码、身份异常、越过分页边界拒绝继续。
- 配置仅在唯一TOML及example同步新增批量接口及daily_basic字段白名单；删除未在接口schema中的分页参数；其它本地凭据保持原样，未打印或提交。
- MCP单日数据请求返回40101/DataAPI token expired；项目本地Tushare SDK按文档参数发出的单日daily_basic请求超时，也未取得真实响应。`call_api`要求gzip响应协商。模拟请求测试和配置检查通过；有效网络吞吐、逐年字段覆盖、2000年历史可用性均未验证，未覆盖正式年度输出。
- 样例入口现在与年度任务共用按trade_date批量daily/daily_basic获取，样例只对每个日期发一组全市场请求；数据响应gzip解压并设置压缩/解压后大小上限。样例网络设置单独限为配置的1次/25秒，缺失只记录状态，分钟转换继续。Tushare metrics不再被样例路径固定标记deferred。
- 2025-01-02十证券样例实测：daily与精简daily_basic各按trade_date批量返回5,369行，十只样例全部命中。daily_basic fields包括键、普通换手率、自由流通换手率、量比、流通股本；四项在十只样例中均非空。独立校验读取manifest引用的压缩批量原始响应，不进行逐股接口重查。
- 样例按性能拆成daily_basic核心6字段和市场5字段两次全市场请求。市场字段组按trade_date成功返回5,369行，十只全命中；总市值、流通市值转换为亿元写入`i.total_mv`/`i.circ_mv`，PE TTM写入`i.pe_ttm`。样例有市值/流通市值/换手率/量比等关键值时才发布。
- 年度`daily_basic`也配置为核心字段组加市场字段组两次按日批量请求；市场组服务失败仍记录字段缺口，不阻断分钟转换，但不会用其他供应商或旧的未文档分页缓存补值。
- `daily_basic_coverage`区分响应未含字段与响应含字段但值为null。万科A 000002.SZ/20250102的Tushare raw `pe_ttm`确为null，raw普通`pe`为6.9744；按截至当日已公告的归母净利润TTM计算，2023FY 12.1627bn + 2024Q3 YTD (-17.9433bn) - 2023Q3 YTD 13.6215bn = -19.4021bn。负TTM利润下PE(TTM)无正的可比市盈率，保留null；样例未请求普通`pe`，故其输出也为空，不能拿普通PE替换。
- 精简daily_basic批次仅选六个字段，约14字段的较大响应单次请求超时；全量日指标覆盖尚不能由此证明。复核后将分钟汇总与日线的差异拆成精确parity和源精度一致：十只分钟成交量均为100股步长，Tushare日量舍入到100股逐只与分钟和相等；每根分钟金额都可被float32表示，差异低于按每根float32半ULP累加并加日金额精度得出的界限。20项非零差值仍逐项保留；状态改为`automatic_sample_pass`、`supplier_parity_verified=false`、`source_precision_consistent=true`。这证明差异符合观察到的精度特征，不证明原始未量化分钟金额，也不宣称逐元相等。全量未启动。

## 2026-12-02：10证券离线样例、基础信息与紧凑数值精度

- 全年输出抽查发现旧价格精度28位且Tushare跳过时名称/行业为空；按用户要求不以这份全年输出作为验收，先给10只不同沪深证券样例。
- 样例使用唯一TOML配置的本地quant_data名称/行业快照及stock_base_info申万板块快照；`i`保留名称、行业、板块并附来源日期及`local_snapshot_not_point_in_time`状态，不把当前参考数据伪装成2025历史分类。Tushare增强仍不联网，缺失字段标`deferred_performance`。
- 全面收紧数量精度：价格类4位、金额万元6位、调整比率16位，成交量手18位、百分比4位。年/样例验收器校验量化后价格与源的独立回放舍入上界，金额用0.0051元预算。
- 样例实际输出 `quant_data/2025-sample/hs_quant_base_20250102.json`：10条证券JSONL、2,400条分钟记录、239,721字节；10只股票的名称和行业均有值。分钟价格最多4位、金额最多6位、比率最多16位；`validate`为`automatic_sample_pass`，价格回放、成交量精确及金额舍入预算通过，供应商一致性未验证。
- Tushare衍生字段均明确延后；基础名称/行业/板块使用本地快照，记录来源和日期并标非PIT，不能视为2025当日有效行业。
- 发现先前排查因子缺口时误加2,938行到277个复权因子CSV。用相同基线和306个快照重建对照后已恢复：5,897个CSV字节哈希一致，其他277个文件只含额外日期行且共同行值一致，已恢复到重建原件；全目录6,174个文件行数/首末日期与原始manifest相符，候选临时目录已清理。
- 运行 `python -m unittest discover -s tests -q`：48项通过；`git diff --check`通过。仅创建/刷新`quant_data/2025-sample`，未覆盖旧`quant_data/2025`目录。

## 2026-12-01：记录速度证据并延后非基础网络特征

最终策略追加：第一轮延后6组后37→49只耗542秒，约45秒/只仍不可接受，daily/daily_basic也加入cache-only并强制年度依赖offline。估值/量比/股本/换手等无缓存标延后/未知，价格/原始量额及因子不变；后续独立补全。全缓存重启112秒达到64只/3,692,640分钟，未宣称全年完成。前文“保留基础指标联网”为过程记录，以最终策略为准。

- 用户要求关注速度并在GitHub仓库解释本轮不加字段的原因。对同一worker快照34只/132秒→35只/433秒，新增1只耗301秒；缓存开头平均速度误导，不能继续以热缓存吞吐外推。
- 唯一TOML新增cache_only_apis：资金流、融资融券、大宗、涨跌停、历史名称和行业仅复用完全匹配成功缓存，没有缓存明确记deferred_performance，不主动联网；daily/daily_basic保留单股全年获取，失败继续记缺失。禁止误说“全部网络已经移除”或“这些特征没有研究价值”。
- 新增plans/issue-3-2025-performance-and-deferred-features.md列字段、取舍原因、实际状态、后续离线补充边界与测速方法；更新索引/契约/手册。44项测试通过，包括禁止网络的延后状态测试。
- 核实旧worker34260归属后终止树使配置生效，旧staging保留；重新启动，37只/2,118,000分钟快照，仅证明缓存重建与解析推进，未认证未缓存段提速或全年完成。
## 2026-12-01：全部Tushare缺口落文档而不阻断行情

- 用户明确授权daily/daily_basic/行业及其他外部特征失败不阻断；扩展nonblocking_apis，异常供应商数据按不可用记录，不放入输出计算。源ZIP、因子、价格/量额精度和磁盘/进程上限保持严格。
- 每日i.tushare_status区分失败、无记录、歧义、可用；生成report_dir/YYYY/tushare_metadata_gaps.csv（代码/日期/接口字段/状态）及按股票完成动态刷新tushare-missing-data.md，涵盖空值与daily_basic未返回字段；原始请求失败另留metadata_failures证据。未知不是0，不推算涨跌停。
- 交易日历请求失败明确留证，仅以来源年份日期域承接源实际时间戳，标calendar_verified=false；不把日历域视为实际交易日清单。
- 已停止旧归属进程以使新代码生效；旧staging清理被自动审批拒绝，保留.2025.staging-24220，本次使用新PID staging，不绕过拒绝。42以前新增回归同步修改为非阻断策略，全套43项通过；实际进度仍以运行报告为准，不宣称全年完成。
## 2026-12-01：可选日特征服务失败不再阻断行情

- 用户明确涨跌停缺失可接受；不按固定10%猜测，规则涉及交易日、市场板块、历史ST及上市初期限制，本次不推算。
- 配置nonblocking_apis加入stk_limit/moneyflow/margin_detail/block_trade，namechange沿用。新增ApiUnavailable仅表示有界请求后的传输/服务失败，与日期/身份/截断完整性错误分离，后者仍抛错；daily/daily_basic和因子/源量价仍严格处理。
- 可选接口失败保留单独报告证据和依赖哈希，i.features状态request_failed、values空；不冒充no_matching_records或0，build不再因这些明确允许的缺失中断。
- 43项测试通过，新增stk_limit失败状态穿透到输出与单日触限不能豁免回归。重启前核实无旧年度进程；成功依赖缓存复用，因旧失败stage已清理而从首只重建，不宣称断点续写。
## 2026-12-01：历史名称503非阻塞修复

- 复现000016.SZ namechange指定字段和默认字段均503，不能靠换fields解决。新增annual.nonblocking_apis=[namechange]，代码仅允许该非核心接口使用此策略；其他核心接口仍抛错。
- 有界重试失败写report_dir/YYYY/metadata_failures/代码.namechange.json，并纳入依赖哈希，不写成功缓存。输出historical_name_status=request_failed，名称保留未知，不填当前名称或把失败当无更名。
- 42项测试通过，新增失败证据/成功缓存隔离及daily不能通过配置豁免回归。已核实旧进程退出，重启2025任务复用已有依赖；此前失败清理stage，因此需从头重建行情，不能宣称断点续写。
## 2026-12-01：按证券全年取数并立即解析

- 真实测试推翻未提交的按月方案：2025年1月moneyflow恰好返回6000条，仅覆盖两日；不能宣称整月完整。逗号多代码daily/daily_basic返回空、moneyflow返回两代码486行，不能把接口之间当作相同参数实现。
- 替换AnnualMetadata全市场等待模式：只准备日历，逐股加载全年6组日指标及名称/行业，随后立即解析该股。API并发2，内存仅当前股票；请求路径不再使用清单未声明的limit/offset。
- 配置移除page_size/fallback_page_size/max_pages_per_query，增加逐接口response_limits与max_partitions_per_query。返回触限递归二分实际日期；单日触限、无日期可拆、过滤被忽略、重复日键则拒绝，不把截断结果当完整。
- 测试覆盖日期二分、触限失败、精确股票/日期过滤、无limit/offset、请求错误不当空数据；全套41项通过。实际已启动2025 worker，metadata_progress单独记录响应进度，不以缓存条数冒充行情进度。未宣称全年完成。
- 真实执行：首只000001全年243日/58,320分钟已通过源算术核验；第二只名称接口503触发有界停止后复用成功缓存重试。重启后已完成000001、000002、000004共729证券日/174,960分钟；000004缺1日daily/daily_basic明确计数，源行情未删除。请求最多4次、间隔1秒和有限3秒递增退避，进程硬上限12小时；截至记录时仍运行，不能据暂存文件宣称全年成功。
- 本次没有将东方财富字段冒充Tushare daily_basic，也未删除先前依赖缓存；现有参考来源字段不能等同量比/自由流通股本等全部指标。全年源量价与外部供应商差异继续分别报告。

## 2026-12-01：SDK端点与新凭据复核

- 使用用户提供的凭据和`http://tl.kaixin8.top/tushare/sdk`做有界测试；单股指定日成功约1.6秒，单股2025全年243行成功约17.8秒。
- 全市场按交易日请求超时，确认此前“按243个交易日×接口”是错误的任务组织方式，而不是Key失效。正式分钟解析不再等待全市场Tushare元数据；优先复用D:\tool\dataset已有历史每日指标，Tushare资金流/融资融券等另行按证券区间归档。
- 本地报告`reports/minute_history/sdk_endpoint_verification.json`只记录状态/耗时/行数，不含Token；未启动新的全年任务。
## 2026-12-01：核验用户提供的dataMCP接口清单

- 只读MCP握手及工具发现成功，取到实时接口描述；未修改全局MCP配置，未提交或打印Token。
- 发现call_api需gzip请求头；修正后daily/daily_basic/moneyflow均报40101 Token过期，无实际数据查询性能结论。
- 按清单记录接口分别6000/1000/7800等返回上限，以及params.fields数组格式；未声明limit/offset，禁止凭旧SDK网关行为推断MCP通用分页。按月切分不足以证明完整，当前未提交月度采集修改未通过真实全量验收。
- 更新接口评估，原始描述和鉴权结果仅本地报告保存；无新采集任务或残留诊断进程。凭据失效须有效Token后才能验证此服务的数据通路；接口清单仍可离线作为契约依据。

## 2026-12-01：实现并启动2025年度处理

- 原因：此前只完成样例，年度入口始终占位，无法满足用户要求正式跑全年。现在同一minute_history/pipeline.py内实现AnnualMetadata、prepare_year、build_year、verify_annual_day、validate_year，未新增业务脚本。
- 依赖：配置annual_cache_dir指向dataset/source_data/tushare/minute_history_dependencies；按243个2025交易日批量请求6种日接口并分页名称/行业，不逐证券日发数百万请求。4并发、100页/查询、2000万行、8GiB内存/12小时上限；实际接口大响应超时后用字段白名单压缩请求，成功缓存可复用，错误不当空数据。
- 发布：原始5,748只股票逐只ZIP流式读取至CRC，精确日因子，沿已指定daily/latest比值。每个序列化记录先独立价格/回放/量额检查，年度逐文件读回哈希/行数/顺序与源依赖哈希，再原子发布；不在结果目录放元数据报告，不全量解压/复制行情。
- 特征缺失：缺daily/basic保留行情但标未知并计数，不填当前值/0。发现供应商同页大宗完全重复记录，保留原依赖，对应i特征标ambiguous_duplicate_records且不汇总；重复分页仍拒绝。日线供应商差异按显式report_source_preserved写全量CSV，不修改原始分钟值；full_year_source_pass和provider_parity_pass分开，不能伪报全部源一致。
- 操作：用户已明确批准正式2025全年，批准项在同一TOML本地和example结构一致；--supervise记录PID/命令/启动与结束/退出码，硬超时终止归属进程树；普通错误清理自己stage，已有产物拒绝覆盖。
- 验证：41项测试通过，新增分页重复/过滤、年度两日原子发布/哈希篡改/缺指标、独立价格篡改检查及一次小页回退上限。实跑先发现大宗重复行和接口偶发大页超时，前者改标歧义不汇总，后者增加5000→1000的单次查询重建，已有成功缓存复用；旧失败进程已退出后才重启。
- 2025全年任务已实际启动，查询进度21/1461时核实worker PID27540、working_set约207MB，仍在元数据准备阶段。尚无全年完成报告，不以代码或缓存存在当作解析完成。真实进度与资源由report_dir/2025/progress.json、execution.json和stdout/stderr记录；manifest保留运行时pipeline源码哈希与无凭据task配置哈希。
- 待真实全年检验：源包络/日期异常、全市场指标缺失、供应商差异和处理耗时；后续发现需修复并补测试，不能跳过错误股票。完整Tushare归档/技术指标合成仍为后续任务。

## 2026-12-01：恢复用户指定两步因子流程

- 用户明确要求沿用原get_code_latest_adj_factor_json→parse_source_data流程；此前从固定日截面缺代码推断缺复权依赖不准确，旧脚本另有历史末条回退。
- 增加prepare-factors命令：快照优先、同代码历史末条回退（不跨越配置截止日），输入冲突/重复/非法因子拒绝；最新映射旁存manifest记录日期、来源、哈希。解析验证准备结果与源历史哈希。
- latest_factor_file进入唯一TOML本地/example；实际输出使用用户指定source_data/source_data/latest_adj_factor.json。非标准股票代码历史文件单列清单，未排除任何2025源股票。
- 价格路径删除action_transform，改用daily_adj/latest_adj，offset=0；不生成大体积每日比值中间文件。验收器独立按比值重算。输出保留实际最新因子日期、来源和统一截止日，不伪造退市股票截止日记录。
- 实测：准备6,173代码，587代码历史末条回退；2025原始5,748只均有历史和映射，缺口0。5日离线重建、价格公式/反算及原始量额守恒通过；原10项供应商量额差异未消失。
- 明确口径迁移：000001.SZ/20250102收盘10.223（旧现金平移）→约10.280659（新因子比值）。旧截图认证不再适用，新报告factor_ratio_migration.json保留差异。更新数据契约/架构/手册/计划及README；年度入口仍未完成，本次不能报告全年已经运行。

## 2026-12-01：全部输出小数位上限

- 修改pipeline.py数值输出：补齐股本4位、价格/VWAP/因子/复权参数28位、手数18位，原百分比/估值/市值4位、金额万元8位；共8类上限统一到唯一TOML，本地与example同步。训练分组复用同一精度键，修复之前amount与amount_wan键不一致。
- 使用ROUND_HALF_UP限制小数位，JSON去尾零、负零和科学计数法；最终递归检查未知数值是否超全局上限，float/非有限值拒绝。价格和复权参数舍入后再反算，超raw_price_tolerance拒绝发布；源分钟成交量测试证明不能盲目设成4位手数。
- 新增循环小数价格/因子、VWAP、股本、尾零/负零和低精度配置阻止回放回归；37项测试通过。禁止网络重建5日，检查9,948个小数数值，分钟数值与前版完全一致，独立价格反算通过。
- 报告：report_dir/decimal_precision_verification.json。原10项供应商量额差异仍为阻塞。本次未启动年度或Tushare全量归档；样例进程已退出。

## 2026-12-01：每日结果与全量归档分离

- 原因：历史分红、事件列表及缓存索引逐日重复，占空间且不能直接作为训练输入。
- 修改minute_history/pipeline.py：每日数值白名单只接纳moneyflow、margin_detail、stk_limit及block_trade汇总；不再请求全历史事件/财务作为每日特征。未知字段不自动纳入；大宗完全重复行、代码/日期不符及单值多行拒绝；净资金流允许负值。
- 配置：本地与example移除training_event_apis/event_date_fields，缩小training_daily_apis；金额/市值精度复用唯一TOML。没有移动、复制或删除已有依赖；本次不实施全量Tushare归档。
- 契约：外层i/d/code/name、分钟11列、schema_version=3维持；i.features_schema_version=2，分组仅status/values/units，错误可附reason，不重复历史rows/缓存引用/技术候选。公告特征、龙虎榜聚合和技术指标待专项认证再加入。
- 更新数据契约、运行手册、接口评估、执行计划、架构与CHANGELOG。后续独立归档优先复用dataset中已验证来源，不以供应商名称相同替代字段口径检查。
- 实测：36项测试通过；000001.SZ五日样本禁止网络重建，合计442,940→131,790字节（减少70.25%），全部分钟数组及原有其他i值逐项一致。独立价格转换/回放与量额守恒通过；原10项供应商量额差异未解决，仍blocked_source_differences。
- 复核报告：report_dir/compact_daily_features_verification.json；不重复保存旧行情。年度全量及全量归档均未启动。

## 2026-12-01：深度学习候选特征与离线依赖

- 核对daily_basic18字段，15项非键/非重复收盘指标均映射，缺失/漏映射显式记录；PE/PB/量比等已存在，不重复塞原始副本。
- 增加配置驱动的7个日级接口、13个事件/财务接口采集。i.features按接口分组，日终/公告时间、单位、缺失/失败、training_ready与未认证限制明确；技术只注入供应商bfq指标，不混同本项目qfq。
- 对分红/增减持过滤未来公告，财务有f_ann_date取与ann_date较晚者；严格修订PIT仍未认证。未规范大数值/时间的字段完整留缓存，不以“尽量多”掩盖不可训练语义。
- 样本依赖61个文件，禁止网络请求时可重建5日并独立验算；本地缓存125个响应约209KB（此为本次采集时点统计，非全历史）。未批量采集26年，未认证分页与年度训练数据。
- 34项测试通过，新增未来事件过滤、融资单位及请求失败非空数据回归；5日价格正反变换/量额守恒通过，10项供应商源量额差异仍未解决。未改main，未放行年度全量。

## 2026-12-01：清空输出后重跑样本与Tushare实测

- 按用户要求在清空后新建5个日期样本（000001.SZ），沿用hs_quant_base_日期.json，每行JSONL，1,200分钟，无额外行情副本。
- 金额改万元（8位）、市值亿元（4位）、百分数含分钟换手率4位、估值倍数4位；复权价及回放参数保留精度。配置output_precision管理，schema3明确单位改变。
- 删除xt_bk、daily_close、industry_level1及冗余行业层级字段；行业名称银行，sector_list提供有效日期依据的申万二三级归属。当前概念/地域历史成分未认证，未伪造补齐。
- 首次行业历史接口503导致样本失败并清理staging，有限重试后Y返回一条/N为空，未用错误响应当无行业。全部5日已重生成并独立验证。
- 38不同接口54组探测，44组非空、9组空、1组503；36接口有非空样本，约1,010个不同接口字段，非全部可交易特征。新增用途/历史覆盖/PIT限制文档，原始响应仅本地缓存。
- 32项测试通过；价格转换/反算和量额单位还原守恒通过；供应商日线原有10项量额差异仍为阻塞，未放行年度。Tushare能使用，但未完成全历史特征获取或财务PIT认证。

## 2026-12-01：数据契约讨论稿落盘

- 将聊天讨论的文件布局、11列数组、股/手和元/万元/亿元、百分比精度、换手率、行业/板块历史语义、去重、缺失与负值规则统一写入data-contracts.md。
- 当时标明待最终确认并拟升级schema3；该讨论稿已由2026-12-03定稿契约取代。保留此条仅作变更历史，不作为当前字段规范。
- 明确独立源值核对、舍入误差预算及市场源差异不能强行对齐。落盘不代表全量放行；本次不再生成样本。
- 本次仅提交文档；已有未提交代码/测试/配置修改保持原样，待契约确认后统一验收。

## 2026-12-01：按真实旧样本修正语义与扩展样本

- 读取用户实际600051样本：顶层纯代码、i/d/code/name，11列分钟中成交量为手、金额为元、最后为分钟换手率。此前仅比对旧脚本，错误地使用带交易所顶层键、股和固定0；本次纠正。
- 逐交易日写hs_quant_base_日期.json，内容JSONL，同日股票写同文件。旧minutes.jsonl只在哈希所有权核实后由refresh迁移删除，报告另存，无重复行情。
- 当前5日为000001.SZ的20250102/20250611/20250612/20251014/20251015，共1,200分钟；量额按手转股回验源，分钟换手率对同日流通股本核验，源时间保持09:31起240条，不伪造09:30。
- 名称按历史namechange有效期，历史行业/板块未获取不填最新；移除265字段全空占位，保留用户样本原字段及必要复权/日级来源字段。
- 其他股票因后续异常因子日期与已支持行为不匹配未加入，未绕过核验。源与daily仍10项量额差异，价格转换/回放及源量额守恒通过，不声明整体验收。
- 增加真实样本成交量单位/金额/分钟换手率/纯代码键回归。提交前运行全项目测试、5文件全量独立校验及配置、文档链接检查。
- 实际执行31项测试通过，5个日文件共1,200分钟独立校验通过转换/回放/量额单位/分钟换手率；历史名称按有效日期核对为平安银行，所有输出文件命名与日期匹配。与daily的10项源量额差异仍返回阻塞，不伪报市场事实完全一致。任务进程均已退出。

## 2026-12-01：截图复核与旧格式修正

- 用户指出000001.SZ/20250102价格与客户端不同；此前仅验算因子比值自洽，未证明客户端同口径，判断失误。
- 已核实四次已实施税前现金分红0.362/0.236/0.36/0.249元，按时序现金扣减合计1.207；开高低收10.523/10.563/10.183/10.223，按分显示10.52/10.56/10.18/10.22，涨幅-2.57%、振幅3.62%，与截图一致。
- 改存仿射weight/offset，原价回放(raw=(adjusted-offset)/weight)。因子仅来源记录与事件日期交叉检查，未支持/缺失的行为拒绝，不能把纯乘法改称客户端口径。
- 样本收敛用户指定日；恢复{code:{i,d,code,name}}与旧11列分钟顺序，保留旧i字段，未可靠实现的特征为null/不可用，不伪造完整特征。name无历史来源仍为空。
- 结果目录只保留minutes.jsonl，原manifest/验收与CSV对照移至配置报告目录，无重复行情副本。
- 修复后仍有源量额与daily差1股/5.375元，未宣称整体通过；配股/缩股及其他证券异常因子仍待验证，未启动全量。
- 30项测试通过，增加截图价格/涨幅/振幅、现金事件累计和未支持事件阻止回归；独立样本验收价格/回放/量额守恒通过，源差异保持非零状态。未改main。

关联：[issue #3](https://github.com/52Pig/quant_etl/issues/3)

## 2026-12-01：建立执行计划

- 原因：分钟数据任务需要符合项目目录约束、可逐步执行的方案及明确验收门槛。
- 新增 [执行计划](../tasks/data_source/minute_history/plans/issue-3-build-minute-history.md)，记录输入输出、精度、量额口径、Tushare接口及字段盘点、时点关联、磁盘/进程控制和年度倒序执行。
- 2025样本自动验收与用户人工确认前，不启动年度全量。命令明确标记为待实现，不假称接口已有。
- 只修改任务文档、索引与 CHANGELOG；未修改处理代码、正式配置或市场数据，未开始全量解析。
- 校验：文档链接与围栏、Git差异格式；issue关联与后续实现以本分支提交追踪。

## 2026-12-01：实现预检、接口探测及2025样本

- 新增 minute_history/pipeline.py 和CLI注册，唯一TOML增加任务参数、接口探测及样本名单，共享服务地址仅配置，远端留空。
- 26年归档已按倒序盘点并记录哈希；2025有5,748成员、299只缺同代码锚点。26年合计5,738个证券年存在因子/锚点缺口，不等于5,738只不同证券。
- 20组Tushare探测经有界503重试后18组有样本、2组合法空响应；610个字段观测已生成清单。响应缓存仅留本地，覆盖/单位/PIT尚未全历史认证，不宣称“所有特征获取完成”。
- 2025样本含000001.SZ的正常日和20250612/20251015因子变更前后、600000.SH正常日、920002.BJ代码可匹配日，共7证券日/1,680分钟。
- 样本原始量额逐条守恒、40位Decimal复权及反算检查通过；与daily日线OHLC一致，但13项量额对照差异未验收，自动状态为blocked_source_differences。
- 量额精度诊断：1,680分钟量均为100股整数倍、额均可精确表示为float32，支持源格式精度损失的假设但不能擅自认定准确/豁免。独立stk_mins有数据，时间桶/价格基准不同，不能直接套用作等口径验收。
- 首次北交所样本选择20250102缺精确因子，失败且清理staging；未猜测映射，改选20251009。此缺口仍记为年度阻塞，未隐藏。
- 新增合成回归测试，28项全项目测试通过（原18+本任务10），涵盖JSON数值精度、原始量额、0量VWAP、源乱序/重复/非法包络、离线、缺因子清理、样本独立验收/篡改及人工门槛。
- 年度构建/特征批量/PIT完整性/容量认证未完成。build/run拒绝执行，不因占位入口而宣称实现完成。正式全量未启动、main未修改。
- 追加实际容量估算：样本JSONL 339,579字节、对应源行108,166字节，按3.1394倍及1.25安全系数外推全26年约917.6GB，D盘剩余约412GB，budget返回blocked_disk_budget；2025单年估计约74.4GB。不能自动降低精度/删源或将未压缩JSONL改成其他交付来掩盖不足。
- 缺口为561个不同证券、5,738证券年；抽查000004.SZ和000040.SZ的Tushare固定日因子无返回而退市主数据有返回，不能从API凭空取得该日因子。缓存了探测证据，不自动采用最后历史因子。
- 基础资料补充复核发现北交所ZIP仍使用旧代码。通过Tushare `bse_mapping(o_code=旧代码)`映射到`920xxx.BJ`后，`index_member_all`可返回有效期匹配的申万分类。`bak_basic`仅从2023-05-18起提供数据，之前使用历史申万成分。`stock_basic.industry`和以`con_code`查询的THS/DC/TDX成员作为缺失字段的有来源回退；已有非空行业层级保持不变。
- Windows在更新年度manifest时曾短暂锁住原子替换目标。`save`现在最多重试5次并逐次退避，超过上限仍失败并保留可续跑检查点；新增瞬时`PermissionError`回归测试。
- 2022运行暴露出历史停牌占位日：源分钟文件整日每条记录的成交量和成交额均为0，该代码当天无Tushare日线和复权因子。解析器现仍完整读取、校验并消费这些原始行及ZIP CRC，但不输出虚假的无交易日记录，因此不要求该日因子；有成交日中单条零量分钟仍完整保留。新增停牌日回归测试，并允许该解析策略版本沿用已核验的年度证券断点。
- 2021运行抽查000803.SZ/20210107：源15:00行close=14.43而该行OHLC区间为14.46，成交量/额为0；Tushare daily收盘价和stk_mins 15:00收盘均确认14.43。读取器仅对15:00零量额尾盘收盘行放宽close包络，保留源值；新增该时点可接受、14:59仍拒绝的边界测试。
- 年度续跑迁移现在同时验证稳定核心签名（程序、配置、源ZIP、锚点复权映射、样本验收及交易日期）和逐证券因子哈希。已明确批准的解析规则迁移可以容忍成功供应商缓存响应哈希变化，但不能容忍核心输入或已提交因子变化。
- 更新了基础资料字段契约及修复流程，增加北交所映射、`bak_basic`起始日期、股票行业回退和THS板块成员参数测试。2024先用映射逻辑续跑并严格验收，之后再处理2023。
- 当前样本最大原价反算绝对误差约7.0144e-39，低于配置1e-24；新增daily_comparison.csv供人工核查所有42项日线量价对照，其中13项量额差异未通过。
# 2026-12-05 代理故障与年度续跑

- 第三方代理的历史资料接口间歇返回 `upstream_pool_exhausted`。耗尽有限重试后暂缓该接口的网络请求，复用有效缓存并记录缺口。
- 基础资料阶段按日文件和行内检查点续跑。行情已校验的暂存结果从补资料阶段继续，年度发布仍校验名称、行业和分类列表。
- 修复申万成分记录用作名称来源时缺少生效日的问题。全项目 75 项测试通过，年度实跑验收单独记录。

## 2026-12-06 历史行业缺项补采

- Tushare 历史行业缺项时读取同一交易日的 BaoStock 快照。校验源更新日期，保留来源和快照哈希。板块列表中的 BaoStock 条目只表示证监会行业分类。
- 年末基础资料预取回读核对显示，128 条缺项已补 74 条。2006–2022 年的年末记录齐全，2000–2005 年仍缺 54 条，涉及 10 只证券。实测这六个年末交易日的 BaoStock 行业请求均返回空结果，缺项继续列在年度清单。
- 年末快照只用于对应快照日。分钟解析逐交易日查询历史资料，年末预取计数不代表盘中可用性或全年逐日覆盖。全项目 86 项测试通过。


## Point-in-time basic metadata repair

Join by trading date and full security code against hash-verified legacy outputs. Preserve minute bytes. Retain source and reference date and list retrospective fields in `i.reference_only_fields`. Report missing counts and percentages.

### Previous-session minute turnover

Calculate column 10 from minute volume and the immediately preceding trading session's Tushare float share. Record cache provenance, preserve columns 0?9 and report estimated and missing rows. The reference does not establish the provider's historical revision history.

### Daily indicator backfill

Reuse exact-date full daily_basic cache pages and fetch missing date batches. Preserve existing non-null values and minute bytes. Persist per-field null counts and source hashes.

### Historical PIT industry repair

The PIT resolver now reads dated SW memberships before returning historical names. Interrupted annual staging can be repaired from the accepted per-year metadata prefetch cache before exact-prefix resume.

### Industry publication-date qualification

The SW membership effective date is not treated as proof of its public announcement date. Historical industry and sector values remain populated for reference, while `reference_only_fields` and `point_in_time_reference_withheld` prevent treating them as verified intraday inputs.

The annual metadata prefetch fallback now supplies a reference date for cached names and preserves names without verified announcement dates as display-only values. This also avoids a missing-`name_date` failure when resuming older annual builds.

The 2014 PIT resume adds exact-source-value exceptions for `000562.SZ` at `2014-08-18 11:30:00` and `2014-09-03 11:30:00`, where the source close is 0.01 below the reported low. A full 2014 ZIP scan found only these two envelope anomalies. Other values at either key continue to fail validation.

## 2026-12-09??? 2013 PIT ????

- ???? 2013 ??? ZIP ???? 27 ? OHLC ??????? 000522.SZ?000527.SZ?000562.SZ ? 11:30 ???????? example ?????????????????????????????????????????????????
- ?? 000522.SZ ?????????????????2013 ??????????????????????


## 2026-12-09 ? PIT minute archive preflight for 2012?2000

The 2012 build stopped at the 11:30 bar for 000522.SZ on June 1. A full archive scan identified 47 close-only envelope anomalies at 11:30 across 000522.SZ, 000527.SZ and 000562.SZ. The job verifies the affected CSV members with the existing parser, matches exceptions on all six source values and resumes at the 110-security checkpoint. The same preflight runs ahead of each remaining year. Other envelope failures require separate diagnosis. The 105-test suite passed.


2009?2000 PIT preflight verified 285 exact source OHLC exceptions against the minute ZIP members. For 103 listed security-days, all 240 price/volume/amount rows were empty and the cached Tushare daily response contained no matching security. The parser skips only configured full blank days, rejects mixed or incomplete days, and never synthesizes prices. All 105 existing tests passed before the queue resumed.

## 2026-12-10 PIT historical factor and source amount repairs

- The 2000, 2003, and 2004 builds stopped at `600018.SH` because its canonical factor CSV began on 2006-10-26. The local `T00018.SH.csv` legacy factor file covers 2000-07-19 through 2006-10-19. Its 1,506 exact daily rows were mapped to `600018.SH` in the local historical factor CSV. All 1,074 source trading dates in 2000-2004 match an exact factor row. No interpolation or default factor was used.
- Preserved the original 4,884 factor rows from 2006-10-26 onward. The earliest factor in both the original and extended series is `1.0`, so the price weights for already-built 2006-2025 source dates remain unchanged. Refreshed only the `600018.SH` factor hash in those 20 annual manifests. The external repair audit is recorded at the PIT report root as factor-source-repairs.jsonl.
- A full 2003 ZIP scan found exactly three negative amount rows. Each row's daily volume exactly matches cached Tushare `daily`; aggregated minute amount differs by 1 CNY. Added exact six-value source exceptions to local and example TOML and regression coverage. Any changed value remains rejected.
- A full minute-volume scan of 2000-2004 found hundreds of thousands of decimal representations with binary floating-point tails, with a maximum observed deviation of `0.00000001` share from an integer. Since traded share volume is integral, the parser now rounds to the nearest share only within configurable `source_volume_integer_tolerance = 1e-8`; larger fractional values are not normalized. Each annual manifest records the corrected-row count and maximum adjustment.
- Preserved the 2000 checkpoint's 450 committed securities and recorded a narrow signature migration because the parser/config update is limited to exact 2004 source exceptions outside that prefix. Resumed 2000, 2003, and 2004; started independent 2001 and 2002 builds. No accepted output directory was overwritten.
- The full 2001 source scan found 18 factor gaps across seven securities, all on 2001-01-02, 2001-09-24, or 2001-10-08. Each source day has one nonzero 09:31 row and 239 zero placeholders. Cached Tushare `daily` and market-wide `adj_factor` responses have no exact rows for these codes. Exact local factor values immediately before and after every gap are equal. Added the 18 locally derived piecewise-constant values, updated prepared and published factor hashes, and recorded every response-cache hash and bracket in `factor-source-repairs.jsonl`. These are explicitly identified as local derivations rather than direct Tushare rows.
- 2000, 2001, 2002, 2003 and 2004 completed with `full_year_source_pass`. Existing 2005-2013 accepted outputs were checked and remain present. Across 2000-2013, each yearly acceptance report is present and successful.
- Annual manifests for 2000-2004 record the complete count of source volume floating-point tails normalized across committed prefixes and newly parsed suffixes. A sample audit across 2005, 2006, 2010, 2013, 2017, 2020 and 2025 found no non-cent lot volume values in the first trading-day file checked for each year.

## 推理目录历史文件迁移

- 2026 年旧文件回刷复用 Hermes 的 TDX MAC 分钟行情入口。使用同日因子和首个历史因子重算价格，在线源缺数据时对旧 QFQ 记录按配置锚点重基并记录来源。前一交易日股本用于计算分钟换手，逐日验证后发布。7 月 22 日样例含 5,530 只证券，其中 2,329 只使用旧行情重基。

- `inference-history` 将已验收的历史 PIT 日文件转换为例行推理的 schema 2。逐日核对源文件 SHA-256、证券数和输出读回哈希。旧文件独有的无成交证券以空分钟列表保留。出现有成交但历史源缺少该证券时，保留原日文件并报告失败。
- 本地已迁移 2024 年 164 个、2025 年 243 个日文件。原有 24 个新版日文件跳过。2026 年 202 个旧日文件缺可直接验收的分钟输入，保留待回刷。

## 2026-12-11 PIT 分钟价格跳变审计

- 后续因子修复、重刷验收和回测使用规则见 [Issue #6 执行计划](../tasks/data_source/minute_history/plans/issue-6-fix-pit-bse-factor-mapping.md)。

- 对 2000–2025 年 6,301 个 PIT 日文件完成只读扫描，覆盖 16,280,482 条证券日记录。结构错误计数均为 0；显著跳变计数和机器报告位置见 [价格跳变审计](../tasks/data_source/minute_history/price-jump-audit-20261211.md)。
- 根因核对发现北交所旧代码本地因子与映射后的 920 新代码因子不一致，已确认会把少数 PIT 价格错误放大。该问题本次只记录，尚未修复或重刷，受影响价格不能按已验收处理。
- 核对解析代码并更新数据契约：PIT 价格按当日因子除以首个历史因子计算，是后复权式累积口径；非 PIT 路径仍是最新因子锚定的前复权口径。量和额不复权。该说明不等于已验证与第三方平台完全一致。
- 本轮仅更新文档，没有改动解析代码或输出数据。审计报告为本地运行产物，没有提交到仓库。
