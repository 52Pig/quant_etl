# 历史分钟数据运行手册

## 配置与执行

先按README安装requirements。所有路径、截止日、超时、分页、并发及精度统一在本地config/quant_etl.toml；credentials仅本地保留，远端example不含凭据。按用户授权，当前本地配置批准2025运行；示例配置的批准字段不代表任意运行者已完成验收。

在项目根目录执行，每步检查真实退出码：

```powershell
.\.venv\Scripts\python.exe -m modules minute-history prepare-factors --config config\quant_etl.toml
.\.venv\Scripts\python.exe -u -m modules minute-history sample --year 2025 --refresh-sample --config config\quant_etl.toml
.\.venv\Scripts\python.exe -u -m modules minute-history validate --year 2025 --config config\quant_etl.toml
.\.venv\Scripts\python.exe -u -m modules minute-history build --year 2025 --config config\quant_etl.toml --supervise
.\.venv\Scripts\python.exe -m modules minute-history validate-year --year 2025 --config config\quant_etl.toml
```

当前样例配置包含10只不同沪深证券和一个交易日；文件仍按 `hs_quant_base_YYYYMMDD.json` 命名、每行一个旧格式证券对象。样例不联网取Tushare，`i`里的名称/行业来自配置指定的本地quant_data参考快照，申万板块来自本地stock_base_info；字段附来源日期并标记非PIT，仅供行情结构和数值抽查，不能当作2025当日历史分类。分钟价格最多4位、金额万元最多6位、调整比率最多16位，舍入回放按配置精度的误差上界校验。

prepare-factors先生成latest_factor_file及来源manifest：快照优先，缺代码采用同代码截止日以前的历史末条，记录真实日期/来源。build直接批量准备指标并解析，已经不是占位入口。prepare-year可单独预取同一缓存；不必先运行，build自动复用成功缓存。

## 年度数据流与资源

1. 验证最新映射、全部源股票因子文件、样例算术证据和磁盘预算。2025 ZIP含5,748只股票，不依据Tushare当前股票名单过滤历史股票。
2. 从trade_cal取得年度日历。每只股票一次请求全年daily/daily_basic/moneyflow/margin_detail/block_trade/stk_limit，并获取该股历史名称/行业；取得该股票的必要数据后立即解析该股全年，不等待全市场元数据。最多2个API请求并行；日指标已在内存按日期索引，不按每个证券日重复请求。
3. annual_cache_dir保存必要原始响应（dataset/source_data/tushare/minute_history_dependencies），不放每日行情中，也不复制造成第二份中间数据。样例原有cache_dir仍可复用原样例，不移动或删除用户缓存。
4. 参数以dataMCP清单为准，不再传未声明的limit/offset。不允许全市场整月被单次6000条截断；每股年度响应达到对应接口上限时，递归二分真实日期区间，单日仍触限或超过max_partitions_per_query则失败。返回代码/日期必须匹配，单值接口重复日期拒绝；大宗完全重复记录保留原始响应，但每日标ambiguous_duplicate_records且不汇总。
5. 单worker按股票读取ZIP至EOF，验证CRC/排序/年份/包络，按日精确关联因子，计算daily_adj/latest_adj乘价格；原始量额不复权。缺daily/basic明确记录，估值/股本/前收和换手率无依据时不填0或套当前值。
6. 每个序列化记录独立按原始行重算OHLC、复权比值、反算原价和源量额守恒，成功后才写同日文件；文件句柄使用LRU上限，不全量解压。
7. 整年仅在output_root/.YYYY.staging-PID写一份临时结果；逐文件读回哈希、顺序、行数并验证输入/依赖哈希，通过后原子发布output_root/YYYY。已有年份拒绝覆盖；失败只清理归属本次进程的stage，保留成功API缓存便于重新运行。
8. supervisor记录worker PID、命令、起始时间和硬超时；超时/取消终止归属进程树。日志和progress更新用于判断真实进度，不把文件存在当作成功。

annual.api_workers默认2、max_partitions_per_query100、max_total_rows2000万、max_memory_bytes8GiB；执行上限12小时，磁盘保留20GiB。annual.response_limits逐接口配置清单中的6000/1000/7800等返回上限；fields只请求实际使用列。metadata_progress.json是每次响应的进度，progress.json是已完成股票行情进度；前者不代表后者。按股取全年减少全市场前置等待，但总请求量仍较大，不预先承诺速度。

## 验收与源差异

当前2025年度性能策略：配置 `annual.skip_tushare_enrichment=true` 时逐股完全跳过Tushare接口及本地缓存查找；状态统一为 `deferred_performance`，缺失字段不填0。历史数据行情、成交量额、复权因子转换与源一致性检查不跳过。重新启用特征前先单独实测耗时与覆盖。完整原因/实测见性能说明，后续独立归档后补特征。
本轮annual.cache_only_apis列出的6组接口不再主动下载，完全匹配缓存可复用，否则deferred_performance；字段、原因和实测证据在[性能与延后特征说明](plans/issue-3-2025-performance-and-deferred-features.md)。daily/daily_basic仍可联网，须用未缓存段实际吞吐评估，不能把重启缓存热身当作后续速度。
最新策略以用户“全部Tushare缺失不阻碍解析”为准，覆盖下方早期限制：nonblocking_apis涵盖daily/daily_basic/index_member_all等全部当前特征接口。无效外部响应不参与计算；tushare_metadata_gaps.csv列代码/日期/接口字段/状态，tushare-missing-data.md随每股完成刷新汇总，metadata_failures保留原因。缺少日历时标未验证；源ZIP和复权因子、价格量额错误仍停止。
可选日特征的请求失败现在也允许非阻塞：annual.nonblocking_apis包含namechange/stk_limit/moneyflow/margin_detail/block_trade；metadata_failures保留证据，失败分组输出request_failed。只有服务/传输失败可豁免，截断/错日期/错身份仍停止。涨跌停接口缺失不按10%或市场粗算补值，避免忽略历史板块、ST和上市初期规则。
annual.nonblocking_apis=[namechange]用于名称网关503：失败记录在metadata_failures，i.historical_name_status=request_failed且name未知，任务继续解析股票行情。仅此接口允许非阻塞；核心daily/因子/量价错误仍停止。失败依赖不写入成功响应缓存；后续运行仍会尝试重新取得名称。
supplier_difference_policy有两种明确选择：

- block：存在供应商差异拒绝发布。
- report_source_preserved：保留原始分钟量额及价格，把Tushare日线差异全部写supplier_differences.csv，结果只认证源数据转换/回放/覆盖，不宣称供应商一致。当前依照用户要求保留原始分钟数据执行此策略，报告provider_parity_pass清晰区分。

样例仍有10项源量额差异，不修改原值凑齐。年度通过状态full_year_source_pass只代表源转换、覆盖和落盘读回通过；supplier_differences、missing_daily_metadata、missing_daily_basic必须共同审阅。缺非核心每日指标不会删除股票行情，但也不能宣称所有特征齐全。

## 产物、进度与停止

- 正式结果：output_root/YYYY/hs_quant_base_YYYYMMDD.json，内容JSONL，每行一个证券日，旧i/d/code/name及11列分钟布局。
- 报告：report_dir/YYYY/progress.json、execution.json、metadata_manifest.json、manifest.json、acceptance.json、supplier_differences.csv；行情目录不混报告。
- 样例：output_root/YYYY-sample；sample --refresh-sample只替换哈希验证属于本任务的样例。validate仍为样例核验，validate-year为年度已发布结果核验。
- 后台运行可将stdout/stderr分别重定向至report_dir/YYYY/build.stdout.log及build.stderr.log。停止前读取execution.json和progress.json，核实命令/PID归属；Windows用taskkill /PID <supervisor worker_pid> /T /F终止worker树，不按进程名批量杀Python。强制停止后的stage先核实已退出与完整归属再清理，不视为可续写数据。

## 字段与精度

output_precision统一8类上限；当前price4位、adjustment16位、volume18位、amount_wan6位、percent/valuation/market_value/share_capital4位，ROUND_HALF_UP、去尾零。复权价格按量化后值独立复算，原价回放检查精度舍入误差上界；成交额万元精度预算为0.0051元。

i.features只保留当日资金流、融资融券、涨跌停和大宗汇总，嵌套status/values/units；历史事件、财报、席位明细、未认证技术指标另行归档研究。feature_cutoff=after_close，不可直接当作同日盘中已知输入。详细语义见[data-contracts.md](data-contracts.md)。

完整Tushare独立归档、严格财务修订PIT、龙虎榜去重/技术指标合成不属于本次全年分钟基础转换。外部行情一致性与所有年份是否完成，以实际报告为准。
