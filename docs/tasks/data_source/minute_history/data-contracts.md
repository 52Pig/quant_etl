# 分钟数据契约：字段、单位、精度与验收

## 当前讨论稿（2026-12-01，待最终确认）

### 每日训练特征准入（2026-12-01修订）

所有JSON数值均设置最大小数位，不是固定补零：percent/market_value/valuation/share_capital为4位，amount_wan为6位，volume为18位，price为4位，adjustment为16位。由唯一TOML配置，超限使用ROUND_HALF_UP（含负数）；序列化去掉尾零和小数点，不输出负零或科学计数法。输出精度覆盖VWAP、前收盘、股本、因子、分钟价差和嵌套features；无穷/NaN/二进制float拒绝输出。

复权分钟价格限制为4位小数，金额万元限制为6位；独立校验要求输出值等于按配置精度舍入的复权值，并以价格半个最小单位和调整比率精度计算原价回放误差上界。因子比率最多16位，原始量手数最多18位以保存源成交量精度。当前10证券日样例为2,400条分钟记录/239,721字节，`automatic_sample_pass`；Tushare供应商一致性未验证，且参考名称/行业标记为非PIT。2025旧全量结果仍是精度28位版本，不能作为当前契约的通过样本。

quant_data保存证券当日行情和经过审查的紧凑数值特征，不承担Tushare全量归档。i.features_schema_version=2；i.features.<接口>只有status、values和units（失败可附reason），不保存rows历史列表、缓存引用、公告正文或财报。

| 类别 | 当前处理 | 单位与时间 |
| --- | --- | --- |
| daily_basic | 15项非键指标映射到既有i，不复制代码、日期、收盘 | PE/PB/PS/量比4位，市值亿元，日终可用 |
| moneyflow | 当日大小单买卖、净流入数值白名单 | 手/万元；厂商统计口径，日终或更晚披露 |
| margin_detail | 当日融资融券余额、买卖及偿还 | 金额亿元4位、券数量万股4位；日终或更晚披露 |
| stk_limit | 仅up_limit/down_limit，不复制pre_close | 原始价格元，最多4位；统一按日终契约使用 |
| block_trade | 当日record_count、total_vol、total_amount | 成交量手最多18位、金额万元6位；不含交易对手/逐笔列表 |
| top_list/top_inst | 暂不写入 | 多原因/多日榜及席位统计可能重复，待独立去重聚合与披露时间验收 |
| 分红、增减持、解禁、回购、质押、股东持仓、财务三表/指标/预告 | 不写入历史明细或每日缓存索引，不由分钟任务批量采集 | 后续独立归档任务；按公告时点生成的明确特征通过验收后再接入 |
| stk_factor_pro | 当前不写入 | 供应商bfq与本项目复权基准不同，公式、窗口、单位未经认证；后续验证后以唯一命名准入 |

daily_basic中的股息率仍属于当日标量，不因移除dividend历史列表而删除。复权只读取历史adj与已准备的最新adj映射，不再依赖dividend；统一锚点使用未来信息，不能当作当日已知公告特征。

单日组严格匹配代码和trade_date；单值接口多条、日期不符、身份不符或大宗完全重复行立即失败。未知供应商字段不会自动写入。空响应status=no_matching_records且values为空，不擅自解释为0；请求失败为request_failed。缺失字段保持缺失/显式null，不伪造填零；净资金流可以为负，金额/百分数精度来自唯一TOML的output_precision。

统一feature_cutoff=after_close：训练必须按真实发布滞后关联，不能把当日日终指标用于当天分钟预测，次日可用也不能未经实际披露时间确认。移除旧training_ready布尔声明，白名单不是完整性或可交易时点认证。当前接口行数上限检查并不证明完整分页。

缓存哈希、供应商完整响应及审计限制保存在依赖/报告中，不反复写入每天的i。后续全量归档优先复用dataset中单位、身份、时点均已验证的来源，仅补缺失；本次不复制/删除已有依赖，不执行全量Tushare归档。

本节汇总当前讨论口径，优先于下方早期实现说明。单位变更涉及下游兼容，确认后才能发布新版本或宣称现有文件已符合；现有5个样本未必全部符合本节。已修改但未提交的实现不是契约确认的替代。

执行进度：用户要求清空后重跑样本，本次5个样本已应用单位/精度及字段去重规则、schema3，供人工复核；不因此宣称全量或市场源差异验收通过。行业/二三级归属已补齐，完整历史概念/地域板块仍未认证。

### 文件与记录

- 正式目录为 output_root/YYYY，每交易日一个 hs_quant_base_YYYYMMDD.json，扩展名.json，内容为UTF-8 JSONL，每行一个证券交易日，同日多只证券写同一文件。
- 样本在YYYY-sample，命名一致。结果目录不放manifest/CSV/验收JSON，审计资料放独立report_dir。
- 顶层键纯六位字符串（保留前导零）；内部code包含交易所后缀。容器固定为 i、d、code、name。
- 保留源分钟时间，不平移时间桶，不补造09:30，不强求240/241条。时间采用中国市场本地时间，格式YYYYMMDDHHMMSS。

### d列顺序与单位

| 下标 | 字段 | 单位 | 输出精度/规则 |
| --- | --- | --- | --- |
| 0 | 时间 | YYYYMMDDHHMMSS字符串 | 保留源时间 |
| 1 | 前复权开盘 | 元 | 高精度，不提前按分舍入 |
| 2 | 前复权收盘 | 元 | 同上 |
| 3 | 前复权最高 | 元 | 同上 |
| 4 | 前复权最低 | 元 | 同上 |
| 5 | 原始成交量 | 手（100股） | 源股数÷100，不复权、不强制取整 |
| 6 | 原始成交额 | 万元 | 6位小数，不复权 |
| 7 | 高低价差 | 元 | high-low，保留价格精度 |
| 8 | 分钟涨幅 | 百分数% | 4位，(本分钟收盘-上一分钟收盘)/abs(上一分钟收盘)×100 |
| 9 | 分钟价差 | 元 | 本分钟收盘-上一分钟收盘，保留价格精度 |
| 10 | 分钟换手率 | 百分数% | 4位，源股数/当日流通股数×100；无股本为null |

第一分钟无上一分钟时第8/9列为0（明确的计算约定，并非缺失行情填零）。价格类列1-4、7、9最多4位；第8/10列百分数最多4位；第5列成交量手最多18位；第6列成交额万元最多6位。下跌时第8/9列可为负；量额与换手率非负。零成交量VWAP为null。复权价若因长期现金扣减为负，不应仅因负值擅改；需区分原始价约束与复权价语义。

### i字段与去重

| 字段/类别 | 单位 | 精度/规则 |
| --- | --- | --- |
| daily_pct_chg、amplitude_pct | 百分数% | 4位；使用明确的复权前收盘口径 |
| turnover_pct、turnover_free_pct | 百分数% | 4位；优先同日可靠数据，区分流通/自由流通定义 |
| 股息率等百分比 | 百分数% | 4位 |
| total_mv、circ_mv | 亿元 | 4位，Tushare万元÷10000 |
| total_share、float_share、free_share | 万股 | 最多4位 |
| daily_volume | 手 | 与分钟第5列汇总一致 |
| daily_amount | 万元 | 6位，与分钟金额汇总在0.0051元舍入预算内一致 |
| pe、pe_ttm、pb_mrq、ps、ps_ttm、volume_ratio | 倍 | 4位；不同定义不视作同义重复 |
| bar_open/high/low/close、pre_close、vwap | 元 | 最多4位，明确复权口径 |
| adjustment_weight、adjustment_offset、adj_factor、latest_adj_factor | 无量纲/元 | 最多16位，反算误差按输出舍入上界校验 |

- 删除xt_bk。收盘只保留bar_close，不再重复daily_close；行业名称只保留industry_name，不重复industry_level1。i内不保留同义复制字段，也不堆放未实现指标占位。
- 行业使用有有效期的申万一级名称；sector_list列二、三级历史行业归属，附来源/有效日期与覆盖范围。概念、地域等历史成员未取得时不得用当前名单回填；历史行业有效期不等于严格历史分类版本认证。
- name、industry_name、sector_list、元数据来源及日期有独立含义，不能以名称相近为由删除追踪信息。无可靠数据为null；已确认集合为空才用[]，不能混淆“未知”和“无归属”。
- 日终字段标记after_close；财务数据按可知日期关联，不将报告期当成发布日期。
- schema_version拟升为3，明确成交额从旧元改为万元、市值从元改为亿元。结构兼容不代表单位兼容；下游必须按版本或units读取。

### 复权与舍入

- 按用户最新指定两步流程：先生成最新adj映射，再计算weight=daily_adj/latest_adj，adjusted=raw×weight，回放raw=adjusted/weight，offset固定0；固定锚点20261130，不重复保存原始OHLC。
- 本次明确替代此前现金分红平移算法，不再宣称与旧截图价格相同；数值差异保存在factor_ratio_migration.json，数据消费者按adjustment_basis区分。
- 使用Decimal高精度计算后才对展示型指标ROUND_HALF_UP；涨幅和换手率4位的最大舍入误差0.00005个百分点，不能与比例数混用。
- 成交额6位万元的半单位舍入误差为0.005元；逐条/汇总验收需记录实际误差并计入0.0051元预算，禁止截断源数据。若源精度超过该预算应报错或重新讨论精度。
- 当前40位计算、价格正反转换绝对容差1e-24；参数和精度放唯一TOML，不在消费者隐式猜测。JSON数值建议Decimal解析。

### 验收门槛与样本实证

1. 精确核对证券/日期/分钟键集合、文件名与记录日期、列数和数据类型；结果没有静默遗漏、补造或重排。
2. 独立读取ZIP、历史因子和最新映射核算复权价格及反向回放；量额先恢复为股/元，再与源逐条核对。
3. 百分比、金额和市值按字段舍入规则独立复算；分钟换手率用同日股本，不强行让舍入后分钟合计等于供应商舍入后的日值。
4. 对照Tushare未复权日线及人工截图。源分钟与供应商日线差异独立列绝对/相对值、单位、来源和原因；不得改源值凑齐。存在未解释差异时不宣称整体验收。
5. 最新因子比值样例与旧分红平移版本价格不同，旧截图/分钟具体值不再适用；分钟涨幅、价差与净资金流为负仍属正常语义。
6. 已有源量额差异仍待审阅；全量不因格式或本契约落盘而自动放行。确认契约后再同步实现、全部样本及独立验收报告。

## 输入与独立验收

- ZIP成员按代码/交易所定位；CSV必须有trade_time/open/high/low/close/vol/amount。
- 源时间严格递增、在所选年份且到分钟；原始OHLC有限正数并满足包络，量额非负，不擅自修复异常。
- prepare-factors读取配置anchor_file；历史文件有该日记录时精确对比，冲突失败。截面缺代码则取同代码历史文件截止日之前最后一条，记录真实factor_date/source，不补成锚点当天记录，不默认系数1。
- latest_factor_file保存股票→最新adj映射，旁边manifest保存截止日、输入哈希、每只股票因子日期/来源/历史文件哈希。它不是每日比值文件，不重复生成大体积每日因子中间数据。
- 解析精确读取当日adj，weight=当日adj/latest_adj，offset=0，计算OHLC、前收盘、VWAP和分钟价差；量额不复权。adjustment_basis=daily_adj_divided_by_latest_adj，另存adjustment_anchor_date、latest_adj_factor_date、latest_adj_factor_source。
- 独立验收读取源ZIP、历史CSV及最新映射，另行计算raw×daily_adj/latest_adj，并反算raw；逐分钟核对价格、量额、证券日期覆盖、哈希与单位。
- 当前5日样例按新公式重建。000001.SZ/20250102收盘约10.280659，与先前现金平移10.223不同；factor_ratio_migration.json记录差异。旧截图匹配结论不适用于新因子比值结果。
- 因子比值不请求dividend，也不要求因子变动日期逐一匹配公司行为；这不是对供应商所有因子经济正确性的独立认证。外部行情校验须同锚点、同算法。
- 2025原始5,748只股票均有历史因子文件且均能匹配新映射；全量映射6,173代码，587代码来自历史末条回退。非标准股票代码文件另记manifest，不据此删除源股票。
- 现有10项分钟源量额与Tushare日线差异仍保留。年度build已实现，正式数据完成以report_dir/YYYY/acceptance.json为准；实现不等于首次全年通过。

## 年度发布与差异契约

当前2025重跑配置 `annual.skip_tushare_enrichment=true`：逐股完全跳过Tushare查询和本地缓存探测，所有相关字段状态标记 `deferred_performance`，包括前收/估值/量比/市值/股本/换手/资金流/融资融券/涨跌停/名称/行业。行情、原始量额和本地因子仍完整转换并验证；不宣称全市场特征齐全。具体取舍与速度证据见性能说明。关闭该开关后才按cache-only策略复用精确缓存。
本轮性能取舍：annual.cache_only_apis中的6组非基础特征仅复用本地成功缓存，不主动联网；缺缓存状态deferred_performance，与失败/合法空响应分开。字段/原因和后续补充见[性能说明](plans/issue-3-2025-performance-and-deferred-features.md)。不同股票可能因缓存覆盖而特征不同，消费端须检查状态；不以缺失填0或宣称特征齐全。
最新授权覆盖此前非阻塞限制：所有Tushare特征接口包括daily/daily_basic/行业，服务失败、空记录、空字段或异常数据都记录为不可用，不阻止源分钟转换，也不使用错误数据。输出i.tushare_status及独立tushare_metadata_gaps.csv追踪逐股票日接口/字段缺口，tushare-missing-data.md动态汇总。日历失败标未认证并继续按源实际日期解析；源因子、原始量价合法性和守恒校验不可豁免。
可选nonblocking_apis允许namechange、stk_limit、moneyflow、margin_detail、block_trade的有界服务/传输失败；不允许吞掉字段身份/日期不匹配、响应触限等完整性错误。失败独立留证，特征status=request_failed、values为空，不当作成功空数据或0。涨跌停本次不推算：固定10%及仅按市场区分都不足以覆盖历史板块、ST和新股限制规则。
annual.nonblocking_apis仅允许namechange：历史名称请求在有界重试后失败，i.historical_name_status=request_failed，name为空，失败证据独立存报告并哈希追踪；不伪造历史名称，不当作成功空响应，不影响源价格量额解析。日线/因子等核心失败不能通过此配置豁免。
当前年度依赖按股票全年范围获取，取完一股就转换该股，不再先等待全市场逐日/整月下载。按MCP描述使用ts_code/start_date/end_date/fields；不传未经清单声明的通用分页参数。响应达到接口上限则二分日期区间，超界/单日仍满额时拒绝，不把条数刚好触限的整月响应当完整。元数据内存只保留当前股票；依赖原始响应仍只缓存一份。

全年源证券以ZIP成员为准，不能用当前供应商股票集合筛掉退市/更名/缺指标股票。交易日必须在交易日历且有精确历史因子；缺核心因子、源数据包络错误、源量额守恒失败和价格反算超限均中止，不发布残缺年份。

daily或daily_basic成功批量响应中没有该代码时明确标记缺失：不删行情、不拿最新估值/股本补历史，不把未知字段填0；daily缺前收时pre_close、daily_pct_chg、amplitude_pct为空。验收分别统计missing_daily_metadata、missing_daily_basic。资金流等空响应仍为no_matching_records；大宗同页完全重复记录保留依赖，但i分组status=ambiguous_duplicate_records且values为空，避免重复汇总。

每个序列化证券日通过源行独立价格/比值/回放及量额检查后才写入文件；文件流式哈希记录，完成后逐日读回验证哈希、证券顺序和行数，校验全部源ZIP/因子/依赖哈希，再原子发布。validate-year可重复验证已发布文件及输入哈希；它以manifest中的源算术证据和精确字节哈希验证，不宣称重新逐行读取所有源CSV。

supplier_difference_policy=block拒绝供应商差异；report_source_preserved保留原始分钟真值，全部差异写supplier_differences.csv。full_year_source_pass只证明源转换/落盘通过，provider_parity_pass单独反映供应商量额一致性；不可把源转换正确当作所有行情来源一致。当前配置选择report_source_preserved，原样例差异不会被掩盖。

正式目录仅有hs_quant_base_YYYYMMDD.json（内容JSONL）；manifest、acceptance、progress、execution及差异CSV均在report_dir/YYYY。必要年度依赖位于annual_cache_dir，和行情输出分离；内存有界索引不落另一份数据。
