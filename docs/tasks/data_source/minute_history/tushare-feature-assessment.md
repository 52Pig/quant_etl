# Tushare量化特征可用性实测

日期：2026-12-01；配置凭据所对应的兼容服务，不等同于所有官方账号/版本权限。请求和原始成功响应保存在本地独立缓存；本文只记录脱敏结论。

## 本次实测结论

- 38个不同接口，54组参数探测；44组有数据、9组合法空响应、1组请求失败。
- 36个不同接口至少有一组非空结果，返回字段按接口去重约1,010项（包含代码、日期、原始财务项及不同复权口径指标，不是1,010个独立可交易信号）。
- 20组此前参数使用已有缓存；补充的新参数实际发起网络请求，daily/daily_basic等成功，证明当前凭据能用。成功响应缓存复用，避免重复拉取。
- forecast业绩预告补充探测返回503，不能认定无权限或无历史；suspend_d选定证券日期为空，不能证明接口不可用。请求失败不当成空记录。
- 这些结果只证明参数样本可得，不证明2000—2025全证券连续覆盖、完整分页、财务原始版本或严格point-in-time。字段语义与单位需要逐接口确认。

## 推荐按用途分层纳入

| 优先级/用途 | 已有非空接口样本 | 可用内容 | 回测使用约束 |
| --- | --- | --- | --- |
| P0 行情与校验 | daily、weekly、monthly、adj_factor | 未复权OHLC、量额、前收、涨幅、因子 | 确认单位；日终字段不能用于当日上午；因子比值不等同现金平移客户端口径 |
| P0 规模/价值/活跃度 | daily_basic | 换手/自由流通换手、量比、PE/PE_TTM/PB/PS/PS_TTM、股息率、股本/市值 | 同日精确关联；量比不是任意分钟量比；收盘后可知；原供应商万元/万股正确换算 |
| P0 交易约束 | stk_limit、trade_cal、stock_basic、namechange | 涨跌停、交易日、上市退市与历史名称 | stock_basic部分字段为当前快照，不填历史行业；suspend_d尚未得到非空事件样本 |
| P1 行业与基准 | index_member_all、index_daily、index_weight、sw_daily、ci_daily | 申万历史归属、市场/行业收益、指数权重 | 成员按有效日期关联；分类版本和修订历史另查，不能仅凭in_date声称严格历史版本复现 |
| P1 资金行为 | moneyflow、margin_detail、hk_hold | 大小单买卖/净流入、融资融券余额与买卖、北向历史持仓 | moneyflow是厂商统计不是逐笔真实主动性；北向披露政策变更会影响时段覆盖；日终数据 |
| P1 事件交易 | top_list、top_inst、block_trade、share_float、repurchase、stk_holdertrade | 龙虎榜、机构席位、大宗交易、解禁、回购、增减持 | 通常是稀疏事件；按公告/披露时间；空响应可能是无事件；不能把全市场样本误作指定股票发生 |
| P1 财务质量/成长 | income、balancesheet、cashflow、fina_indicator、express | 三表、ROE/ROIC/利润率、周转、负债、现金流、同比、快报 | ann_date/f_ann_date与报告期不同；多个版本需保留，缺首次发布版本不宣称严格PIT |
| P2 筹码/持仓 | top10_holders、top10_floatholders、fund_portfolio、pledge_stat | 股东集中度、流通股东、基金季度持仓、质押 | 公告后可知；基金接口按基金代码查，不能把基金代码当股票；报告期数据不提前回填 |
| P2 技术指标 | stk_factor_pro | MA/EMA、MACD、RSI、KDJ、BOLL、ATR等及不同复权指标 | 因子定义/窗口/复权基准可能与本项目不同；优先作为研究对照，不与本项目自行计算的同义字段重复落盘 |
| P2 板块目录/行情 | ths_index、dc_index | 同花顺板块目录、东财板块日行情等 | 目录不等于历史成分；尚未获得并验证历史概念/地域成员，不据当前名单回填过去 |
| 待核实 | forecast、suspend_d | 业绩预告、停复牌事件 | forecast请求503仍待重试；suspend_d空响应需有明确事件日期再测 |

## 现有样本实际写入哪些特征

更新：每日结果仅准入资金流、融资融券、涨跌停价和大宗交易当日汇总，采用紧凑status/values/units分组。龙虎榜/席位去重聚合、技术指标口径尚未认证，暂不注入；分红、增减持及财报历史明细/缓存索引均不放入每日i。完整Tushare归档后续单独实施，先复用已验证的dataset来源。接口可获取不等于适合直接写入训练行情，具体以data-contracts.md准入表为准。

daily_basic：本次样本实际返回18列，市盈率pe/pe_ttm、市净率pb、量比volume_ratio、换手率/自由流通换手、市销率、股息率、股本和市值均已映射；源键和raw_close有意不重复。缺字段/漏映射数均为0，但不能外推每年每个证券都有有效值；上市早期、亏损等情况下null仍需保留。

写入同日daily_basic的换手率、自由流通换手率、量比、估值、股息率、股本与市值；日量价为源分钟聚合。namechange按有效期写历史名称，申万行业成员按in/out_date写industry_name和二三级sector_list。概念/地域历史列表尚未认证，明确scope，不伪装“完整板块”。

资金流、融资融券、三表、持仓等当前已探测/缓存，但未全部加入JSONL，更未完成26年全量采集和PIT关联。不能把“接口返回字段”写成“样本已包含全部特征”。

## 后续采集验收

1. 按证券/日期/接口核对有效覆盖，不仅记录字段名；分页检测截断，权限/失败/无事件分开。
2. 字段字典逐项填写单位、频率、计算口径、available_at、来源及历史版本状态。
3. 批量接口优先市场日期粒度，避免逐分钟请求。缓存可离线重放，token/私有服务地址不进报告或Git。
4. 财务和事件按公告/实际可知时间关联；无法取得完整历史版本时保留限制，不填假值。
5. 删除同义/重复口径字段，只按研究价值选择落盘；高频指标可从已交付分钟序列可复现计算，不无限膨胀i。

本地完整证据位于配置report_dir的feature_coverage.json、feature_catalog.csv、unresolved_features.json；原始响应位于cache_dir。schema与单位见 [数据契约](data-contracts.md)。
# 2026-12-01：dataMCP清单核验补充

使用用户提供的dataMCP端点进行只读JSON-RPC连接，initialize成功，serverInfo=dataMCP/0.2.19；tools/list返回list_apis、describe_apis、call_api。已取得完整接口目录及本任务9个接口的inputSchema；端点未注册成Codex持久工具，本次通过有界HTTP MCP请求核验，不宣称已全局安装。

call_api要求Accept-Encoding:gzip并按Content-Encoding解压。修正请求头后，daily/daily_basic/moneyflow均返回工具错误40101：该Token已过期；不能据约0.1秒的鉴权错误响应宣称数据查询速度。没有使用该Token继续批量抓取，也没有提交Token。

清单声明单次返回上限：daily/daily_basic/moneyflow/margin_detail 6000、block_trade 1000、stk_limit 7800、namechange 10000、index_member_all 7000；fields是params内字符串数组。所核对的schema未声明limit/offset，不将旧SDK网关的参数假定可迁移到MCP。daily_basic明确建议按交易日取历史；整月跨全市场可能超过单次上限，不能把按月查询数减少当成实际请求数减少或完整性证明。

后续采集必须以该清单中的参数和上限分区，先用有效凭据验证日期/代码过滤、完整性和外部单位，再决定每日全市场或按证券区间；旧网关超时不能归因为Tushare官方接口不可用。现有未提交按月实现尚未通过真实数据验收，不可据此启动全年。

本地核验证据位于report_dir/mcp_interface_review：initialize.json、tools_list.json、list_apis.json、describe_apis.json、sample_verification.json及错误样本；这些是接口/鉴权证据，不是完成的行情数据。

## 2026-12-01：SDK兼容端点有效性复核

使用本地脱敏配置对应的正式凭据，通过兼容SDK HTTP端点完成有界验证：`daily(ts_code=000001.SZ, trade_date=20260930)` 1行约1.6秒成功；同股票2025全年日期区间243行约17.8秒成功。全市场单日`daily`/`daily_basic`请求在15秒上限内超时，不能据此判定凭据或接口不可用。

结论：分钟年度任务不应按全市场逐交易日把Tushare请求作为前置阻塞。优先复用dataset中已核验的历史每日指标；需要Tushare的接口采用按证券日期区间的有界采集或独立归档，严格按MCP清单字段和返回上限校验，不能把超时当作空数据。采集策略变更须先完成小批量速度/完整性验证，再启动全年。
