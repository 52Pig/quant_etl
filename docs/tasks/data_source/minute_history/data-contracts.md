# 历史分钟行情数据契约

本文是 `minute_history` 当前输出的规范。字段含义、单位、精度、来源和缺失语义以此为准；运行参数以唯一正式配置 `config/quant_etl.toml` 为准。输出继续使用既有 `hs_quant_base_YYYYMMDD.json` JSONL 格式，不改变外层结构，只修正数据与字段值。

## 文件与记录结构

- 正式目录：`output_root/YYYY/`；样例目录：`output_root/YYYY-sample/`。
- 每个交易日一个 `hs_quant_base_YYYYMMDD.json` 文件，UTF-8 编码，每行一个 JSON 对象；同日多只证券写入同一文件。
- 每行对象恰有一个键，键为不带交易所后缀的六位证券代码字符串，例如 `"000001"`。保留前导零。
- 该键的值固定为 `{ "i": object, "d": array, "code": string, "name": string }`。`code` 使用 Tushare 证券代码格式，例如 `000001.SZ`；顶层键、`i.name` 和对象级 `name` 是旧格式兼容字段。
- `d` 是按源时间顺序排列的分钟数组。时间保留源分钟，不平移、不补造缺失分钟，也不要求固定为240/241条。
- 文件扩展名虽为 `.json`，文件内容是 JSON Lines，不是单一 JSON 文档。行情目录只放行情文件；manifest、进度、差异与验收报告写在独立 `report_dir`。

## 类型、缺失与数值规则

- JSON 类型只用 string、number、boolean、null、array、object。不得输出 NaN、Infinity、二进制 float、科学计数法或带千分位/单位后缀的数字字符串。
- 所有小数按配置的字段类别精度使用 `ROUND_HALF_UP`，去掉无意义尾零和小数点，不输出负零。当前精度：价格4位、百分数4位、估值倍数4位、市值4位、股本4位、金额万元6位、成交量手18位、调整因子16位。参数来自 `[tasks.minute_history.output_precision]`，不得在代码或调用方另行猜测。
- 复权中间运算精度由唯一配置 `precision` 控制，当前为80位。先以该精度计算因子比值和复权价格，再对价格执行4位 `ROUND_HALF_UP`；不得先把因子比值截成展示精度再计算分钟价格。该设置用于避免恰处半个最小价格单位的样本因中间舍入被舍到错误一侧。
- 缺失值输出 `null` 或由状态字段明确表示；不得把缺失填0、用其他日期的值前填，或用其他供应商的近似值替代。供应商原始值为null时保留null。真实可为负的字段包括价格变化、收益率、价差和净资金流。
- 金额字段以数值表示，单位见字段表。百分数以“百分数”表示，例如 `1.25` 表示 `1.25%`，不是比例 `0.0125`。
- `schema_version=3` 表示本文件使用本契约的单位口径；尤其成交额为万元、市值为亿元。消费者必须识别版本/`units`，不能把此版本与旧单位文件直接拼接。

## `i` 对象字段

下表列出当前生成器的标量、对象和数组字段。非必需的供应商增强字段组只在 `features` 启用时出现；名称/行业来源状态字段按获取结果补充。其余表列字段都会写入，即使值为 `null` 或空字符串。

| 字段 | JSON类型 | 含义、单位、来源和空值规则 |
| --- | --- | --- |
| `name` | string | 必须有值的证券名称。优先使用按有效期匹配的历史名称，其次使用配置的本地名称参考；无来源值时年度结果不得通过验收。来源见 `name_source`。 |
| `trade_date` | string | 证券交易日期，`YYYYMMDD`。 |
| `exchange` | string | 交易所代码：`SSE`、`SZSE`、`BSE`。 |
| `market` | string | 证券代码后缀：`SH`、`SZ`、`BJ`。 |
| `schema_version` | integer | 行情与单位契约版本，当前为3。 |
| `feature_frequency` | string | 日级特征频率，固定为 `daily`。 |
| `feature_cutoff` | string | 特征可用时间界限，固定为 `after_close`。日终值不可当作同日盘中已知输入。 |
| `front_adjusted` | boolean | 是否以前复权方式统一锚定最新因子。PIT 模式固定为 `false`；非 PIT 模式固定为 `true`。 |
| `units` | object | 单位字典：`price=CNY`、`minute_volume=lot_100_shares`、`minute_amount=CNY_10000`、`daily_volume=lot_100_shares`、`daily_amount=CNY_10000`、`market_value=CNY_100000000`、`share_capital=shares_10000`、`turnover=percent`。 |
| `adjustment_basis` | string | 复权方法标识。PIT 模式为 `daily_adj_divided_by_first_adj`；非 PIT 模式为 `daily_adj_divided_by_latest_adj`。 |
| `adjustment_basis_uses_future_actions` | boolean | 是否因最新因子锚点而把交易日之后的公司行为带入历史价格。PIT 模式为 `false`；非 PIT 模式为 `true`。 |
| `adjustment_weight` | number | 价格乘数。PIT 模式为当日因子除以该证券首个历史因子；非 PIT 模式为当日因子除以最新锚点因子。无量纲，最多16位小数。 |
| `adjustment_offset` | number | 仿射平移量，单位元；因子比值方法固定为0。 |
| `adj_factor` | number | 当日历史复权因子，无量纲，最多16位小数。 |
| `latest_adj_factor` | number | 非 PIT 模式使用的最新锚点因子；PIT 模式改写为 `adjustment_anchor_factor`。无量纲，最多16位小数。 |
| `adjustment_anchor_date` | string | 锚点日期，`YYYYMMDD`。PIT 模式是本地该证券因子序列的首个日期；非 PIT 模式是配置的统一锚点日期。 |
| `adjustment_factor_code` | string，可缺省 | 北交所 ZIP 仍使用旧证券代码、而规范因子文件使用 920 代码时，记录实际取因子的 Tushare 证券代码。原始 `code` 不变。 |
| `adjustment_factor_source` | string，可缺省 | `tushare_canonical_bse` 表示读取 920 代码的历史归档因子。旧代码先通过本地 `bse_mapping` 映射。 |
| `latest_adj_factor_date` | string | 非 PIT 模式最新因子的真实观测日期；因退市或数据范围可能早于配置锚点日。PIT 模式不使用该字段。 |
| `latest_adj_factor_source` | string | 非 PIT 模式最新因子的来源标识，区分锚点快照与同代码历史末条回退。PIT 模式不使用该字段。 |
| `metadata_source` | string | 每日指标来源：`tushare.daily_basic`或`unavailable`。 |
| `metadata_as_of_date` | string/null | 指标实际对应日期；只有与`trade_date`相同的日指标可关联。 |
| `daily_basic_available` | boolean | 同日Tushare `daily_basic`证券记录是否可用；为true不代表其中每个字段非null。 |
| `total_mv` | number/null | 总市值，亿元；Tushare万元值除以10000，最多4位。 |
| `circ_mv` | number/null | 流通市值，亿元；Tushare万元值除以10000，最多4位。 |
| `total_share` | number/null | 总股本，万股，最多4位。 |
| `float_share` | number/null | 流通股本，万股，最多4位；分钟换手率分母来自同日该字段。 |
| `free_share` | number/null | 自由流通股本，万股，最多4位；与流通股本定义不同。 |
| `turnover_pct` | number/null | Tushare普通换手率，单位百分数%，最多4位。 |
| `turnover_free_pct` | number/null | Tushare自由流通换手率，单位百分数%，最多4位。 |
| `turnover_source` | string | `dated_daily_basic`表示有同日 `daily_basic` 来源；否则为`unavailable`。这不改变两种换手率的定义。 |
| `volume_ratio` | number/null | Tushare量比，倍数，最多4位；日终数据。 |
| `pe` | number/null | Tushare普通市盈率，倍数，最多4位；不等同于PE(TTM)。当前配置没有请求该字段，未请求时为null并列入coverage缺列。 |
| `pe_ttm` | number/null | Tushare滚动市盈率(TTM)，倍数，最多4位。当前市场字段组会请求；亏损或供应商不可计算时可以为null，不填0、不用普通PE替代。 |
| `pb_mrq` | number/null | Tushare最近报告期市净率，倍数，最多4位；当前配置未请求。 |
| `ps` | number/null | Tushare普通市销率，倍数，最多4位；当前配置未请求。 |
| `ps_ttm` | number/null | Tushare TTM市销率，倍数，最多4位；当前配置未请求。 |
| `dividend_yield_pct` | number/null | Tushare当期股息率，百分数%，最多4位；当前配置未请求。 |
| `dividend_yield_ttm_pct` | number/null | Tushare TTM股息率，百分数%，最多4位；当前配置未请求。 |
| `bar_open` | number/null | 当日分钟首条开盘价，按统一因子复权，元，最多4位。 |
| `bar_close` | number/null | 当日分钟末条收盘价，按统一因子复权，元，最多4位。 |
| `bar_high` | number/null | 当日分钟最高价，按统一因子复权，元，最多4位。 |
| `bar_low` | number/null | 当日分钟最低价，按统一因子复权，元，最多4位。 |
| `pre_close` | number/null | 同日Tushare日线 `pre_close × adjustment_weight`，元，最多4位；不拿其他日期补值。 |
| `daily_pct_chg` | number/null | `(bar_close-pre_close)/abs(pre_close)×100`，复权百分数%，最多4位；前收缺失或为0时为null。 |
| `amplitude_pct` | number/null | `(bar_high-bar_low)/abs(pre_close)×100`，百分数%，最多4位；前收缺失或为0时为null。 |
| `vwap` | number/null | 分钟源成交额合计除以分钟源成交量合计，再乘复权因子的成交均价，元，最多4位；零成交量为null。 |
| `daily_volume` | number | 分钟源成交量日合计，手（100股），不复权，最多18位小数。 |
| `daily_amount` | number | 分钟源成交额日合计，万元，不复权，最多6位小数。 |
| `daily_basic_coverage` | object | 当日 `daily_basic` 字段覆盖审计，子字段见下表。 |
| `tushare_status` | object | 接口名到状态的映射，例如`daily`、`daily_basic`、`namechange`、`index_member_all`及已启用的训练特征接口。 |
| `historical_name_status` | string | 历史名称查询状态，如`available`、`no_matching_records`、`request_failed`、`deferred_performance`；有请求时写入。 |
| `historical_industry_status` | string | 行业分类来源状态；可来自历史申万成员、`bak_basic`、`stock_basic`或THS行业板块。无匹配时为`no_matching_records`，用户确认接受的日期限定缺口为`accepted_historical_source_gap`，详见`tushare_status`。 |
| `basic_metadata_exception` | object/null | 仅用于配置明确列出的2000-2005年历史分类缺口，含`missing_fields`、`reason`、`source`。此例外仅接受`industry_name`和`sector_list`为空，证券名称仍必须存在。 |
| `name_as_of_date` | string | 名称有效起始日或本地参考日期；与`name_source`一起解释。无来源时为空字符串。 |
| `industry_name` | string/null | 正常情况下必须有来源且非空。保留已有值及其原有层级，不把二级行业强制改成一级。缺失时依次使用按日期有效的申万成员、`bak_basic.industry`、`stock_basic.industry`或THS行业板块；来源和时点范围由`industry_source`标明。配置例外只允许指定证券在2000-2005年为null，并须在`basic_metadata_exception`留因。 |
| `industry_as_of_date` | string | 行业有效起始日或来源快照日期；无来源时为空字符串。 |
| `sector_list` | array | 正常情况下必须包含至少一个有来源依据的行业/板块值。优先保留已有列表和历史申万成员；申万缺失时可用`bak_basic`、`stock_basic`或THS成员形成有来源范围标记的列表。仅配置中列出的2000-2005年证券可写空数组，并须在`basic_metadata_exception`留因。 |
| `sector_list_as_of_date` | string | 板块成员有效日期或参考快照日期；无来源时为空字符串。 |
| `name_source` | string | 名称来源，如`tushare.namechange`或`local_quant_data_snapshot`；无来源为空字符串。 |
| `industry_source` | string | 行业来源，如`tushare.index_member_all:SW`、`tushare.bak_basic.industry`、`tushare.stock_basic.industry`、`tushare.ths_index:industry_board_current`或本地快照；无来源为空字符串。 |
| `sector_list_source` | string | 行业列表来源；无来源为空字符串。 |
| `sector_list_scope` | string | 来源时点/覆盖范围。值需说明是否为历史有效成员、当前快照或单一行业分类；当前快照不得宣称为历史时点分类。 |
| `basic_metadata_status` | string | 名称/分类来源覆盖状态；含`local_snapshot_not_point_in_time`、`dated_provider_resolved`、`source_coverage_incomplete`和`accepted_historical_source_gap`。 |
| `features` | object | 可选的当日Tushare紧凑数值特征，按接口分组；不存历史rows、缓存路径或公告/财报正文。仅配置启用时出现。 |
| `features_schema_version` | integer | `features`子结构版本，当前为2；仅`features`出现时写入。 |

`daily_basic_coverage`含以下键：`source_fields`为响应原始字段名列表；`missing_source_fields`为响应中未包含的预期字段；`null_source_fields`为响应包含但值为null的预期字段；`intentionally_not_duplicated`为不在`i`重复存储的代码、日期、收盘价；`unmapped_source_fields`为未纳入输出映射的来源字段；`supplemental_field_groups`为补充查询字段组的接口状态。`missing_source_fields`与`null_source_fields`不得混为一谈。

### `features`分组

每个`features.<api>`对象包含`status`和`values`；可用分组含`units`，失败分组可含`reason`。空响应的`values`为空对象，不代表数值为0。当前代码白名单如下：

| 接口分组 | `values`字段 | 输出单位 |
| --- | --- | --- |
| `moneyflow` | `buy_sm_vol`、`buy_md_vol`、`buy_lg_vol`、`buy_elg_vol`、`sell_sm_vol`、`sell_md_vol`、`sell_lg_vol`、`sell_elg_vol`、`net_mf_vol` | 手（100股） |
| `moneyflow` | `buy_sm_amount`、`buy_md_amount`、`buy_lg_amount`、`buy_elg_amount`、`sell_sm_amount`、`sell_md_amount`、`sell_lg_amount`、`sell_elg_amount`、`net_mf_amount` | 万元 |
| `margin_detail` | `rzye`、`rqye`、`rzmre`、`rzche`、`rzrqye` | 亿元，最多4位 |
| `margin_detail` | `rqyl`、`rqchl`、`rqmcl` | 万股，最多4位 |
| `block_trade` | `record_count` | 笔，整数 |
| `block_trade` | `total_vol` | 手（100股），最多18位 |
| `block_trade` | `total_amount` | 万元，最多6位 |
| `stk_limit` | `up_limit`、`down_limit` | 元，最多4位 |

`status`可为`available`、`no_matching_records`、`request_failed`、`deferred_performance`或`ambiguous_duplicate_records`。状态不得转成数值。`training_daily_apis`控制是否请求这些组；历史事件、龙虎榜席位明细、财务报表、股东事件和未认证技术指标不写入每日`i`。

## `d`分钟数组

每个`d`元素固定11列，按下标解释；所有数值列按前述精度配置舍入。

| 下标 | 字段 | JSON类型 | 单位、公式与规则 |
| --- | --- | --- | --- |
| 0 | `time` | string | `YYYYMMDDHHMMSS`，中国市场本地时间，保留源分钟时间。 |
| 1 | `open` | number | 前复权开盘价，元，最多4位。 |
| 2 | `close` | number | 前复权收盘价，元，最多4位。 |
| 3 | `high` | number | 前复权最高价，元，最多4位。 |
| 4 | `low` | number | 前复权最低价，元，最多4位。 |
| 5 | `volume` | number | 原始成交股数除以100，单位手（100股），不复权，最多18位。 |
| 6 | `amount` | number | 原始成交额除以10000，单位万元，不复权，最多6位。 |
| 7 | `range` | number | `high-low`，前复权价差，元，最多4位。 |
| 8 | `pct_change` | number | 本分钟收盘相对上一分钟收盘的变化百分数：`(close_t-close_(t-1))/abs(close_(t-1))×100`，最多4位。首分钟按定义为0。 |
| 9 | `price_change` | number | 本分钟收盘减上一分钟收盘，前复权元，最多4位。首分钟按定义为0。 |
| 10 | `turnover_pct` | number/null | 分钟源成交股数除以同日Tushare `float_share×10000`再乘100，百分数%，最多4位；没有同日有效流通股本时为null。 |

负的第8、9列表示价格下跌，属正常值；成交量、成交额和换手率不可为负。长期复权下负的复权价格可具有数学上的合法性，不能以原始OHLC正值约束错误拒绝或擅自修正。

## 复权及单位换算

1. `prepare-factors`读取锚点快照，生成证券到最新复权因子的映射及来源manifest。若快照缺少证券，则使用同代码历史因子文件在锚点日之前的最后一条，并记录真实因子日期与来源；冲突、重复和非法因子失败，不默认填1。
2. 每日价格使用`weight = daily_adj / latest_adj`、`adjusted_price = raw_price × weight`、`offset = 0`。统一锚点为配置`anchor_date`（当前为`20261130`）。不使用分红明细另行现金平移；不保存重复的原始OHLC。
3. OHLC、前收盘、VWAP和价差按同一比率复权；分钟/日成交量与成交额保持原始值，只做契约单位换算。分钟换手率分母使用同日流通股本。
4. 计算使用Decimal高精度，最终字段按配置精度`ROUND_HALF_UP`。金额万元保留6位，相当于最多0.005元的单值舍入误差；年度成交额核验另按配置`amount_rounding_tolerance_yuan`执行。价格量化后须通过原价反算误差上界校验。

## 数据来源、缺失与时点

- 分钟输入是`source_root/YYYY.zip`中的原始分钟CSV；必须含时间、OHLC、成交量、成交额。复权输入是`factor_dir`中的证券历史adj文件和`anchor_file`。两者均只读。
- 年度源成员默认全部纳入。仅`[tasks.minute_history.exclusions]`中逐代码配置且说明原因的证券可排除；排除代码、原因、ZIP原始成员数、纳入数和排除数写入inventory/年度manifest。缺因子证券不能自动变成排除项。当前清单包含用户确认的两只债券`000022.SZ`/`000043.SZ`、指定删除的`600849.SH`及标记源异常的`601313.SH`。
- `daily`和`daily_basic`按接口文档支持的`trade_date`批量请求，成功响应按证券代码/日期精确关联；代码、日期不匹配、重复证券或疑似截断不使用。Tushare是每日估值、换手、市值、股本和前收等字段的唯一供应商，不以别的来源补值。
- `daily_basic`必要训练字段包括普通/自由流通换手率、量比、流通股本、PE(TTM)、总市值和流通市值。服务请求失败可按配置记录缺失并继续保留行情证券；当日记录缺失或源字段null必须在状态/coverage/报告中区分。缺少市值、流通市值或换手率是数据覆盖缺口，不得伪装成0。
- 名称/行业/板块本地参考只能作为注明来源与参考日期的回退，不能伪称历史时点数据。概念和地域历史成员不由本任务补造。
- `feature_cutoff=after_close`。所有日终估值、量比、换手率、股本和收盘后统计必须按真实可用时间做训练关联，不得当作同日盘中已知输入。未来锚点复权价同样不得误当历史时点可知价格。
- Tushare PE(TTM)在滚动利润为负或供应商不可计算时允许null；训练侧保留缺失掩码。不得将PE(TTM)用普通PE替换。其余关键字段大面积缺失应作为采集/覆盖问题调查，不代表缺失事实上不可能。

### Source volume normalization

Minute volume is an integer number of shares at the source. When a ZIP value differs from the nearest integer by at most the configured `source_volume_integer_tolerance` (`1e-8` share), normalize it to that integer before converting to lots and calculating turnover. Values outside the threshold are left unchanged and remain subject to validation. The annual manifest records normalizations made during that build. When resuming a checkpoint whose committed prefix was repaired, the exact prefix correction totals are recorded in `report_dir/source-volume-normalization-migrations.jsonl`.

### Historical factor coverage exceptions

The default rule is to require an exact dated factor row. A local carry-forward exception is permitted only when the direct provider responses have no exact security row and the nearest exact factor rows on both sides are equal. Such rows are explicitly recorded as `local_piecewise_constant_carry_forward` in `factor-source-repairs.jsonl`; they are derived local inputs, not direct Tushare responses.

## 验收要求

每个样例/年度报告至少记录下列检查结果：

1. 输入证券集合和输出证券集合、交易日、分钟时间键完全核对；文件名与数据日期一致；无静默丢行、补行或排序变更。
2. 独立从源ZIP、历史adj和最新因子映射复算`raw×daily_adj/latest_adj`，核对每分钟OHLC、前复权日汇总、反向回放误差、单位和舍入；成交量金额不复权，恢复为股/元后做逐行守恒检查。
3. 精确检查JSONL一行一证券对象、纯六位顶层键、旧结构`i/d/code/name`、`d`每行11列、字段JSON类型、数值精度、文件哈希和发布顺序。每条记录的证券名称、申万一级行业和非空行业分类列表都必须完整且有来源，任何缺项都会阻止年度验收及发布。未知/空/重复响应状态均需保留，不能靠文件存在判为成功。
4. 与Tushare日线量额差异逐字段记录绝对差、单位和判断依据，不能篡改分钟源值凑数。`source_precision_consistent`仅表示观察差异落在已记录的源表示精度界限内，不等于供应商parity认证；`supplier_parity_verified`只有经独立证据证明时才为true。
5. 全年正式发布必须完成输入哈希、依赖哈希、覆盖/缺口报告、读回校验和原子发布。`full_year_source_pass`只说明源转换、覆盖与落盘校验通过；供应商差异和每日特征缺口仍分别审阅。

2025-01-02十只证券的既有人工样例及精度比较只覆盖该样例，不能外推至全市场或全部历史。旧现金分红平移口径下的截图数值不适用于当前复权因子比值口径。每次真实年度运行的覆盖、差异和总耗时以`report_dir/YYYY/`中的本次报告为准。

## 时点模式

PIT 模式保留原 `i/d/code/name` 结构，`d` 仍为 11 列。分钟 OHLC、日汇总 OHLC、前收和 VWAP 的价格使用以下公式：

```text
PIT价格(t) = 原始价格(t) × adj_factor(t) ÷ adj_factor(t₀)
```

`t₀` 是本地该证券有效因子序列的首个日期，且必须不晚于交易日 `t`。因此 PIT 使用首因子锚定的因子比例，属于后复权式的逐日累积口径；它不使用最新因子锚点。`d` 中的成交量和成交额保持原始量额口径，不做复权。对应元数据为 `front_adjusted=false`、`adjustment_basis=daily_adj_divided_by_first_adj`、`adjustment_basis_uses_future_actions=false`。这描述的是本项目公式，不保证与同花顺等供应商的后复权序列完全一致。

i.post_close 保留当日完整 OHLC、前收、涨幅、振幅、VWAP、成交量额和 Tushare 每日指标及覆盖状态。上文的日行情、估值、换手率、量比、股本、市值、`daily_basic_coverage`、`daily_basic_available`、`turnover_source`、`metadata_source`、`tushare_status`、`features` 和 `features_schema_version` 均按各自原有类型、单位和精度移入该对象。盘中特征按交易日仅关联此前已可用的 `post_close`。前一交易日股本可用时计算分钟换手，缺分母时写 null。

名称要求生效日期和早于交易日的公开日期。行业和板块缺少可用时间证据时留空，`i.point_in_time_reference_withheld` 列出这些字段。`i.provider_revision_history_verified` 为 false，表示供应商未提供历史修订版本证据；PIT 复权公式不读取未来交易日因子，但当前保存的历史因子若被供应商追溯修订，仍不等同于当时版本快照。2026-12-11 全量相邻日收盘跳变扫描见[审计记录](adjacent-day-audit-20261211.md)。

| 时点模式字段 | 类型 | 说明 |
| --- | --- | --- |
| `i.post_close` | object | 日终特征容器。 |
| `i.adjustment_anchor_factor` | number | 逐股首个历史因子，替代旧模式的 `latest_adj_factor`。 |
| `i.daily_feature_availability` | string | `next_trading_day_or_later`。 |
| `i.provider_revision_history_verified` | boolean | 当前为 false，缺少供应商历史版本证据。 |
| `i.name_available_date`、`i.industry_available_date`、`i.sector_list_available_date` | string/null，可缺省 | 名称、行业和板块实际公开日期。 |
| `i.reference_only_fields`、`i.point_in_time_reference_withheld` | string[] | 前者按需出现，标出展示字段。后者记录未通过时点可用性检查的字段。 |
| `i.minute_turnover_status` | string | `estimated_prior_session_float_share` 或 `no_verified_intraday_share_denominator` 等实际状态。 |
| `i.minute_turnover_reference` | object，可缺省 | `source`、`trade_date`、`ts_code`、`cache_sha256` 为字符串，`float_share` 为数值（万股），`precision` 为整数，`mapping_file` 为可选字符串。 |
| `i.source_price_quality` | object，可缺省 | 精确指纹匹配到已确认的原始分钟行情异常时出现。包含 `status=quarantined`、原因、参考来源及参考 OHLC、原始分钟 SHA-256。分钟值保留源数据，不代表该日可用于训练或回测。消费者必须排除该证券日和跨越该异常日的收益窗口。 |

时点模式保留源文件中有交易日（当日成交量或成交额非零）的全部分钟行，包括当日首笔成交之前及之后的零成交分钟。若某证券全天成交量与成交额均为零，该证券日仍按既有规则跳过。


### Backfilled basic metadata

Fields in `i.reference_only_fields` are for display. Exclude those fields and the corresponding top-level name alias from intraday training. The source and reference date accompany each backfilled value.

### Point-in-time minute turnover

回测读取接口保留原日文件和 11 列分钟契约。`intraday_feature_minutes` 生成盘中特征视图。零量额分钟的 OHLC 用此前最后有成交分钟的收盘价填充，首笔成交前为 `null`，涨跌按视图内价格重算。这个视图的价格只作特征和估值，撮合独立读取原价和原始量额。`intraday_reference_features` 仅输出盘前已可用的名称、行业或板块字段。`i.post_close` 供下一交易日使用。

For point-in-time output, `d[10]` is `d[5] / i.minute_turnover_reference.float_share`, a percentage rounded half up to four decimal places with the current configuration. The denominator is the immediately preceding trading session's `daily_basic.float_share` in ten-thousand shares. A valid denominator with zero volume yields 0. Missing denominators yield null. `i.minute_turnover_reference` contains the source, trade date, size, lookup code, precision and cache hash. It includes the mapping filename if a BSE code alias was used. The status `estimated_prior_session_float_share` identifies estimates.

### Daily indicator repair

The repair writes numeric daily_basic fields only under `i.post_close`. It preserves existing non-null values, uses exact matching trading dates and codes, and records remaining null counts.

For `index_member_all:SW`, `in_date` is the membership effective date and does not prove when the classification was publicly available. Keep industry and sector values visible with source/effective-date metadata, list them in `i.reference_only_fields`, and keep them in `i.point_in_time_reference_withheld` unless a separate publication-date source is verified. End-of-year `bak_basic` references follow the same display-only rule.
