# 日文件推理数据契约

## 文件与版本

`target_dir/hs_quant_base_YYYYMMDD.json` 使用 UTF-8 JSONL。每行的唯一顶层键是六位代码字符串，保留前导零。值包含 `i`（对象）、`d`（分钟数组）、`code`（带交易所后缀的字符串）和 `name`（名称字符串兼容字段）。按行解析，按证券代码关联，文件行序可能因生成路径不同而变化。例如 `{"000001":{"i":{},"d":[],"code":"000001.SZ","name":"平安银行"}}` 仅展示外层结构。

本任务输出 `i.schema_version=2`。历史训练源文件采用 [schema 3](../minute_history/data-contracts.md)，其日终特征位于 `i.post_close`。schema 2 只投影下表所列日终指标，直接写入 `i`。已有例行文件与回刷文件都可能标为 schema 2，在线回刷特有的来源字段允许缺省。

## `i` 字段字典

| 字段 | JSON 类型 | 含义 |
| --- | --- | --- |
| `name` | string | 股票名称，缺可靠历史证据时可能为空字符串。 |
| `industry_name` | string/null | 行业名称。 |
| `sector_list` | string[] | 行业和板块列表。仅以行业构造的回退列表只代表该行业。 |
| `sector_list_source` | string/null | 板块来源标识。 |
| `sector_list_as_of_date` | string/null | 板块有效日或参考快照日期。 |
| `metadata_source` | string/null | 每日指标来源，例如 `tushare.daily_basic`、`tdxquant/eastmoney`。 |
| `total_mv`、`circ_mv` | number/null | 总市值、流通市值，亿元。 |
| `pe_ttm`、`pb_mrq` | number/null | 滚动市盈率、最近报告期市净率，倍。 |
| `turnover_pct` | number/null | 日换手率，百分数。 |
| `schema_version` | integer | 推理版固定为 2。 |
| `adj_factor` | number/null | 交易日因子。 |
| `adjustment_anchor_factor`、`adjustment_anchor_date` | number/null、string/null | 逐股首个历史因子的值与日期。旧 QFQ 回退使用的锚点另见逐日报告。 |
| `adjustment_weight` | number/null | 当日因子除以首因子。在线重建写出最多 12 位小数。原价约等于复权价除以权重，受输出及上游精度限制。 |
| `adjustment_offset` | number/null | 价格平移量，正常为 0。 |
| `adjustment_basis` | string/null | 正常值 `daily_adj_divided_by_first_adj`。 |
| `adjustment_basis_uses_future_actions`、`front_adjusted` | boolean/null | 正常 PIT 价两项均为 false。 |
| `adjustment_factor_status` | string（可缺省） | 缺因子的零成交证券标记为 `unavailable_for_zero_activity_security`。 |
| `minute_source`、`minute_price_source` | string（可缺省） | 分钟数据与价格来源，例如 `tdx_mac_raw`、`legacy_qfq_factor_rebase`。无成交旧记录标为 `legacy_zero_activity_placeholders`，价格来源为 `no_traded_minute_rows`。 |
| `minute_source_exception` | string（可缺省） | 在线源缺失时使用旧 QFQ 价格重基的说明。 |
| `minute_tdx_hosts_checked` | string[]（可缺省） | 已尝试的 TDX MAC 主机。 |
| `minute_turnover_status` | string（可缺省） | 重建路径使用 `estimated_prior_session_float_share` 或 `no_cached_prior_session_float_share`。 |
| `minute_turnover_reference` | object/null（可缺省） | `source`、`trade_date`、`ts_code`、`cache_sha256` 为字符串，`float_share` 为数字（万股），`precision` 为整数。 |

在线重建对旧市值从元换算为亿元，日指标最多 4 位小数，负的旧市值、估值和日换手值转为 null。离线迁移保留验收源的日指标值，由旧目标保留的无成交证券可带空 `d` 和空复权字段。推理投影省略历史源的 `reference_only_fields` 和公开时点证据。训练应从 schema 3 源读取这些证据，并按交易日和真实可用时间关联日终指标。

## `d` 的 11 列

| 下标 | 字段 | 类型 | 口径 |
| --- | --- | --- | --- |
| 0 | time | string | 中国市场本地分钟时间 `YYYYMMDDHHMMSS`。 |
| 1–4 | open、close、high、low | number | 按顺序为开、收、高、低，PIT 元，最多 4 位小数。 |
| 5 | volume | number | 成交量，手（100 股），不复权。Hermes 在线适配已归整到整数手，历史 PIT 迁移保留源小数。 |
| 6 | amount | number | 成交额，万元，不复权。Hermes 在线适配已舍入至 4 位小数。旧 QFQ 回退将元除以 10000，最多 6 位。 |
| 7 | range | number | 分钟高低价差，PIT 元，最多 4 位。 |
| 8 | pct_change | number | 分钟收盘价相对基准价的变化百分数，最多 4 位。 |
| 9 | price_change | number | 分钟收盘价减基准价，PIT 元，最多 4 位。 |
| 10 | turnover_pct | number/null | 分钟成交手数除以前一交易日流通股本（万股），结果直接表示百分数。缺可靠分母时重建写 null。 |

第 8、9 列的基准通常是上一分钟收盘。Hermes 在线路径首分钟使用该分钟开盘，离线 PIT 源首分钟写 0，旧 QFQ 回退沿用原记录基准。价格下跌可产生负值。历史 PIT 迁移逐字节保留已验收的 `d`。例行任务生成的已有日期需要结合其生产版本核对来源与空值语义。
