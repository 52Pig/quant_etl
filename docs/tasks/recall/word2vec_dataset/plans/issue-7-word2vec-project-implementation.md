# Issue #7 详细设计：按申万二级行业生成 Word2Vec 训练语料

## 1. 目标

从 `point-in-time` 分钟行情中生成股票关联关系训练语料。每个交易日、每个申万二级行业输出一行，只保留当日涨停的股票，并按股票首次涨停时间从早到晚排列。

示例：

```text
20250101_SW2_黑色家电\t000001.SZ,000002.SZ,600001.SH
```

这行表达的含义是：2025-01-01，申万二级行业“黑色家电”中，三只股票依次在当日涨停。排序越靠前，表示首次涨停越早。

`quant_etl` 只生成语料，不训练 Word2Vec，不保存词向量，不导出 ONNX 或 TensorRT Engine。

## 2. 输入数据

### 2.1 分钟行情

输入根目录由配置指定，当前为：

```text
D:/tool/dataset/source_data/quant_data/point-in-time
```

文件按日期保存，文件名类似 `hs_quant_base_20250101.json`。文件是 JSONL，每行一只证券，行对象以证券代码为顶层键。证券对象包含：

```text
code       证券代码
name       证券名称
i          日级元数据和交易日信息
d          分钟数组
```

分钟数组 `d` 使用现有 `minute_history` 契约。处理本任务只需要读取：

```text
d[n][0]  分钟时间戳，例如 20250101093100
d[n][2]  分钟收盘价 close
```

日级元数据至少需要：

```text
i.trade_date
i.post_close.pre_close
i.exchange
i.market
i.historical_name_status
```

涨停判断使用原始行情价格和当日收盘前价格，不使用 `i.post_close.daily_pct_chg` 反推涨停时间。

### 2.2 申万二级行业

申万二级行业直接读取每只证券对象的 `i.sector_list`，不再引入单独的行业映射文件。程序按现有 `sector_list` schema 识别其中的申万二级行业成员，并提取 `sw2_code` 和 `sw2_name`。文档不重新定义该字段的存储结构。

处理规则：

- 只接受 `source` 明确表示申万二级行业的成员。
- 只接受同时具备行业代码和行业名称的成员。
- `sector_list` 为空、缺少申万二级行业或存在多个申万二级行业时，记录拒绝原因，不生成该股票的样本。
- 不使用其他行业层级，不使用当前外部行业快照覆盖 `i.sector_list`。

行业信息和分钟行情来自同一份证券对象，按该文件对应的交易日使用。

## 3. 涨停识别

### 3.1 涨停价

涨停价由前收、市场规则和最小价格变动单位计算：

```text
limit_price = round_to_tick(pre_close * (1 + limit_ratio), price_tick)
```

`limit_ratio`、`price_tick` 和特殊证券规则放在配置中，不能写死在代码里。至少需要支持：

- 普通 A 股的涨停比例
- 科创板、创业板等不同交易板块比例
- ST 等特殊证券比例
- 新股上市阶段的特殊规则

如果证券无法确定适用规则、前收缺失或涨停价无法计算，则该证券记入拒绝统计，不参与当日语料。

### 3.2 首次涨停时间

按分钟时间升序扫描 `d`：

1. 取分钟收盘价 `close`。
2. 判断 `close >= limit_price - price_tolerance`。
3. 第一次满足条件的分钟时间作为 `limit_up_time`。
4. 同一证券后续再次封板不重复加入。

默认使用“分钟收盘价达到涨停价”作为涨停定义。是否要求成交量大于零、是否要求收盘价连续保持涨停，由配置明确。第一版建议只采用达到涨停价的首次分钟，避免引入额外的封板状态判断。

同一分钟出现多个证券涨停时，按证券代码升序作为稳定的并列排序规则。

## 4. 数据处理流程

整个任务可以由一个 `word2vec_dataset` 任务完成，内部按以下步骤执行。

### 步骤 1：读取交易日文件

- 根据起止日期枚举 `hs_quant_base_YYYYMMDD.json`。
- 每个文件只读取一次。
- 校验文件日期与 `i.trade_date` 一致。
- 记录文件 SHA-256、证券数和缺失文件。

### 步骤 2：处理证券分钟数据

对文件中的每只证券：

1. 读取证券代码、市场、前收和分钟数组。
2. 从 `i.sector_list` 提取申万二级行业代码和名称。
3. 计算适用的涨停价。
4. 扫描分钟数组，找到首次涨停时间。
5. 没有涨停的证券丢弃。
6. 有涨停的证券暂存为：

```text
trade_date, sw2_code, sw2_name, code, limit_up_time
```

### 步骤 3：按日期和申万二级行业分组

分组键为：

```text
(trade_date, sw2_code, sw2_name)
```

每组内按以下键排序：

```text
(limit_up_time, code)
```

排序后得到股票序列：

```text
[code1, code2, code3, ..., codeN]
```

不产生涨停股票，或涨停股票少于 2 只的行业不输出任何行。

### 步骤 4：写出语料

每个分组输出一行：

```text
{trade_date}_{sw2_code}_{sw2_name}\t{code1},{code2},{code3},...,{codeN}
```

行业名称中的制表符、换行符和逗号必须转义或替换，确保一行对应一个样本。

## 5. 输出文件

### 5.1 人工检查文件

```text
stock_relation.tsv
```

格式：

```text
sample_id<TAB>comma_separated_codes
```

例如：

```text
20250101_SW2_黑色家电\t000001.SZ,000002.SZ,600001.SH
```

该文件用于检查日期、行业、股票数量和排序结果。

### 5.2 Word2Vec 语料文件

```text
word2vec_corpus.txt
```

每行只保留股票代码，股票代码用空格分隔：

```text
000001.SZ 000002.SZ 600001.SH
```

行首的日期和行业是样本元数据，不能作为股票 token 参与训练。Forge 读取该文件时，每行作为一个 sentence，按配置的 `window`、`min_count` 和 `sg` 参数训练 Word2Vec。

因此，这种数据可以直接用于 Word2Vec 训练，但实际喂给 Word2Vec 的内容应是 `word2vec_corpus.txt` 的股票代码序列，而不是包含日期和行业前缀的原始 TSV 行。

### 5.3 运行报告

```text
manifest.json
report.json
```

`manifest.json` 至少记录：

```text
dataset_version
start_date
end_date
source_files
source_fingerprints
sector_list_source
sector_list_schema_version
limit_rule_version
sample_count
token_count
industry_count
```

`report.json` 至少记录：

```text
input_file_count
input_security_count
mapped_security_count
limit_up_security_count
sample_count
no_limit_up_count
missing_industry_count
missing_pre_close_count
invalid_limit_rule_count
```

### 5.4 目录组织

单日样例用于人工检查，按日期单独存放：

```text
output/word2vec_dataset/sample/20000104/
    stock_relation.tsv
    word2vec_corpus.txt
    report.json
```

正式全量训练集使用一个聚合目录，Forge 只需要读取一个 corpus 文件：

```text
output/word2vec_dataset/2000_2025/
    stock_relation.tsv
    word2vec_corpus.txt
    manifest.json
    report.json
    rejections.jsonl
```

`word2vec_corpus.txt` 按交易日升序写入，每行仍然对应一个交易日和一个申万二级行业。`stock_relation.tsv` 保留日期和行业元数据，供人工抽查。需要分片重跑时，分片文件放在临时 staging 目录，校验完成后再合并成正式聚合文件，不要求 Forge 遍历 6301 个日期目录。

## 6. 命令入口

建议保留一个任务和三个动作：

```powershell
python -m modules word2vec-dataset audit --config config/quant_etl.toml
python -m modules word2vec-dataset build --config config/quant_etl.toml
python -m modules word2vec-dataset validate --config config/quant_etl.toml
```

`audit` 只检查输入文件、`i.sector_list` 和涨停规则，不写正式语料。

`build` 执行完整流程，默认输出到 `quant_etl/output/word2vec_dataset/`。该目录由 `.gitignore` 忽略，不提交到 Git。输出目录已存在时拒绝覆盖。

`validate` 检查 TSV 和纯文本语料的一致性：每个 TSV 行对应一个 corpus 行，代码集合一致，代码顺序一致，manifest 中的计数与文件实际计数一致。

## 7. 验证要求

使用合成分钟数据测试以下场景：

- 一只股票在多个分钟达到涨停，只保留第一次时间。
- 同一行业的股票按首次涨停时间排序。
- 同一分钟涨停的股票按代码稳定排序。
- 当日没有涨停股票的行业不输出。
- 行业内只有 1 只涨停股票时不输出。
- 缺少申万二级行业映射的股票不输出并记录原因。
- 缺少前收或涨停规则不明确时拒绝该股票。
- TSV 的日期、行业和代码序列与纯文本 corpus 一致。
- 重复运行得到相同文件内容和 fingerprint。
- 输出目录存在时拒绝覆盖。

## 8. 与 Forge 的交接

`quant_etl` 交付：

```text
stock_relation.tsv
word2vec_corpus.txt
manifest.json
report.json
rejections.jsonl
```

Forge 只读取 `word2vec_corpus.txt` 和 `manifest.json`，完成 Word2Vec 训练、checkpoint 保存、ONNX 导出和 TensorRT Engine 导出。Forge 不重新读取分钟行情，也不重新计算涨停时间和行业分组。

Atropos 只读取 Forge 导出的 Engine，不读取本任务生成的原始语料。

## 9. 第一版明确不做的内容

- 不生成事件篮子。
- 不生成 ItemCF 共现文件。
- 不做复杂的成员版本图和跨事件窗口拼接。
- 不在 `quant_etl` 中实现 Word2Vec 训练。
- 不把日期或行业名称混入股票 token。
- 不用当前行业快照回填历史日期。
