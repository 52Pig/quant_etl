# Issue #7：按申万二级行业生成 Word2Vec 股票关联训练语料

## 总览

从 `point-in-time` 分钟行情生成股票关联关系训练语料。每个交易日、每个申万二级行业输出一行，只保留当日涨停股票，并按首次涨停时间从早到晚排列。

示例：

```text
20250101_SW2_黑色家电\t000001.SZ,000002.SZ,600001.SH
```

原始数据目录：

```text
D:/tool/dataset/source_data/quant_data/point-in-time
```

`quant_etl` 只负责读取分钟数据、识别涨停、匹配申万二级行业和生成语料。它不负责 Word2Vec 训练、模型导出、模型推理或回测。

## 需求

1. 按配置的起止日期读取 `hs_quant_base_YYYYMMDD.json` 分钟行情文件。
2. 从每只股票的分钟收盘价中识别当日首次涨停时间。
3. 直接从每只证券对象的 `i.sector_list` 读取申万二级行业代码和名称，只接受明确标记为申万二级行业的成员。
4. 按 `(trade_date, sw2_code, sw2_name)` 分组。
5. 每组内按 `(limit_up_time, code)` 排序，涨停越早的股票越靠前。
6. 没有涨停股票的行业不生成样本行。
7. 涨停股票数少于 2 只的行业不生成样本行，避免产生过短的训练序列。
8. 缺少行业映射、前收或涨停规则的股票不参与语料，并记录拒绝原因。
9. 生成便于人工检查的 TSV 和可直接被 Word2Vec loader 读取的纯文本 corpus。
10. 生成数据集 manifest 和运行统计，确保重复运行结果一致，禁止覆盖已有输出目录。

## 输出格式

### 人工检查文件

```text
stock_relation.tsv
```

格式：

```text
{trade_date}_{sw2_code}_{sw2_name}<TAB>{code1},{code2},...,{codeN}
```

### Word2Vec 语料

```text
word2vec_corpus.txt
```

每行只包含股票代码，使用空格分隔：

```text
000001.SZ 000002.SZ 600001.SH
```

日期和行业只作为样本元数据，不作为股票 token。Forge 将每行作为一个 sentence 训练 Word2Vec。

## 交付物

### 代码和入口

```text
src/modules/recall/word2vec_dataset/__init__.py
src/modules/recall/word2vec_dataset/pipeline.py
src/modules/cli.py 中的 word2vec-dataset 任务注册
```

命令入口：

```text
python -m modules word2vec-dataset audit --config config/quant_etl.toml
python -m modules word2vec-dataset build --config config/quant_etl.toml
python -m modules word2vec-dataset validate --config config/quant_etl.toml
```

### 配置和文档

```text
config/quant_etl.example.toml
docs/tasks/recall/word2vec_dataset/plans/issue-7-word2vec-project-implementation.md
```

### 数据产物

产物写入 `quant_etl/output/word2vec_dataset/`，该目录由 `.gitignore` 忽略，不提交到 Git。单日样例按日期存放，2000–2025 正式训练集使用一个聚合目录：

```text
stock_relation.tsv
word2vec_corpus.txt
manifest.json
report.json
```

正式全量目录：

```text
output/word2vec_dataset/2000_2025/
```

Forge 直接读取该目录下的 `word2vec_corpus.txt`，不遍历每个交易日目录。

### 验证交付

```text
tests/test_word2vec_dataset.py
CHANGELOG.md 中的 issue #7 记录
```

测试使用临时合成分钟数据，不访问原始数据目录、QMT、Tushare 或其他远程服务。

## 完成边界

本 Issue 的完成条件是：

- 分钟数据能够稳定转换为按交易日和申万二级行业分组的涨停股票序列。
- 股票序列按首次涨停时间排序。
- TSV 和纯文本 corpus 内容一致且可复现。
- manifest、运行统计和拒绝记录完整。

Word2Vec 训练、checkpoint、ONNX、TensorRT Engine、Engine 推理和回测属于 Hephaestus-Forge 与 Atropos 的后续交付，不计入本 Issue。
