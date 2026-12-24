# Issue #7：股票关联关系与 Word2Vec 训练数据集

## 总览

为 Atropos 二期 `R-24` 提供可审计的股票关联关系训练数据。原始数据来自：

```text
D:/tool/dataset/source_data/quant_data/point-in-time
```

`quant_etl` 只负责数据读取、PIT 审计、事件篮子生成、Word2Vec 训练视图生成和数据产物校验。它不负责 Word2Vec 训练、模型导出、模型推理或回测。

项目职责边界如下：

| 项目 | 负责内容 | 输入 | 输出 |
| --- | --- | --- | --- |
| `quant_etl` | 生成经过 PIT 审计的共享事件数据和训练视图 | PIT 行情、题材成员关系、交易日历 | 事件篮子、Word2Vec corpus、ItemCF 共现事实、manifest、审计报告 |
| `Hephaestus-Forge` | 加载训练视图并训练模型，导出部署模型 | `quant_etl` 数据集及 manifest | checkpoint、ONNX、TensorRT Engine、训练报告 |
| `Atropos` | 加载 Engine 做模型推理、候选生成和回测 | Engine、推理输入、回测行情 | 推理结果、候选结果、回测报告 |

三个项目之间通过带 fingerprint 的文件契约交接，不能跨边界读取对方的源代码、训练中间状态或私有运行目录。

## 需求

1. 读取配置指定的 PIT 行情根目录，初始范围为 `2021-01-01` 至 `2025-12-31`。
2. 接收具有有效期、首次可见时间、稳定证券 ID、来源和版本指纹的题材成员 PIT 数据。
3. 对题材成员、行情日期、证券状态、成员版本和数据源哈希进行审计。
4. 按冻结的触发条件生成题材交易日事件篮子，只写入当日满足条件的股票。
5. 从同一事件篮子生成 Word2Vec 有序上下文序列和 ItemCF 共现事实视图。
6. 严格禁止使用当前成员名单回填历史，禁止使用未来标签选择成员、阈值或事件篮子。
7. 生成可复现的 manifest、审计结果、拒绝记录和验收状态。
8. 输入审计不通过时停止发布，不能用空值、当前值或默认成员绕过阻塞。
9. 输出目录已存在时拒绝覆盖，构建过程支持有界执行、进度记录和签名校验恢复。

## 交付物

### 代码与入口

```text
src/modules/data_source/stock_relation/__init__.py
src/modules/data_source/stock_relation/pipeline.py
src/modules/cli.py 中的 stock-relation 任务注册
```

命令入口：

```text
python -m modules stock-relation audit --config config/quant_etl.toml
python -m modules stock-relation build --config config/quant_etl.toml
python -m modules stock-relation validate --config config/quant_etl.toml
```

### 配置、契约和操作文档

```text
config/quant_etl.example.toml
docs/tasks/data_source/stock_relation/data-contracts.md
docs/tasks/data_source/stock_relation/runbook.md
docs/tasks/data_source/stock_relation/plans/issue-7-word2vec-project-implementation.md
```

### 数据产物

产物写入配置指定的外部目录，不进入 Git：

```text
theme_members_audit.json
theme_event_baskets.jsonl
word2vec_corpus.jsonl
itemcf_cooccurrence.jsonl
rejections.jsonl
progress.json
manifest.json
acceptance.json
```

### 验证交付

```text
tests/test_stock_relation.py
CHANGELOG.md 中的 issue #7 记录
```

测试使用临时合成数据，不访问 `D:/tool/dataset`、QMT、Tushare 或其他远程服务。

## 完成边界

本 issue 的完成条件是数据集和审计产物可以被 Forge 以 fingerprint 方式稳定消费。模型训练效果、ONNX/Engine 导出、Engine 推理和 Atropos 回测属于后续项目交付，不计入 `quant_etl` issue 的完成条件。
