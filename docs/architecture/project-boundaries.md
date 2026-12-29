# 跨项目职责边界

quant_etl 按 T 日在市 A 股逐日交付全市场特征、样本索引和监督，训练主表独立于召回。Hep 先用全市场预训练，再用 Atropos 冻结的历史召回池做专项微调对照。最终验证、测试和回测共用同日同池，最多 500 只选 20 只。排序全期数据按不可变清单发布。特征、在市名单、标签和视图分别锁定版本或指纹，换池由 Atropos 更新快照，Hep 重新验证适用范围，仅换模型复用原数据。详见[版本规则](../tasks/rank/ranker_inputs/runbook.md#数据版本规则)。

本规范适用于三个项目共同开发的召回、排序和仓位任务。Word2Vec 专用规定只适用于该模型。

| 项目 | 负责内容 | 输入 | 输出 |
| --- | --- | --- | --- |
| `quant_etl` | 读取外部原始数据，执行 PIT 审计，生成训练与无标签推理视图 | PIT 行情、题材成员、交易日历、历史在市清单、监督引用 | 版本化数据集、manifest、审计报告、拒绝记录 |
| `Hephaestus-Forge` | 读取已审计数据，训练模型并导出部署格式 | `quant_etl` 数据集和 manifest | checkpoint、ONNX、TensorRT Engine、训练报告 |
| `Atropos` | 读取 Engine，执行模型推理、候选生成和回测 | Engine、推理输入、PIT 回测行情 | 推理结果、候选结果、回测报告 |

## 排序一期交付

quant_etl 负责 2000–2025 全期、未切分的特征与样本清单。`manifest.json` 是全期入口。禁止预分训练集、验证集、测试集，禁止按可用交集缩短时间范围。Hep 按交易日划分并保存自己的索引。

每个生产项目只写自身根目录下的 `output/`。消费方按本机配置只读指定版本，校验验收状态、文件哈希和字段版本。生成文件不提交 Git。缺失或不匹配时停止，不扫描最新目录。既有原始行情与缓存不搬迁。

| 所属项目 | 仓库相对路径 | 用途 |
|---|---|---|
| Atropos | `output/rank_pipeline/pools/{pool_id}/manifest.json` | Atropos 内部使用，不是 ETL 输入 |
| Atropos | `output/evaluation_datasets/recall_rank_targets/v2/` | 五日监督与榜单，禁止推理读取 |
| quant_etl | `output/rank/temp/audits/ranker_inputs/{YYYYMMDD}/{run_id}/audit.json` | 当前已实现的核对报告 |
| quant_etl | `output/rank/datasets/{version}/features/` | 按日存储全市场 Parquet 特征 |
| quant_etl | `output/rank/datasets/{version}/manifest.json` | Hep 按清单读取共享特征、全市场索引及标签 |
| quant_etl | `output/rank/datasets/{version}/metadata/` | 行轴、日历、窗口、视图和验收证据 |
| quant_etl | `output/rank/datasets/{version}/targets/` | 监督隔离，禁止推理读取 |
| Hephaestus-Forge | `output/rank/{model_family}/{model_version}/runs/{run_id}/release_manifest.json` | 模型导出与发布 |
| Atropos | `output/rank_pipeline/{model_id}/runs/{run_id}/` | rank/ 归档预测及回测，evaluations/ 归档报告。不可据此反推排序前股票池 |

正式版本布局见[操作说明](../tasks/rank/ranker_inputs/runbook.md#输出目录)。审计命令不会签发数据集。共享特征每天只存一份，索引和监督独立版本化。首次克隆后由生产项目生成或恢复经校验的副本。

## quant_etl 边界

- 只处理数据，不实现 Word2Vec 训练循环、模型结构、负采样、向量保存或候选排序。
- 只消费配置指定的外部数据根目录，不把数据、缓存、manifest 或运行日志写入源码目录或提交到 Git。
- 题材成员必须具备有效期、首次可见时间、稳定证券 ID、来源和版本指纹。`reference_only` 或当前快照成员不能回填历史。
- 事件篮子、Word2Vec corpus 和 ItemCF 共现事实必须从同一份经过 PIT 审计的事件篮子派生。
- 任何审计失败、输入签名变化、版本冲突或未来信息风险都必须阻止发布。
- 交付给 Forge 的数据必须包含 dataset fingerprint、源文件 fingerprint、配置版本和验收状态。

## Forge 边界

- 只读取 `quant_etl` 已发布的数据集和 manifest，不从原始行情重新拼接训练事件。
- 负责数据切分、词表、训练配置、随机种子、checkpoint、ONNX 和 TensorRT Engine 导出。
- 不修改 `quant_etl` 数据集。训练产物必须记录数据集 fingerprint、代码版本、配置版本和导出校验结果。

## Atropos 边界

- 只加载 Forge 交付的 Engine 和发布清单，不加载训练 checkpoint 或训练语料。
- 负责推理、候选生成、统一回测、成本和交易约束模拟，以及回测报告。
- 不启动训练，不在回测命令中调用 `quant_etl`，不从当前成员名单倒推历史成员。
- 回测报告必须记录 Engine fingerprint、推理输入 fingerprint、行情输入 fingerprint 和回测配置。

## 交接规则

1. `quant_etl` 只有在 `acceptance.json` 为通过状态后才能交付数据集。
2. Forge 必须在训练 checkpoint、ONNX 和 Engine 清单中写入数据集 fingerprint。
3. Atropos 加载 Engine 前必须校验 Engine 清单和推理配置，不能按文件名猜测版本。
4. 任一项目发现输入、字段、版本或时点语义不一致，停止下游流程并记录阻塞原因。
5. 三个项目的测试使用各自的临时 fixture。测试不能依赖另一个项目的工作区私有文件或运行中的服务。

详细任务设计见 [Issue #7 项目详细设计](../tasks/recall/word2vec_dataset/plans/issue-7-word2vec-project-implementation.md)。
