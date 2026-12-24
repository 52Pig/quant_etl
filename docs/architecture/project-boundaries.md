# 跨项目职责边界

本文件是 `quant_etl` 接手开发时的边界规范。股票关联关系和 Word2Vec 项目由三个仓库协作完成，数据、训练和回测必须按下表分工。

| 项目 | 负责内容 | 输入 | 输出 |
| --- | --- | --- | --- |
| `quant_etl` | 读取外部原始数据，执行 PIT 审计，生成事件篮子和训练数据视图 | PIT 行情、题材成员、交易日历 | JSONL 数据集、manifest、审计报告、拒绝记录 |
| `Hephaestus-Forge` | 读取已审计数据，训练模型并导出部署格式 | `quant_etl` 数据集和 manifest | checkpoint、ONNX、TensorRT Engine、训练报告 |
| `Atropos` | 读取 Engine，执行模型推理、候选生成和回测 | Engine、推理输入、PIT 回测行情 | 推理结果、候选结果、回测报告 |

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

详细任务设计见 [Issue #7 项目详细设计](../tasks/data_source/stock_relation/plans/issue-7-word2vec-project-implementation.md)。
