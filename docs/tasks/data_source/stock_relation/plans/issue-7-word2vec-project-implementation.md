# Issue #7 项目详细设计：股票关联关系与 Word2Vec 数据集

## 1. 设计目标

本任务建立从 PIT 原始行情和题材成员关系到 Word2Vec 训练数据的可审计数据链路。数据链路只在 `quant_etl` 内实现，产物通过文件契约交给 Hephaestus-Forge。

```text
PIT 原始文件
    -> 输入审计
    -> PIT 题材成员过滤
    -> 题材交易日事件篮子
    -> Word2Vec corpus / ItemCF 共现事实
    -> manifest 与验收报告
    -> Hephaestus-Forge 训练与 ONNX/Engine 导出
    -> Atropos Engine 推理与回测
```

## 2. 项目职责

### 2.1 quant_etl

负责读取外部数据、字段转换、PIT 过滤、触发条件计算、事件篮子、训练视图、哈希、manifest、拒绝记录和验收。

不负责模型结构、训练循环、负采样、向量学习、ONNX 导出、TensorRT 构建、推理服务或回测。

### 2.2 Hephaestus-Forge

负责加载 `quant_etl` 发布的 `word2vec_corpus.jsonl` 和 manifest，按冻结的时间切分与配置训练 Word2Vec 模型，保存训练 checkpoint，并导出 ONNX 和 TensorRT Engine。

Forge 必须记录数据集 fingerprint、训练配置、代码版本、随机种子、词表版本和导出校验结果。Forge 不能修改 `quant_etl` 数据集，也不能从原始行情重新拼接事件。

### 2.3 Atropos

负责加载 Forge 交付的 Engine，执行候选生成和回测，读取推理输入和 PIT 回测行情，输出候选结果和回测报告。

Atropos 不启动训练、不加载训练 checkpoint、不读取 Word2Vec 训练中间文件，也不在回测命令中调用 `quant_etl`。

## 3. 输入设计

### 3.1 原始行情

输入根目录由 TOML 配置传入：

```text
D:/tool/dataset/source_data/quant_data/point-in-time
```

当前目录按年份保存 `hs_quant_base_YYYYMMDD.json` 文件。读取器必须识别 `i` 元数据和 `i.post_close` 日级字段，并保留源文件 SHA-256。分钟数组 `d` 只作为源文件完整性的一部分，不得把盘中未来字段带入交易日事件计算。

日级记录需要能够提供：

```text
trade_date, symbol, open, high, low, close, volume, amount,
adj_factor, is_suspended, listed_at, delisted_at
```

字段缺失、单位不明、日期不合法、证券代码不稳定或状态无法解释时，证券日进入拒绝记录。

### 3.2 题材成员

成员来源必须能提供：

```text
theme_id, symbol, valid_from, valid_to, first_seen_at,
source_id, revision_id, source_fingerprint, mapping_quality
```

`valid_from <= trade_date < valid_to` 且 `first_seen_at <= trade_date` 时才允许参与事件篮子。当前样例中若 `sector_list` 被标记为 `reference_only_fields` 或 `local_reference_snapshot; not_point_in_time`，只可用于覆盖诊断，不能作为正式成员输入。

### 3.3 触发配置

触发条件必须配置化且版本化。构建前冻结：

- `trigger_type`
- `threshold_version`
- 走强阈值和计算公式
- 主题最小、最大成员数
- 最小触发数量
- 训练起止日期

程序不能根据未来标签或模型结果修改这些值。

## 4. 中间数据契约

### 4.1 题材成员审计

审计结果按主题、证券和日期记录有效关系、缺失字段、重叠有效期、代码映射冲突、来源指纹和拒绝原因。审计结果必须区分：

- `accepted_pit`
- `reference_only`
- `missing_effective_time`
- `missing_first_seen`
- `missing_stable_symbol`
- `revision_conflict`
- `source_unavailable`

任何正式事件篮子只允许消费 `accepted_pit`。

### 4.2 事件篮子

每行表示一个题材在一个交易日的走强事件：

```text
trade_date
theme_id
members_asof
trigger_type
trigger_threshold_version
triggered_symbols
member_revision_fingerprint
feature_cutoff
source_fingerprint
```

`triggered_symbols` 必须稳定排序并去重。没有触发股票的题材不写事件篮子。主题规模超过上限、触发数量不足或成员版本不完整时写入 `rejections.jsonl`。

### 4.3 Word2Vec corpus

从事件篮子逐行派生：

```text
sequence_id
trade_date
theme_id
tokens
event_fingerprint
```

每个事件篮子只生成一条序列。`tokens` 是稳定排序后的触发股票集合。不同日期和不同题材不得隐式拼接。模型侧如果需要窗口跨事件训练，必须在 Forge 配置中显式声明，并保留 `sequence_id` 边界。

### 4.4 ItemCF 共现事实

从同一事件篮子派生有序股票对：

```text
trade_date
theme_id
source_symbol
target_symbol
event_fingerprint
```

该视图用于 ItemCF 基线和 Word2Vec 增量对照，不能重新从另一份原始数据构建。

## 5. 运行产物和版本

所有产物先进入 staging，完成验证后原子发布。正式输出存在时拒绝覆盖。

`manifest.json` 必须包含：

```text
dataset_version
source_root
source_fingerprints
membership_fingerprint
start_date
end_date
trigger_type
trigger_threshold_version
minimums
theme_size_cap
event_count
sequence_count
cooccurrence_count
missing_reason_counts
```

Forge 训练入口必须把 `dataset_version` 和 `source_fingerprints` 写入 checkpoint 与 ONNX/Engine 发布清单。Atropos 加载 Engine 时校验 Engine 的训练数据 fingerprint 与推理配置要求，不能只按文件名加载。

## 6. 分阶段实施与审核

每个阶段都要有明确状态。状态只能按 `PENDING -> RUNNING -> PASSED` 或 `PENDING -> RUNNING -> BLOCKED/FAILED` 变更，不能用“生成了文件”代替通过。

### 阶段 0：需求和边界确认

**执行**

- 确认 `quant_etl`、Forge、Atropos 三方职责。
- 确认训练区间、输入根目录、成员来源和触发配置。
- 创建配置模板和任务文档。

**审核证据**

- 配置模板结构审阅通过。
- 三方输入输出字段表审阅通过。
- 未出现训练代码进入 `quant_etl` 或 Atropos 的情况。

### 阶段 1：原始 PIT 文件审计

**执行**

- 扫描日期目录和日文件。
- 检查文件命名、JSON 结构、交易日、证券代码、单位、日级字段和源哈希。
- 记录缺失、重复和不一致文件。

**审核证据**

- `market_input_audit.json`
- 输入文件清单和 SHA-256
- 日期覆盖和证券日计数
- 非零退出码或 `PASSED` 状态

### 阶段 2：题材成员 PIT 审计

**执行**

- 检查成员有效期和首次可见时间。
- 检查稳定证券 ID、版本链和来源指纹。
- 统计每个交易日、主题和证券的覆盖情况。
- 对 reference-only、当前快照和冲突关系拒绝入库。

**审核证据**

- `theme_members_audit.json`
- `rejections.jsonl`
- 缺失和拒绝原因统计
- 由数据负责人确认是否具备 2021–2025 PIT 覆盖

若该阶段未通过，后续阶段停止，R-24 状态保持 `data_audit_pending`。

### 阶段 3：事件篮子构建

**执行**

- 读取已通过审计的成员和日级行情。
- 按冻结触发条件计算当日走强成员。
- 稳定排序、去重并写入事件 fingerprint。
- 对主题规模、触发数量和状态缺失进行拒绝分类。

**审核证据**

- 随机抽样人工复核事件篮子中的成员有效期和日级触发字段。
- 同一输入重复运行的事件数量、顺序和哈希一致。
- 事件篮子不含未来成员或未来字段。

### 阶段 4：训练视图构建

**执行**

- 从事件篮子生成 `word2vec_corpus.jsonl`。
- 从同一事件篮子生成 `itemcf_cooccurrence.jsonl`。
- 检查 sequence、event fingerprint 和源 fingerprint 的一一对应关系。

**审核证据**

- corpus 行数与有效事件篮子数量一致。
- tokens 稳定排序，无重复、空 token 或未触发成员。
- ItemCF 事实与 corpus 引用同一事件 fingerprint。

### 阶段 5：正式发布

**执行**

- 生成 manifest、progress、acceptance。
- 独立 validate 通过后原子发布。
- 将数据集 fingerprint 交给 Forge。

**审核证据**

- `acceptance.json` 为 `PASSED`
- manifest 哈希与实际文件一致
- 输出目录不存在覆盖写入
- 进程已退出，未留下任务所属的后台进程

### 阶段 6：Forge 训练和导出

该阶段不在本 issue 实现，只规定交接审核：

- Forge 校验 corpus 和 manifest fingerprint。
- Forge 训练并保存 checkpoint。
- Forge 导出 ONNX 和 TensorRT Engine。
- Forge 发布模型清单，记录数据集版本、代码版本、配置、词表和导出校验。

### 阶段 7：Atropos 推理和回测

该阶段不在本 issue 实现，只规定交接审核：

- Atropos 校验 Engine 清单和推理配置。
- Atropos 只加载 Engine，不加载 checkpoint 或训练语料。
- Atropos 生成候选和回测报告，报告记录 Engine fingerprint、输入行情 fingerprint 和回测配置。

## 7. 测试策略

测试放在 `quant_etl/tests/test_stock_relation.py`，只使用临时合成数据，覆盖：

- 成员有效期边界和首次可见时间
- reference-only 成员拒绝
- 未来成员拒绝
- 重复成员和稳定排序
- 主题规模上限和最小触发数量
- 事件、corpus、ItemCF fingerprint 关联
- manifest 哈希校验
- 已有输出拒绝覆盖
- 输入签名变化拒绝恢复
- 有界超时和失败退出

验收命令：

```powershell
.\.venv\Scripts\python.exe -W error::ResourceWarning -m unittest discover -s tests -v
.\.venv\Scripts\python.exe -m compileall -q src tests
.\.venv\Scripts\python.exe -m ruff format --check .
.\.venv\Scripts\python.exe -m ruff check src tests
```

## 8. 风险和停止条件

- 没有可追溯的题材成员有效期和版本链时，停止数据集发布。
- 现有 `sector_list` 仅为 reference-only 时，不能将其转换成 PIT 成员。
- 触发条件未冻结时，不能开始正式构建。
- 输入文件或成员来源哈希变化时，不能继续旧 staging。
- 生成文件但缺少 manifest、验收状态或 fingerprint 时，不得交给 Forge。
- Word2Vec 只复现 ItemCF 候选时，模型侧停止扩大复杂模型范围，按 Atropos 二期需求进行独立增量评估。

## 9. 交付检查表

- [ ] `quant_etl` issue 需求和交付物已审核
- [ ] PIT 行情输入审计通过
- [ ] 题材成员 PIT 审计通过
- [ ] 触发条件和阈值版本冻结
- [ ] 事件篮子生成并验证
- [ ] Word2Vec corpus 生成并验证
- [ ] ItemCF 共现事实生成并验证
- [ ] manifest、rejections、progress、acceptance 完整
- [ ] Forge 完成训练、ONNX/Engine 导出和模型清单
- [ ] Atropos 完成 Engine 推理和回测报告
