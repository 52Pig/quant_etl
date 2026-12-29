# 排序一期分钟输入对账

## 输出目录

```text
output/rank/
├── datasets/
│   └── r1_20000104_20251231_001/       # 正式版本示例，尚未签发
│       ├── manifest.json               # Hep 唯一入口
│       ├── features/YYYYMM/YYYYMMDD/   # rows.csv 和按日 Parquet
│       ├── targets/y003/YYYYMMDD/      # labels.parquet
│       └── metadata/
│           ├── files.jsonl
│           ├── groups.csv
│           ├── supervision.csv
│           ├── schema.json
│           ├── calendar.csv
│           ├── views/H.json
│           ├── universe/u002/YYYYMMDD/ # securities.csv 和各族 *_ref.npz
│           └── audit/                  # 版本验收证据
└── temp/
    ├── pilots/                         # 小样与检查点
    └── audits/                         # 独立对账
```

正式版本只引用版本内相对路径。每日特征包括 daily、intraday、liquidity、market 和可选 extra 分族，保留 lineage.jsonl 与 missing.csv。训练和历史回测共用按日分片，不另存训练集或逐日推理副本。临时诊断脚本也放在 temp 下。试制包保留原内部布局，不能用于正式训练。

### 历史起点小样

```powershell
quant-etl ranker-dataset --step history-sample --days 60 --run origin_check
quant-etl ranker-dataset --step history-audit --run origin_check
```

在 `output/rank/temp/pilots/<run>/` 从 2000-01-04 起试制 60–252 日。按月保存检查点，使用同卷硬链接避免重复保存特征。特征阶段中断可用相同参数重跑，核验输入与分片哈希并通过日摘要恢复滚动状态。历史不足的窗口左侧填 (-1,-1)，禁止未来补齐。监督单独读取最多 10 个后续交易日，不加入输入窗口。核对完成后最后移入 pilot/train，入口为 pilot/train/manifest.json。仅小样采用 20 GiB 最低余量，正式预留规则不变。检查点 months/ 只用于特征恢复，确认完整清单后可移除。

配置 tasks.ranker_dataset.listing_calendar 指向 000001_SH.jsonl.gz，listing_days_sha256 固定 2000 年前按顺序排列、以 LF 分隔且末尾无换行的 YYYYMMDD 哈希。只用于计算上市日龄。历史名称必须在当日已生效并已可见。2000–2019 成交核验使用逐文件校验的 PIT 收盘字段，按权重还原至分，昨收缺失只允许连续交易日且权重相同的前收。2020 年后沿用原状态表与日行情。记录原指数与当前文件哈希差异。试制不等于全量通过。

### 全市场训练与每日推理

Hep 在全市场预训练之后，直接用 Atropos 的冻结历史池索引做专项微调及同池对照。ETL 不读取名单、不按池筛样本、不复制特征。

2000–2025 按 T 日当时在市的全部 A 股建样本，记当日数量为 U。按历史上市、退市和代码变更时点重建，禁止拿今天的名单回填，禁止固定为 500 或 5,000。每个交易日和稳定证券 ID 唯一。保留未召回、后来退市、停牌、ST、预热不足和缺行情的在市行。另列 T 日资格、缺失原因和各任务监督掩码。无资格、未知或未成熟不自动作负例。缺历史证券主表时报告缺口，禁止以有行情或有标签的股票代替全市场。

- 主交付为全市场特征、窗口引用、三期限分类和全市场 v2 榜单监督。先冻结全市场行轴，再按日期与证券 ID 左连接监督。metadata/groups.csv 不依赖召回，未提供任何候选文件也能独立签发和训练。
- 历史回测由 Atropos 受限适配层按 T 日投影无标签视图，不落盘。不接收召回文件、名单或池版本。视图绑定当日全市场证券表、窗口索引、只读特征分片、字段视图、截至 T 的日历和文件哈希。无需复制特征或等待标签。Atropos 独立按信号日和稳定证券 ID 映射候选，换通路、调预算或重排候选均不重建特征。
- 逐日验收全市场主键与独立 PIT 在市清单双向差集均为空，报告 U、有效监督数、缺失数和推理行数。构造 U=5,200、M=500 的测试日，必须保留 5,200 行和全部 4,700 行未入池样本。删除或替换召回文件后，全市场特征、标签、样本顺序与训练及推理指纹必须完全相同。

全市场契约 atropos.ranker.v2。相对 output/rank/datasets/{version}/，metadata/groups.csv 列为 signal_date,as_of,universe_id,universe_count,universe_fingerprint,universe_path,target_path。metadata/universe/u002/YYYYMMDD/securities.csv 按稳定 ID 升序，列为 row_idx,signal_date,security_id,symbol,as_of,eligible_t,reason。相邻存放日线、日内、流动性和市场引用。targets/y003/YYYYMMDD/ 下的 labels.parquet 逐行对齐证券表，按列加载成标签、有效性和成熟时刻三个内存数组，形状均为 [U,4]，依次为 1、5、10 日分类和 v2 标准榜。历史回测仅向推理进程提供截至 T 的特征、证券轴、窗口引用、视图与日历前缀。禁止传递完整版本清单、监督及全期统计。实时推理另行验收。

### 磁盘与保留

共享特征、证券行轴和窗口索引按不可变分片仅存一次。训练和历史回测引用同一份，禁止按模型、时间折或召回通路复制。标签统一写 labels.parquet（ZSTD），按日按列读取，不再同时落 CSV 和 NPY 标签副本。监督缺失、成熟时间与审计字段必须保留。分片校验通过后即释放本次构建临时缓冲与中间文件。

运行前按早中晚年度真实样片估算新增压缩分片、文件系统分配开销、临时写入、检查点、导出和报告的同时在盘峰值。按卷合并并发任务预算，默认预留 max(20 GiB, 卷容量的 5%)。剩余空间不足以覆盖峰值和余量时拒绝启动。每个分区、保存点和导出前复核，低于余量时安全停止，不删除其他任务文件腾空间。只自动回收本次运行拥有、已关闭、可重建且无引用的临时文件。历史产物清理前按清单依赖列出路径、大小和保留理由，确认后执行。

### 数据版本规则

目录 {version} 对应独立的全市场 dataset_version。训练清单不引用任何召回文件。

| 变化 | 应更新的版本与文件 |
|---|---|
| 只改网络、随机种子、训练折或使用已交付视图中的有序列子集 | 沿用数据集。Hep 冻结列名、顺序、掩码和投影哈希，推理按同一投影加载 |
| 召回策略或名单变化 | quant_etl 不执行任何生成、改版或映射，由 Atropos 独立处理 |
| 改目标公式、成熟规则或修订标签 | 新 label_version 和数据集。重建监督及可用时刻，保持无标签输入隔离 |
| 改特征公式、来源或历史修订 | 新 feature_version 和数据集。重算受影响分片及后续滚动、递推依赖。字段类型、单位或语义变化另升 feature_schema_version |
| 新增视图或改变视图定义 | 新数据集，view_sha256 取视图文件原始字节的 SHA-256。已有列只更新映射，缺列须先发布新特征 |

共享分片按文件清单引用原不可变路径，复用前核验行轴、来源、时点、语义和文件哈希。发布前按早中晚年度真实样片估算新增分片、索引、临时文件和保留版本的磁盘峰值，空间不足停止。先在同卷临时目录校验全期，再原子重命名到未使用的版本目录。禁止原地修改、覆盖或删除仍被引用的分片。回滚时成套切回旧清单及预期指纹，不拼接不同版本的文件。

本命令的单日或重叠区间检查独立于 2000–2025 全期交付。生产清单示例为 `output/rank/datasets/r1_20000104_20251231_001/manifest.json`，包含三类样本切分前的全部交易日。

下一步交付遵循[排序数据契约](../../../architecture/project-boundaries.md)。当前命令仅做输入核对，没有生成训练分片或每日推理包。

完成核对后将结果原子发布到 quant_etl 根目录下的 `output/rank/temp/audits/ranker_inputs/YYYYMMDD/{run_id}/audit.json`，每次新建运行目录。标准输出另含 report_path。status 为 matched 或 mismatch，后者保留报告并返回非零。解析失败不发布。该报告仅供排查，未来数据集交付目录另设为 `output/rank/datasets/`。所有运行产物均由 Git 忽略。

运行 `quant-etl ranker-inputs --date 20251231 --replay`。每次只处理一个信号日，使用 TOML 中 tasks.inference_history 的 pit_dir、pit_report_dir、target_dir 和 max_runtime_seconds，协作式超时上限 180 秒。无需新增配置。源文件只读。

历史端须通过年度验收、当日 SHA256 和记录数校验。按带交易所代码匹配 schema 3 和 schema 2。检查复权标记、锚点、时间顺序、非负数值。仅比较 d 前七项，量从手转股，额从万元转元。权重单独比较。空数组占位单列计数，不当作可用样本。日终字段、行业和监督标签不进入分钟投影。

标准输出为单个 JSON。compared 是共同非空证券数，missing、extra、minute_diff、weight_diff 分别列出缺失、多余、分钟不一致、权重不一致的代码。输入摘要记录两端 SHA256。任一差异返回非零；结构或验收异常直接失败。

可选 --replay 在临时副本调用 inference_history.convert，从已验收 PIT 投影出同日 schema 2，再以相同规则核对，结果放在 offline_replay，退出时删除副本。原始差异仍触发失败。该实验只说明历史重建是否可行，不能代替真实到达时间、未来实盘分区、完整分钟覆盖或最终模型特征验收。

[实施计划](plans/issue-11-ranker-inputs.md) · [验证记录](../../../changes/issue-11.md)

## 120 日试制

在仓库根目录用 Python 3.9 环境执行 `python -m pip install -r requirements.txt`。本地 TOML 的 tasks.ranker_dataset.dependencies 指向包含 trade_cal、stock_basic 和 bse_mapping 的历史依赖目录，targets 指向 Atropos 标准 v2 根，output 使用本仓库 output/rank。沿用 tasks.inference_history 的 pit_dir 和 pit_report_dir。原始输入只读。

```powershell
quant-etl ranker-dataset --run sample_001 --step features --days 120
quant-etl ranker-dataset --run sample_001 --step audit
```

features 按日历取末尾 60 至 252 个信号日及前 260 日，双进程提取，暂存目录在退出时清理。预热末尾 59 日也保存特征供首日引用。交易日切换时保留滚动状态，遏制跨证券串行。日线 251 列、日内 18 列、流动性 30 列、市场 4 列。日内 48 个五分钟桶，全天占比只允许收盘后使用。18 点为试制截止假设，不能当作历史到达证据。按冻结的 PIT 状态变化表向后查找 T 日及以前最新状态，未知单列。日线部分字段做截面去极值、去均值、标准化和分位数。行业归属按下方 f003 规则执行。

audit 从同一运行读取特征，核对窗口、训练监督和推理入口。二次运行须换新名称。退出码 0 仅表示诊断程序完成。试制包固定为 unverified，禁止手工改状态。工作目录为 `output/rank/temp/pilots/{run}/`。

| 路径 | 内容 |
|---|---|
| shared/f003/ | 日历、列清单及按日共享的 Parquet |
| pilot/universe/u002/ | 按日证券行轴及窗口引用，缺失为 [-1,-1] |
| pilot/views/H.json | 有序列投影 |
| pilot/inference/YYYYMMDD/ | 当日无标签入口，禁止依赖监督或训练目录 |
| pilot/targets/y003/ | 唯一标签表。五日直接读取 v2，其他期限独立按日行情快照和交易规则重建买卖状态，缺证据保留未知 |
| pilot/train/ | 全市场日索引、清单、掩码统计。observed_hits 为原始诊断值，valid_count 为按交易日历已成熟且可判定的样本数 |
| pilot/audit/ | coverage、sources、parity、leakage_tests、readback、capacity、acceptance。未对账项不标通过 |

五日未成熟时仍独立计算到期的一日任务。试制的 missing.csv 目前为逐列汇总，lineage 为日级摘要。正式交付仍需单元缺失原因、完整列字典、可用时间及修订链、独立历史在市清单和全期峰值验证。当前命令没有全期签发功能。

### 第二次试制

本机结果在 `output/rank/temp/pilots/issue11_120_r2/`。复用首轮不可变特征和窗口引用，单独生成 u002、y002。配置 market_snapshot 指向有 daily_market 与 point_in_time_status.csv 的冻结目录，status_sha256 独立锁定状态表。特征进程不读取 v2 清单。监督进程另按 v2 输入哈希核验 5,925 个日行情文件。入市年龄按上市日起已过的交易日数计算。监督用 T+1 最高价与 T+2、T+5、T+10 收盘价，未知状态屏蔽，五日直接复用标准值。命令 `quant-etl ranker-dataset --step parity --days 120 --run parity_sample` 将复权差异和还原到分后的报价、量额差异分开写入 temp/audits。该对账未授权对线上价格自动换锚。

### f003 与 y003

历史训练数据独立构建。实时推理原始数据重跑后再单独对账，`live_parity=deferred` 不阻塞历史数据生成，也不代表实时推理验收通过。

1、5、10 日标签按交易所日历分别在 T+2、T+5、T+10 收盘成熟，完整 v2 榜单按 T+5 收盘成熟。无需标签文件生成时间凭证。未知或未成熟任务屏蔽，Hep 按每折截止时刻再次逐任务屏蔽。成交受阻的有效负例保留。日历只决定监督成熟，不改变任何特征的可见时点。

流通市值估算值 `float_cap_est_yi`（亿元）取 `i.minute_turnover_reference.float_share`（万股，须匹配证券及上一交易日，北交所仅允许映射表确认为同一证券的新旧代码）乘以 `d` 收盘价按 `i.adjustment_weight` 还原至分后的原价，再除以 10000。当日 `i.post_close.circ_mv` 标记次日或更晚可用，不直接读取。股本变动日估算可能有偏差，推理侧缺同源股本时屏蔽，禁止切换总市值。

从 `i.sector_list` 取唯一 `SW2:` 申万二级标签，样本为名称。按 T 日成员对 `d` 派生的 1/5/20 日收益、20 日波动取同行等权均值，另算上涨比例、成交额合计和个股相对收益。排除自身，至少 10 只有效同行。历史训练使用 T 日文件中生效日不晚于 T 的唯一 SW2 标签，包括标为仅供参考且缺首次可见日期的记录。若有可见日期，须早于 T。缺少生效日、日期无效、归属冲突或明确晚到时屏蔽相关列。遇到 `local_reference_snapshot; not_point_in_time` 时忽略快照内容，从 `minute_history_dependencies/index_member_all/*.json.gz` 按交易所证券代码和 `in_date ≤ T ≤ out_date` 重建 SW2，退出日为空表示尚未退出。相同名称的重复记录合并，多个名称或多个非空二级代码冲突时屏蔽。不得用最新成员回填。历史修订未核实，结果需披露这一假设。在 pilot/audit/sources.jsonl 的 exposures 内核对 float_cap_valid、sw2_dated、sw2_admitted 和 sw2_peer_valid，training_features 记录分列有效数与均值，逐证券特征写入 daily.parquet。行业去均值要求组内至少 10 只，规模及联合残差要求至少 30 只有效样本，规模暴露用估算流通市值的自然对数。

审计记录的 `sw2_recovered` 为当日由进出记录恢复的数量，`sw2_membership_sha256` 固定实际使用的成员投影。`readback.json` 的 `sw2_valid_by_feature` 核验 9 个同行指标、10 个行业残差和 10 个联合残差。分钟开盘或收盘超出高低区间时整分钟置空，所属桶及依赖完整分钟的日线按缺失处理，`bad_ohlc_minutes` 记录异常数量。

### 无损压缩与读取

新构建的四类窗口索引使用按日分族的 `*_ref.npz`，唯一数组 `ref`，小端 int32，DEFLATE 无损压缩。按清单读取，旧版 NPY 只读兼容，同名双份拒绝。训练端仅按日解压所需索引，禁止展开到磁盘。特征 Parquet 保留 float32、空值和行组边界，采用 ZSTD 7 和部分浮点列 BYTE_STREAM_SPLIT，保留 row_idx 统计。试制前 201 个预热日只写压缩摘要，后 59 个预热日保留窗口所需分片。
