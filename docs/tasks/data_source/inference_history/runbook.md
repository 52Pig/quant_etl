# 历史推理文件对齐

本任务处理推理目录中已有的日文件。生成 2000–2025 年完整历史训练数据请执行 [离线 PIT 回刷](../minute_history/offline-backfill.md)。推理产物的版本、列顺序和单位见 [schema 2 字段字典](data-contracts.md)。

## 2026 年在线回刷

使用 Hermes 调度配置中的 easy_tdx Python 运行 `quant-etl inference-history --tdx-rebuild`。用 `--date YYYYMMDD` 可指定范围内的旧文件。该模式直接逐日发布，跳过已经转换的文件。日期范围、Hermes 脚本路径、并发和运行时限在 `tasks.inference_history` 中配置。分钟价优先采用 Hermes 的 TDX MAC 原始分钟线，按当日因子除以历史首因子计算。分钟换手率使用前一交易日的 Tushare 流通股本，缺分母时留空。

在线主机均未取到可用分钟时，使用现有旧 QFQ 记录，按配置的旧锚点推算 PIT 价格并记录来源。旧锚点来自该批文件的生成日期和抽样比对，回退价格精度受原前复权源影响。逐日报告记录回退证券数、股本缓存哈希和落盘哈希。旧文件全天无成交的证券保留其基础资料，分钟列表为空。

从 quant_etl 仓库根目录运行。Hermes 调度使用的解释器需要能导入量化 ETL 的 `modules` 和 Hermes 的行情依赖。

```powershell
& $hermesPython -u -m modules inference-history --tdx-rebuild --config config\quant_etl.toml
```

配置检查包括 `hermes_tdx_script`、`tdx_src`、`sector_reference_file`、`legacy_start_date`、`legacy_end_date`、`legacy_qfq_anchor_date`、`tdx_workers` 和 `max_runtime_seconds`。旧日文件修改日期须与旧 QFQ 锚点一致。在线公式为 `原价 × 当日因子 ÷ 首因子`。回退公式为 `旧 QFQ 价 × 旧 QFQ 锚点因子 ÷ 首因子`。板块参考快照只能用于已注明来源的推理展示。股本查询使用分钟任务通用 `cache_dir`，缓存不足时按本地配置决定是否联网。

重建命令直接发布，按日期升序推进。用日志的 `rebuilt` 和 `published` 计数跟踪，逐日报告位于分钟任务原 `report_dir/inference_history/YYYYMMDD.json`。验收时检查报告 `output_sha256` 与实际文件、证券和分钟计数，以及回退数量。中断后完整范围可重跑，已识别为当前复权口径的文件会跳过。前一进程已退出后再启动续跑。若无旧日期可处理，重建会报错。日文件替换和报告写入有先后顺序，缺报告时应独立核对该日文件和日志。

## 本地 PIT 历史迁移

在唯一的本地 TOML 中配置 `tasks.inference_history`，填写推理目录、PIT 结果目录、PIT 报告目录和最长运行秒数。运行 `quant-etl inference-history --date 20251231` 验证单日。增加 `--apply` 原子替换通过验证的日文件。省略 `--date` 时按日期倒序处理。缺少已验收行情源或验证失败时返回非零状态，可重跑并跳过已转换文件。

沿用 `hs_quant_base_YYYYMMDD.json`。每行一个证券，保持 `i/d/code/name` 四个键。名称、行业和板块及其来源从历史记录读取。市值、流通市值、PE TTM、PB 和日换手率从当日收盘数据提取，适用于收盘后推理。市值单位为亿元。分钟行保持原有 11 列，直接保留已验收 PIT 序列的价格、时间、成交量、成交额和分钟换手率。复权价格使用当日因子除以首个历史因子。历史数据中仅供参考的名称和行业板块仍应按其来源控制可用时间。旧日文件中有成交的证券必须在历史输入中出现，无成交独有证券以空 `d` 保留。
