# 同花顺季度财务三表

在项目根目录使用已安装的 `quant-etl hithink-quarterly --help`。默认读取 `config/quant_etl.toml`，也可传 `--config`。

- 在 `[tasks.hithink_quarterly]` 下设置 `dataset` 和可选的 `repo`，命令行 `--dataset`、`--repo` 优先。
- 密钥依次读取环境变量 `HITHINK_FINANCE_API_KEY`、本地 TOML 根键 `hithink_finance_api_key`、Financial-API 目录中的 `.env.local`。
- `quant-etl hithink-quarterly --max-batches 1` 会实际处理最多一个新批次。默认 0 表示全部。请勿对同一目录并发运行。

从数据集的 `source_data/tdx/financial_facts/**/records.csv.gz` 提取沪深北代码，排序后每批十只，按 2011–2020 和 2021–2025 两个区间请求利润表、资产负债表和现金流量表。每个请求超时 45 秒，最多尝试三次。

输出位于 `source_data/hithink/`。原始响应保存在 `financial_reports/raw_batches/`，按公告日标记的明细保存在 `financial_facts_pit/`。缺少 `report_date_ms` 的行不可用于 PIT。公告日不能证明盘中可用时间或历史修订版本。

成功运行刷新 manifest 和说明文件。续跑核对已有批次的编号及代码，补齐缺失的 PIT 文件。代码不匹配时请检查输入版本，使用独立数据目录重建。请求失败会写入错误批次并非零退出，修复后重复原命令。
