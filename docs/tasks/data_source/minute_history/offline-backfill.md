# 2000–2025 离线分钟行情回刷

## 输入和产物

使用项目根目录的 `config/quant_etl.toml`。已有配置应保留，首次安装按 [项目 README](../../../../README.md) 初始化。以下路径键均位于 `tasks.minute_history.paths`。

| 配置键 | 内容 |
| --- | --- |
| `source_root` | `2000.zip` 至 `2025.zip`。从 ZIP 流式读取证券分钟 CSV，对应时间、OHLC、成交股数、成交额（元）。 |
| `factor_dir` | 每证券一份 `000001.SZ.csv` 等历史因子，列为 `code,date,adj_factor`。PIT 需要首个因子和实际有成交日的精确因子。 |
| `canonical_factor_dir` | PIT 北交所的 920 历史因子归档。旧代码从本地 `bse_mapping` 缓存映射；缺映射或精确因子时阻止相关年份构建。 |
| `annual_cache_dir` | 年度 Tushare 响应缓存，按接口与请求 SHA-256 存为 `.json.gz`。包括交易日历、每日行情、每日指标、证券名称、行业/板块来源和代码映射等。 |
| `cache_dir` | 样例和通用接口响应缓存。相同接口、参数和字段才命中，2024 和 2025 的交易日不同，缓存键也不同。 |
| `output_root` | 正式文件写入 `point-in-time/YEAR/hs_quant_base_YYYYMMDD.json`。一个交易日一个 JSONL。 |
| `report_dir` | PIT 报告在 `point-in-time/YEAR/`；缓存准备阶段的报告在原报告根目录下。 |

## 调用与执行

```mermaid
flowchart LR
  CLI["modules.cli → minute_history.pipeline"]
  ZIP["年度 ZIP"] --> BUILD["build_year"]
  FACTOR["逐股因子 CSV"] --> BUILD
  CACHE["本地响应与基础资料"] --> BUILD
  CLI --> BUILD
  BUILD --> RECORD["legacy_record → legacy_transform_record"]
  RECORD --> PIT["point_in_time：时点检查、分钟换手"]
  PIT --> STAGE["年度 staging 与检查点"]
  STAGE --> VALID["validate_year 与发布"]
  VALID --> OUT["日 JSONL、manifest、acceptance"]
```

1. 核对配置中的 2000–2025 范围、磁盘余量、逐股因子和已确认的源异常清单。若需补下载缓存，在独立准备阶段运行 `minute-history prepare-year --year YEAR`，基础资料按需运行 `prefetch-basic-metadata --start-year 2000 --end-year 2025 --supervise`。补采可能调用 Tushare。PIT 构建自动启用离线模式。固定最新因子的 `prepare-factors` 服务于旧前复权路径，PIT 价格直接读取逐股因子。
2. 用以下命令生成并验证 PIT 样例。人工核对价格、量额、分钟时间和字段覆盖后，在本地配置的 `tasks.minute_history.approval` 确认 `sample_manually_accepted` 与 `feature_coverage_accepted`。年度构建读取配置 `end_year` 对应的 PIT 样例验收。
3. 按 2025→2000 每年运行 `build` 后 `validate-year`。正式目录已存在时先校验该年。年度独立并发须启用 `annual.allow_parallel_years` 并分配磁盘与内存，同一年度仅保留一个写入任务。多个年份开始前完成共享因子文件的修复。

```powershell
$python = '.\.venv\Scripts\python.exe'
$year = 2025   # 对其他年份替换此值
$config = 'config\quant_etl.toml'
foreach ($step in @('sample', 'validate')) {
    & $python -u -m modules minute-history $step --year 2025 --point-in-time --supervise --config $config
    if ($LASTEXITCODE -ne 0) { throw "PIT sample failed: $step" }
}
# 已完成样例人工验收、且目标年份尚未发布时执行 build
& $python -u -m modules minute-history build --year $year --point-in-time --supervise --config $config
if ($LASTEXITCODE -ne 0) { throw "PIT build failed: $year" }
& $python -u -m modules minute-history validate-year --year $year --point-in-time --supervise --config $config
if ($LASTEXITCODE -ne 0) { throw "PIT validation failed: $year" }
```

## 口径与验收

价格乘 `当日因子 / 逐股首因子`，首因子日期须不晚于交易日。价差亦按价格口径转换。量额仅作单位换算。全天量额为零的占位证券日省略，有成交日保留源零成交分钟及原始时间键。配置匹配的异常按精确源值处理。每日指标集中在 `i.post_close`，盘中只使用此前交易日且已可用的值。名称、行业、板块即使有值也要检查 `reference_only_fields`。分钟换手使用紧邻前一交易日流通股本，跨年依赖上一年末缓存，缺分母记 null。字段与精度见 [数据契约](data-contracts.md)。

- `progress.json` 查看阶段和证券计数，`metadata_progress.json` 查看请求计数，`execution.json` 查看工作进程、启动时间和退出码。
- 中断后重新执行相同的年度构建命令，程序核对 `build-checkpoint.json`、`.YEAR.staging`、输入签名和已提交股票，再从对应偏移继续。签名冲突时按错误定位 ZIP、配置、因子或缓存，保留现场。
- `manifest.json` 记录依赖哈希及各日证券、分钟计数和文件哈希。全年验收查看 `acceptance.json` 的 `full_year_source_pass` 和读回结果，另查供应商差异和日指标缺口。完成某年源验收不等于全部日指标或供应商数据一致。
- 已发布 PIT 年度可按需依次运行 `repair-year-metadata`、`repair-minute-turnover`、`repair-daily-indicators`，传入同样的 `--year --point-in-time --supervise --config` 参数。日指标修复缓存不足时可尝试联网，纯离线场景先确认 `features.offline=true`。修复后重跑 `validate-year`。报告及缺失语义见 [运行手册](runbook.md)。
