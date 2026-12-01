# 分钟数据预检与2025样本运行手册

## 训练特征缓存与离线运行

output_precision统一配置全部8类数值的小数位上限；整数/短小数不补零。默认价格/复权参数28位、手数18位、万元金额8位、股本/百分比/估值/亿元市值4位。降低价格精度前须通过反算容差和独立量额守恒；失败不得跳过。decimal_precision_verification.json记录本次全字段扫描结果。

tasks.minute_history.features.enrich_training_samples=true开启紧凑日级分组；training_daily_apis仅允许moneyflow、margin_detail、block_trade、stk_limit。已移除training_event_apis/event_date_fields；分钟任务不请求事件/财务全历史作为每日特征。features探测命令仅用于显式接口评估，不是sample必经步骤。

i.features_schema_version=2，检查status/values/units；没有历史rows、缓存索引或training_ready保证。龙虎榜、技术指标及公告/财务明细暂不注入，原因及准入要求见data-contracts.md。结果feature_cutoff=after_close，必须处理实际披露延迟。

先执行prepare-factors生成latest_factor_file及旁边manifest。成功日级依赖按请求键gzip缓存，manifest记录哈希。offline=true禁止网络；缺缓存返回失败状态。复权只使用历史adj/最新映射，不请求dividend；已有缓存不删除。全量Tushare归档为后续独立任务，本次不执行。

先按项目 README 安装 requirements；所有参数在唯一 TOML 的 tasks.minute_history，token/服务地址在本地 credentials。默认不批准年度全量。

## 当前可运行步骤

在仓库根目录执行，每步检查退出码：

```powershell
.\.venv\Scripts\python.exe -m modules minute-history inventory --config config\quant_etl.toml
.\.venv\Scripts\python.exe -m modules minute-history features --config config\quant_etl.toml
.\.venv\Scripts\python.exe -m modules minute-history sample --year 2025 --config config\quant_etl.toml
.\.venv\Scripts\python.exe -m modules minute-history validate --year 2025 --config config\quant_etl.toml
.\.venv\Scripts\python.exe -m modules minute-history budget --config config\quant_etl.toml
```

- inventory 因缺锚点返回1是实际阻塞，不能据此进入年度全量；报告仍保留。
- features 是配置的有限接口探测。接口失败记录在报告；退出0表示探测过程完成，不是所有历史特征获取成功。
- sample 流式读取所选证券完整 ZIP 成员以核查 CRC/排序，只写所选日期；输出 YYYY-sample，通常拒绝覆盖。显式 --refresh-sample 仅替换由本任务生成且哈希仍匹配的样本，单次替换数据文件，诊断另放报告目录。
- validate 是只读行情核验并写小型验收报告；量额源差异状态返回1，价格计算正确不代表整体验收通过。当前按daily_adj/latest_adj乘价格，不使用现金平移，也不宣称与其他客户端复权口径一致。
- budget 按已生成样本的真实源/输出字节比外推各年，加配置的安全系数与剩余空间保留量；它是保守预估，不是严格上界，容量不足返回1。改变输出格式、字段或精度后必须重新评估。
- 依赖缓存请求键不含秘密；成功响应压缩存储一次，失败不当空响应缓存。offline=true 时缺缓存立即失败，不请求网络。

## 报告与样本

从配置 output_root/YYYY-sample 查看唯一的 hs_quant_base_YYYYMMDD.json。manifest.json、acceptance.json、human_comparison.csv（首尾分钟）和daily_comparison.csv（日线全部OHLC/量额对照）都在 report_dir/YYYY-sample。
从 report_dir 查看 inventory.json、anchor_gaps.csv、feature_coverage.json、feature_catalog.csv、unresolved_features.json、source_differences.json。

本次额外只读探测报告 source_precision_evidence.json 和 independent_minute_comparison.json 是诊断证据；其诊断暂未封装为稳定CLI，不宣称可用单条任务命令重新生成。

## 明确未就绪的部分

build/run 有安全门槛：必须有样本自动通过、人工批准和特征清单批准。即使人为修改批准配置，当前年度批量特征缓存及年度独立验收尚未认证，命令仍拒绝创建年度产物。不能以更改开关绕过未实现的生产保障。

完整实施顺序见 [执行计划](plans/issue-3-build-minute-history.md)。仍需解决锚点/代码迁移、源量额精度差异、全历史字段语义/PIT、预算及年度构建/验收，方可2025→2000执行。现有正式因子和分钟 ZIP 不做修改。

## 资源与失败

当前一个worker、最多4个同时使用的文件槽；配置允许槽数须不低于4。每任务协作式时间上限，API单请求超时与有限退避；运行者另用父进程硬超时监督并确认归属后终止进程树。

不全量解压ZIP，不另存原始OHLC，不复制已存在样本。失败清理本次 staging，不清理用户原有输出。参数/输入变化后不可直接拿旧报告宣称新结果已验收。

## 本次修正与复核

当前配置选择000001.SZ的5个日期，保留旧i/d容器和11列分钟顺序，价格改用因子比值。20250102收盘约10.280659，旧现金平移版10.223已被替代；量额源差异仍保留，自动验收如实返回1。

```powershell
.\.venv\Scripts\python.exe -m modules minute-history prepare-factors --config config\quant_etl.toml
.\.venv\Scripts\python.exe -m modules minute-history sample --year 2025 --refresh-sample --config config\quant_etl.toml
.\.venv\Scripts\python.exe -m modules minute-history validate --year 2025 --config config\quant_etl.toml
```

未验证字段不伪造，未核实公司行为的证券阻止输出。只读校验报告可反复刷新，不复制第二份行情。

## 当前可人工检查的5个文件

结果目录 `2025-sample` 中为 hs_quant_base_20250102.json、hs_quant_base_20250611.json、hs_quant_base_20250612.json、hs_quant_base_20251014.json、hs_quant_base_20251015.json。每个文件内容是JSONL，每行一个证券日。旧minutes.jsonl已在验证所有权/哈希后由refresh迁移移除，不保留重复行情；报告仍在独立目录。
