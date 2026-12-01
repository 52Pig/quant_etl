# 运行手册

安装、配置字段和环境要求以 [README](../../../../README.md) 为入口；数据格式见[数据契约](data-contracts.md)。所有示例在仓库根目录使用项目虚拟环境执行。

## 1. 执行前检查

仅使用 config/quant_etl.toml；旧 JSON 配置不能用于 --config。
不需要维护两种配置。manifest.json 是输出审计数据，仍然保留。

1. 确认已安装当前分支代码；`.venv/Scripts/python.exe -m pip check` 无冲突。
2. 确认 `config/quant_etl.toml` 存在，输入路径可读，编码和日期范围正确。
3. 构建时输出目录必须不存在；单纯校验已有数据则不要执行 build。
4. 检查磁盘空间，同一目标只启动一个构建进程。
5. 不要把真实配置、市场数据、日志或 manifest 提交 Git。

程序当前不自动创建备份，不进行断点续跑，也不覆盖已有输出。重建前需明确旧输出的保留/清理决策，不能默认复制多份数据。

## 2. 构建

```powershell
.\.venv\Scripts\python.exe -m modules adjustment-factors build --config config\quant_etl.toml
if ($LASTEXITCODE -ne 0) { throw "构建失败" }
```

进度分为 Loaded snapshots、Audited baseline files、Built symbols。其频率来自 execution 配置；结束前还会逐行校验所有输出，大数据量时该阶段可能较久。

只有命令成功结束、正式目录发布、manifest 含 validation，才算构建完成。staging 中出现 CSV、进度到达最后一个证券，都不单独代表发布成功。

## 3. 独立验收

```powershell
.\.venv\Scripts\python.exe -m modules adjustment-factors validate --config config\quant_etl.toml
if ($LASTEXITCODE -ne 0) { throw "输出校验失败" }
```

验收 JSON 中确认 files、rows、latest_date_counts 与预期相符，且正式数据的 manifest_present=true。manifest 存在时还会核对逐证券记录与总量；本命令不重新计算输入哈希，也不会联网对照其他数据源。

`--output` 和 `--expected-end` 可临时覆盖校验目标与日期；正式验收优先使用配置，避免命令行目标与构建目标不一致。

## 4. 日志、进程与超时

前台运行优先使用上述命令，Ctrl+C 请求中断后应确认进程已退出。

需要保存日志时，只记录控制台输出，不打印整个正式配置：

```powershell
.\.venv\Scripts\python.exe -u -m modules adjustment-factors build --config config\quant_etl.toml *> run.log
if ($LASTEXITCODE -ne 0) { throw "构建失败，见 run.log" }
```

日志不是中间数据集，按需要保留；run.log 被 Git 忽略。长任务应另行记录自己启动的 PID、命令、启动时间、目标和日志位置。后台执行者必须监督该 PID，不能只关闭终端或结束工具等待就认定任务停止。

max_runtime_seconds 是构建循环边界的协作式检查，不保证中断单次慢文件读取，不涵盖独立 validate。严格超时需要父进程监督、限时等待，并仅终止自己启动且已核实归属的进程树。不要按 python 等进程名批量结束进程。

## 5. 故障与恢复

| 情况 | 状态与处理 |
| --- | --- |
| 正式输出已存在 | 程序拒绝构建；可先校验，重建前再明确旧数据处理方式 |
| 输入目录/基准匹配为空 | 检查配置和实际文件，不继续发布 |
| 缺少截止日快照 | 补齐实际输入或修改明确的范围，不能伪造因子 |
| 同日因子冲突、重复归档歧义 | 根据报错路径审阅来源；不能静默选择值后声称完整 |
| CRC、解码、字段或代码异常 | 定位源文件；保留原始证据，使用核实后的输入重新运行 |
| 正常异常退出 | 本次 staging 由异常处理清理，正式输出不发布 |
| 强制终止/断电 | 可能留下 staging；确认没有使用它的进程后再清理明确目标 |

staging 与正式目录是同一父目录下的兄弟路径，后缀为 .staging-PID。禁止把 staging 手工改名成正式产物以绕过校验。需要重新运行时，先确认上一个任务已退出，避免并发竞争。

## 6. 不安装项目的源码入口

```powershell
python src\modules\data_source\adjustment_factor\pipeline.py build --config config\quant_etl.toml
python src\modules\data_source\adjustment_factor\pipeline.py validate --config config\quant_etl.toml
```

Python 3.11+ 的该入口只需标准库；Python 3.9/3.10 需先安装 requirements 中的 tomli 依赖。项目开发与 CI 仍推荐 README 的 requirements 安装路径。

## 7. 记录执行结果

记录代码分支/提交、配置日期范围、输入文件数量、manifest 路径、退出码与校验摘要。真实数据执行证据保留在本地；只将非秘密摘要写入 [任务变更记录](../../../changes/issue-1.md)，并更新 [CHANGELOG](../../../../CHANGELOG.md)。输入变更后旧验收结果不能直接当作新一轮结果。
