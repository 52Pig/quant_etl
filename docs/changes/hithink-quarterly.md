# 同花顺季度财报导出迁移

将本地新增的 `export_hithink_quarterly_data.py` 迁入 `modules.data_source.hithink_quarterly.pipeline`，由 [hithink-quarterly](../tasks/data_source/hithink_quarterly/runbook.md) 调用。保留原数据布局，增加 TOML 路径配置、批次代码核对和接口业务失败退出。估值功能仍由上游提供。

已验证 CLI 帮助及 `python -m unittest tests.test_cli tests.test_hithink_quarterly` 共 7 项。使用模拟响应和临时目录验证三表、PIT、续跑、代码变化及错误退出。未调用线上接口或核验正式数据完整性。
