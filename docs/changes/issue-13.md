# PR #13 的 Python 3.13 依赖兼容性

同花顺季度三表的[迁移记录](hithink-quarterly.md)涵盖任务与数据接口。本次仅调整 pyproject.toml。主分支和 PR 的 Windows Python 3.13 单元测试均失败。原有 NumPy 上限排除了支持 Python 3.13 的 2.1 系列，2.0.2 未发布对应的 Windows wheel。

Python 3.13 起选择 NumPy 2.1.3 至 2.2 之前的版本，旧版 Python 继续沿用原范围。未修改数据、交易逻辑或 CI 检查步骤。

本地 Windows 在 Python 3.9.6 与 NumPy 2.0.2、Python 3.13.3 与 NumPy 2.1.3 两种环境分别运行 `python -W error::ResourceWarning -m unittest discover -s tests -v`，各 153 项通过。未获取远程失败堆栈，最终结果以 Actions 为准。
