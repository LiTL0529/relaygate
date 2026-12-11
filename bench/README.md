压测脚本：

- `tune-linux.sh`：压测机 / 网关机的内核参数和文件句柄调优（root 执行）
- `run-matrix.sh`：按并发级别依次跑"直连 mock"和"经过网关"，结果写入 `results/<时间戳>/`
- `results/`：已有的结果（`local-*` 为单台笔记本上的数据）

方法和结果见 [../docs/benchmark.md](../docs/benchmark.md)。
