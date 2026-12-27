# UrProxy

基于 io_uring 的异步网络反向代理系统（A High-Performance Asynchronous Reverse Proxy System Based on io_uring）。面向 Linux x86_64，以固定 IP/端口的上游提供受限的明文 HTTP/1.1 服务。阶段 2 已把 HTTP、Linux I/O、调度与度量接入可运行的 daemon；“高性能”是研究目标，不是已测出的对比结论。

```sh
# 将示例中的两个上游换为自己的服务，或先在 8081 / 8082 启动 HTTP/1.1 源站。
cargo run --locked -p urproxyd -- --check-config examples/urproxy.toml
cargo run --release --locked -p urproxyd -- --print-capabilities
cargo run --release --locked -p urproxyd -- --serve examples/urproxy.toml
# 另一个终端
curl http://127.0.0.1:9900/ready
curl http://127.0.0.1:8080/
curl http://127.0.0.1:9900/metrics
```

`--check-config` 不绑定端口、不探测内核；示例的保守 payload 预算为 33554432 字节，并非总 RSS。`--print-capabilities` 会在当前进程权限下实际尝试后端并列出结果；启动服务时以各 worker 自己的实际探测和绑定为准。TERM/INT 触发停止接入、取消、取回最终完成及回收。用 `engine.mode="epoll"` 固定 Epoll，用 `mode="uring"` 和 `buffers="pool"` 或 `"provided"` 固定 Ring 路线；强制路线失败不伪报为通过。

* [阶段 2：服务、资源边界与复核方法](docs/phase2.md)
* [阶段 0 契约](docs/phase0.md)；阶段 1 组件：[HTTP](crates/urproxy-http1/README.md)、[Linux I/O](crates/urproxy-io/README.md)、[路由](crates/urproxy-route/README.md)、[指标](crates/urproxy-metrics/README.md)、[实验台架](bench/README.md)。
* [配置样例](examples/urproxy.toml)、[指标字典](contracts/metrics.toml)、[测量条件](bench/scenarios.toml)、[两版 Rust 的 CI](.github/workflows/ci.yml)。
* [许可证](LICENSE)及[项目编码约定](AGENTS.md)。

Linux 验收：`bash scripts/verify.sh`（需要 Python 3、rustfmt、Clippy、cargo-cop 0.3.31）。支持两条 ring 路线的主机使用 `URPROXY_REQUIRE_RING=1 bash scripts/verify.sh`；运行日志及每路退出码写入 `VERIFY_LOG_DIR`。

阶段 3 的[比较协议与复跑命令](docs/phase3.md)和[实测、退化、未验收项](docs/evidence/phase3/README.md)分开记录。结论限定在对应的后端、拓扑及负载，不从某个低并发微基准外推生产流量。
