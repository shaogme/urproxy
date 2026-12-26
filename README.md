# UrProxy

基于 io_uring 的高性能异步网络反向代理系统 / A High-Performance Asynchronous Reverse Proxy System Based on io_uring。

**当前完成阶段 0 和阶段 1 的独立组件实现：HTTP/1.1、Linux I/O 引擎、路由及指标/基准台架。** 组件尚未装配成可服务的反向代理；`urproxyd` 仍仅支持配置检查及构建期能力说明。这里的“高性能”是研究目标，不是测试结论。目标平台为 Linux x86_64；配置检查不探测内核，不需要 root。

```sh
cargo run --locked -p urproxyd -- --check-config examples/urproxy.toml
cargo run --locked -p urproxyd -- --print-capabilities
cargo test --locked -p urproxy-contract --features test-support
cargo run --locked -p urproxy-io --example probe_engine -- auto auto
# 完整验收：Linux，bash，Python 3.11+，rustfmt，Clippy，cargo-cop 0.3.31
bash scripts/verify.sh
```

第一条应报告 `reserved_payload_bytes=33554432 (not total RSS)`；第二条应看到 `uring=not-built epoll=not-built kernel_probe=not-run`。该输出描述尚未装配的 daemon，不代表 I/O 库未实现；独立的 probe_engine 会探测并验证实际后端。没有参数或提供未实现的服务选项时返回 2，配置无效返回 1，成功返回 0。

- [阶段 0 的接口和交接规则](docs/phase0.md)：哪个对象持有 FD/缓冲、何时能归还、配置和 HTTP 边界、后续负责人需要证明什么。
- 阶段 1 组件：[HTTP/1.1](crates/urproxy-http1/README.md)、[Linux I/O](crates/urproxy-io/README.md)、[路由](crates/urproxy-route/README.md)、[指标](crates/urproxy-metrics/README.md)、[实验台架](bench/README.md)。阶段 2 才完成 worker/daemon 的联调；阶段 3 才进行正式代理性能比较。
- [可运行的配置样例](examples/urproxy.toml)、[指标字典](contracts/metrics.toml)、[场景与测量条件](bench/scenarios.toml)。后两份是组件必须遵循的机器可读契约，不是测量结果。
- `crates/` 下的七个包分离了契约、协议、路由、度量、驱动、控制器和入口。依赖随应用的 [Cargo.lock](Cargo.lock) 固定；[CI](.github/workflows/ci.yml) 测试两个固定的 Rust 版本。
- 许可：见 [LICENSE](LICENSE)；项目编码约定见 [AGENTS.md](AGENTS.md)。
