# UrProxy

基于 io_uring 的高性能异步网络反向代理系统 / A High-Performance Asynchronous Reverse Proxy System Based on io_uring。

**当前只完成阶段 0：可以校验配置、运行契约测试，不能代理流量。** 这里的“高性能”是研究目标，不是测试结论。没有监听器、真实 Ring/Epoll 后端、负载均衡器或 Prometheus 服务。目标平台为 Linux x86_64；配置检查不探测内核，不需要 root。

```sh
cargo run --locked -p urproxyd -- --check-config examples/urproxy.toml
cargo run --locked -p urproxyd -- --print-capabilities
cargo test --locked -p urproxy-contract --features test-support
# 完整验收：Linux，bash，Python 3.11+，rustfmt，Clippy，cargo-cop 0.3.31
bash scripts/verify.sh
```

第一条应报告 `reserved_payload_bytes=33554432 (not total RSS)`；第二条应看到 `uring=not-built epoll=not-built kernel_probe=not-run`。没有参数或提供未实现的服务选项时返回 2，配置无效返回 1，成功返回 0。

- [阶段 0 的接口和交接规则](docs/phase0.md)：哪个对象持有 FD/缓冲、何时能归还、配置和 HTTP 边界、后续负责人需要证明什么。
- [可运行的配置样例](examples/urproxy.toml)、[指标字典](contracts/metrics.toml)、[场景与测量条件](bench/scenarios.toml)。后两份是待实现组件必须遵循的机器可读契约，不是测量结果。
- `crates/` 下的七个包分离了契约、协议、路由、度量、驱动、控制器和入口。依赖随应用的 [Cargo.lock](Cargo.lock) 固定；[CI](.github/workflows/ci.yml) 测试两个固定的 Rust 版本。
- 许可：见 [LICENSE](LICENSE)；项目编码约定见 [AGENTS.md](AGENTS.md)。
