# 阶段 2：一份完成，一份仍有效的资源

对应《UrProxy 技术设计：让一次完成事件对应一份仍然有效的资源》第 2 代理集成节，以及本仓库[阶段 0 所有权契约](phase0.md)。本阶段交付可服务的 daemon，并不包含吞吐、P99 或相对 Nginx 的性能结论。

## 如何运行和确认所选后端

以仓库根目录为工作目录，编辑 `examples/urproxy.toml` 的监听和固定上游地址。执行 `cargo run --release --locked -p urproxyd -- --serve examples/urproxy.toml`。管理端默认只听 `127.0.0.1:9900`。强制 Epoll 或 Ring 时，日志必须分别写出 `actual=Epoll`、`actual=Ring(Pool)` 或 `actual=Ring(Provided)`。自动模式会报告启动自检失败造成的降级，不会在已经接入用户请求后改换驱动。每个 worker 建自己的监听、数据面和 I/O 实例；探活线程最多同时占用一个独立 TCP 探测连接，不占请求配额。管理端只允许读取健康和指标，限制请求头字节数、读写时间，无运行时改配置入口。

## 数据与控制路径

每次接入取得含世代的连接槽；每笔交换最多一个连接请求、两读两写。头部跨块使用每方向预先分配的 scratch；规范化头使用 worker 独占的共享暂存区。体不聚合。队列转移的是真实读完成交回的 lease，不复制数据；发送短写以原 lease、已推进的偏移排回队首。一个块包含下一请求时只发送本次正文的前缀，完成后恢复后缀并保留到下一轮，不在同一客户端同时处理两笔请求。提前最终响应停止上传；原请求未读完则关闭客户端，原上游不回池。

同一活槽在原始数据操作交回最终完成前不得再次签发。取消动作和原始操作具有不同的 OpId；取消 ACK 不是数据操作的最终完成。迟到的成功或取消结果仍持有其 socket/lease，按原方向交还或丢弃；不写入新一代交换。对尚未提交下游响应的失败只生成一份 400/408/413/417/431/501/502/503/504 等回复；一旦下游发送已被接受，失败只能截断连接。只有建连未提交任何请求字节时最多换另一个节点尝试一次，绝不重放已交内核的 POST。

每个方向最多一项 recv 和一项 send 在途；按配置在 H 个正文块暂停读取，低于 L 恢复。发送中和排队中的正文都占该方向额度；两块头 scratch 独立于正文池。为让持有满窗口的慢连接不能饿死其他已接入的连接，阶段 2 使用保守准入：每 worker 实际准入上限是 `min(C, (B-reserve)/(2*H), (data_op_slots-1)/4)`（向下取整）。`C` 是硬上限，不是已承诺并发；例如示例中上限为 126。准入配额是逻辑证明，不是把未使用的正文缓冲从池里取出来。上游/控制另有最低保留额度；配置不足以允许一个双向窗口时拒绝启动。整批收割后轮转活跃槽，并按每条流的高低水位和单次投递限制补充工作；没有事件时内核等待，不忙等。

路由按真实 peer IP 而非请求头做亲和；RR/LC/一致性哈希均通过共享健康及全局每节点硬限额。上游可用槽预分配，按端点分桶，单次正常取还与其他节点的空闲 FD 数无关；每轮限量清扫，收回时限制使用次数，取出时重新检查空闲时间、寿命及健康 epoch，并丢弃此时已有未请求数据、EOF 或系统错误的连接。一次无数据 `peek` 不是未来存活的保证，下一次发送仍遵循不重放规则。被动证据与带抖动的主动 TCP 探活驱动熔断；本地信用不足和客户端取消不标后端不健康。所有节点不可用时 `/ready` 返回 503，数据请求快速返回 503。

## 验收与边界

```sh
URPROXY_REQUIRE_RING=1 VERIFY_LOG_DIR=/tmp/urproxy-verify bash scripts/verify.sh
# 只运行脚本驱动，用可重排的最终完成检验资源边界
cargo test --locked -p urproxy-proxy --features test-support --test worker_model
# 真实进程、两 worker、两个 loopback 源站，分别记录严格后端、功能结果与退出码
cargo build --release --locked -p urproxyd
URPROXY_REQUIRE_RING=1 python3 scripts/phase2_integration.py --binary target/release/urproxyd --out /tmp/urproxy-serve
# 四节点 NixOS 客户端/代理/两个源站，固定 Nixpkgs，需要 KVM
nix-build default.nix -A checks.proxyVM
```

真实用例核对 GET/HEAD/POST、跨块体、Keep-Alive 的来源连接计数、逐跳字段、固定/无体/EOF 定界、提前响应、超时及未提交失败和已提交截断、慢消费者、上游下线/恢复、两个 worker 的排空与信用返回。完整 worker 的分配计数仅覆盖预热后同一连接的 64 笔 GET：逐后端断言该 worker 线程没有应用堆分配或再分配，不代表其他方法、故障路径、内核或整个进程均不分配。具备 libseccomp 时，附加用例用只影响子进程的过滤器拒绝 io_uring_setup，检验自动降级和强制失败。脚本驱动可强制短写、重排取消 ACK 与目标最终完成；内核压力下并不保证自然出现特定交错。测试夹具使用自有 loopback socket，不需要改安全策略或主机 sysctl。默认 CI 对确实没有运行资格的 ring 单列 SKIP；手工强制模式下缺一路即失败。KVM 四机运行与宿主 loopback、Nix 表达式求值是不同证据。

仅支持明文 HTTP/1.1 的 GET/HEAD/POST、单一有效 Content-Length 或受限的关闭定界响应。没有 TLS、HTTP/2、chunked、升级、CONNECT、DNS 热路径、完全流水线、热重载或对外管理接口。未启用 multishot / SEND_ZC；池及队列有硬上限不等于对整个进程或操作系统声明“零分配”。
