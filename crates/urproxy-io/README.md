# Linux I/O 引擎（阶段 1B）

对应《UrProxy 技术设计：让一次完成事件对应一份仍然有效的资源》§3、§8 与仓库 [阶段 0 契约](../../docs/phase0.md)。本库只处理传输完成，不理解 HTTP，不负责发起上游重试。阶段 2 的 worker 可同时使用这两种后端，不需要修改 `Driver` 调用协议。

## 在本机验证实际选路

```sh
cargo run --locked -p urproxy-io --example probe_engine -- auto auto
cargo run --locked -p urproxy-io --example probe_engine -- uring pool
cargo run --locked -p urproxy-io --example probe_engine -- uring provided
cargo run --locked -p urproxy-io --example probe_engine -- epoll pool
URPROXY_REQUIRE_RING=1 cargo test --locked -p urproxy-io -- --nocapture
```

探测输出实际模式、SQ/CQ 容量、NODROP/FAST_POLL/EXT_ARG 和降级原因。普通测试在受限 CI 可报告 Ring 未执行；上面的环境变量把缺少 Ring 或 provided 的情况变成失败，而非冒充通过。探测器不需要启动业务监听，只使用本地临时 TCP 端口。它不更改 sysctl、memlock、seccomp 或防火墙。

|请求|结果|
|---|---|
|`auto auto`|先试 provided、再试普通 ring，最后 epoll。只对已分类的资格缺失降级，保留原因。|
|`uring auto` / `uring pool`|必须是真 Ring；前者允许不用 provided。|
|`uring provided`|必须证明单次 BUFFER_SELECT。显式 provided 不合法或不可用就报错，不换成另一条跑分路线。|
|`epoll pool`|强制 level-triggered epoll。不建立 ring。|

`LinuxFactory::open_driver` 和 `BackendFactory::open` 返回的真实 driver 均保留 `downgrades()`。Ring 检查实际 SQ/CQ、必需 opcodes、限时 enter 和关停所需的同步取消；先用无指针 NOP 验证 enter，再用同一 driver 验证 loopback connect、accept、收发、定时器、独立取消和 eventfd。provided 还需实际注册、收到带 BID 的完成、原块发送并回池。运行中资源不足/内部契约不符，不重建另一种后端掩盖错误。

## Worker 使用约定

1. `EngineLimits::new(connections,operations,control_reserve,blocks,block_bytes)` 在启动检查。通过 `with_batch(EventBatch::B32/B64)` 设置每轮批量。`WorkerListener::bind(addr,backlog)` 在 bind 前设置 REUSEPORT；需要每 worker 一个监听时分别创建。每个 `OwnedFd` 只移交给一个 worker；attach 会设 O_NONBLOCK，不要另外保留同一 open file description 的应用端读写者。
2. 普通模式 `checkout()` 拿唯一空块，投 `Receive(lease)`。provided 模式用 `ReceiveSelected(Single)`；不另造一套同规模的普通池。两者都用同一个 `Send(lease)`，返回的 lease 已推进实际写入的字节数；余下非空时继续投 send。最后 `clear(); recycle(lease)`。长度、BID、原存储位置和是否已借出都校验，拒绝的 lease 原样交回。
3. `available_receive_buffers()` 报当前 worker 可用信用：扣除已投但尚未得到 BID 的 selected receive。没有信用即 `WouldBlock(original)`，不向内核无限发起读操作。上层按方向实施 H/L 水位、保留响应信用。独立的控制票预留让数据饱和时取消和超时仍能推进。已完成尚未读取的结果也占票容量。
4. 先收割已就绪的完成，再补一批动作。空闲调用 `wait(max_duration)`，不要循环空查。提交本身不等于已执行；推进提交和收割须调用 wait 或 poll。控制线程持 `wake_handle()?.try_clone()?`，worker 在没有现成动作时投一个 `Action::Wake`；控制线程 `notify()` 后收到 Woken。每 worker 只允许一个在途 Wake。基于 `driver.now()` 构造该 worker 的 Deadline，不混用时钟原点；定时器完成由 controller 决定要取消哪张数据票。
5. 普通 recv 在 EOF 时归还原来的空 lease。selected 收到 BID 则只归还该实际块；若是零字节且内核没有给 BID，返回 `Outcome::SelectedEof`，不伪造可回收的块。取消成功/找不到目标都不是目标的终局。原操作凭自己的 final 归还真实资源。发现已过期的 owner，丢弃/归还旧完成中的 FD 或 lease，不操作当前世代。
6. `try_poll_completion()`、`wait()` 可报告后端故障；不要把错误当“无进展”。不可恢复的丢 CQE、意外的多次/附加通知与无法证明内核已释放资源的关停，采用 fail-stop。丢弃 Ring driver 会提交剩余 SQE、同步取消、排空原操作终局、注销组后才释放稳定内存和 FD。

## FFI 与验收边界

普通块是地址稳定的 Box，connect sockaddr 与绝对 timeout 指向操作槽各自的固定储存。provided 描述符使用页对齐、二次幂环：先写地址/长度/BID，再 release 发布 tail；CQ acquire 后按单次终局取回一个 BID。写描述符时不取得覆盖共享 tail 的可变引用。没有使用固定文件、fixed buffers、multishot、SEND_ZC 或隐式线程池；“注册 provided 描述符”不等于“注册固定内存”。受限内核拒绝时不放宽安全设置。Epoll 的一次就绪不冒充成功传输，按 syscall 实际结果完成；EAGAIN 保持读写兴趣，短写保留余量。

测试覆盖真实 Keep-Alive 所需的重复双向收发（不声称实现 HTTP）、同端口 worker 监听、独立读写、取消/超时、过期队列结果、短写、EOF、容量背压及有在途操作的 drop。工作线程的预热后单字节 recv→send→回收循环单独计分配，不据此声称整个代理零分配或性能优于 Nginx。Miri 只适合纯池/契约；真实 Linux FFI 的证据来自原生测试。业务连接状态机、管理端口与性能实验属于后续阶段。

