# 阶段 0：契约、配置及下阶段交接

> 本页保留组件交付时的范围。当前服务入口、端到端验收与 KVM 运行条件见[阶段 2 集成](phase2.md)。

依据《UrProxy 技术设计：让一次完成事件对应一份仍然有效的资源》§2–8（设计稿 SHA-256：`beb0b5be64b491888e910c9ba275d387d46dc95481faa88cc85ff85c00982205`）。本阶段提交接口、可执行的所有权模型和验收入口，不绑定代理端口、不探测运行内核、不生成吞吐或延迟数据。

## 1. 工作区与发布边界

箭头指向被依赖项；每个成员 `publish=false`（指不发 crates.io，不限制仓库可见性）。根清单统一 Edition 2024、resolver 3、版本、lints、依赖和精确 lock。公开契约来自各成员根的重导出；不从其他成员导入内部模块。

|成员|内部直接依赖|已交付 / 下一步|
|---|---|---|
|urproxy-contract|无|ConnSlot、OpId、动作、完成、单调时钟、租约及 feature 隔离的脚本驱动|
|urproxy-http1|contract|HeadDecoder、边界与状态码字典；1A 写解析/转发|
|urproxy-route|contract|选择器和 RoutePolicy 租约接口、端点身份/健康代次；1C 写选择、探活及熔断|
|urproxy-metrics|contract|固定桶、样本和 Observation 协议；1D 写计数器与导出|
|urproxy-io|contract|必需 opcode 的构建期目录、模式约束、BackendFactory；1B 写真实驱动、FD 和缓冲池|
|urproxy-proxy|contract、http1、route、metrics|交换序号、期限及 WorkerPorts；2 写控制状态机，不能直接依赖 urproxy-io|
|urproxyd|contract、io、route、metrics、proxy|严格有界的启动配置检查与能力说明；2 装配、关停及管理端口|

生产直接外部依赖只有五项：io 负责 `io-uring` 和 `libc`，http1 负责 `httparse`，二进制用 `serde` + `toml`。依赖实际版本以 Cargo.lock 为准。脚本、基准、CI 工具不进服务。测试替身仅由 `urproxy-contract/test-support` 暴露，不进默认 daemon 的构建图。

## 2. 票、完成和租约

- 每个 worker 私有一组连接槽和一个发票源，禁止把一个 worker 的 ID 用到另一 driver；整数不是进程级授权凭证。ConnId 是槽号 + 非零世代；只有当前的世代可退休。最后一个世代用完后封存该槽，不回绕。OpId 独立于 FD 与连接号，单调非零；耗尽后停止发票，等待回收。内核的 user_data 解码为非零 OpId 仍**必须查操作表**，不能直接作为地址。每个顺序 Keep-Alive 交换有独立 ExchangeId。
- attach 成功后 FD 归驱动；不能替换活槽。submit 的 Accepted 转移 Action 及其持有的缓冲；WouldBlock / Failed 原样归还，包括指针后面的存储及未发送区间。驱动每方向只允许一个读与一个写在途。最终完成前不能 detach 仍有操作的 socket。请求被接收、SQ 已提交、取消已确认、TCP 对端已收到，这四个事件不同。
- 每个 Completion 都带旧 owner、ticket、More/Final 及实际 outcome。More 仅用于设计中显式多次 accept/selected recv；每个有资源的完成各自交接一个 socket/lease，最终完成才撤票。后续真实驱动先验证 CQE flags、负结果、BID 范围和实际在途记录，再构造这些类型；脚本的 Signal 不是内核凭证。单次收发是首版默认。普通 one-shot 与 provided/fixed buffers 不可冒充彼此。
- 短读长度是本次实际数据；零字节由 HTTP 定界解释为正常 EOF 或截断。短写只推进原 lease 的偏移，未写部分不退池；Failed 也归还原应用缓冲。取消与目标各有票，即便取消成功或返回“未找到”也不释放目标。先收到旧完成、再发现 owner 已过期，要清理旧 FD/lease，绝不能作用到新连接。已知丢失完成，不猜测内核是否还在用资源：停止接收、阻断复用，必要时由进程退出回收。
- `ManualClock` 仅显式推进，可打乱独立票的完成顺序；超时未到不交付，已到期不能靠迟到的进展复活，idle 续期不得越过 hard deadline。脚本 ready 队列与在途表有硬上限；满时拒收并把 Signal 本身退回，因此脚本注入的 FD/缓冲也不会丢。写测试可主动延迟、分片、取消、制造资源压力，不睡眠、不连接真实上游。
- `BufferLease` 不可 Clone，已分配的 boxed 存储在所有权移动时地址不变。两份不同存储在测试中可带相同数字标签；真实唯一 BID → 活块查验、内核注册/注销/发布顺序和跨核同步由阶段 1B 的池负责，而非单靠这个数字保证。脚本可为测试构造 Vec，不代表未来生产热路径已经无分配。

## 3. 配置和流量预算

以 [examples/urproxy.toml](../examples/urproxy.toml) 为完整 v1：未知字段、重复项、非法枚举、算术溢出、非 UTF-8 或超过 64 KiB 的配置均拒绝；使用打开后的 FD 确认为普通文件，非阻塞打开避免等待 FIFO writer。只收静态 IP:port，禁止零端口、重复节点/地址等；管理地址必须回环且不与客户端监听冲突。运行 `--check-config` 时不 bind、connect 或解析 DNS，不保证端口空闲或内核能力。

每 worker 的示例 C=512、U=512，1024×16 KiB 的数据缓冲加上 512×2×16 KiB 的头部 scratch，总计 32 MiB；乘 worker 数后必须仍在显式 payload_budget_bytes 内。它不包含 FD、操作表、内核 socket memory、栈、描述符、运行时等，不是 RSS 上界。每方向占用达到 H 应停投，降至 L 以下恢复；要求 `0<L<H<=块数-预留`，独立的 op 控制槽与块预留使响应、取消和退出可推进。接入、上游活动/闲置数、头/行/字段、体长、空闲/连接/进展/总时限与健康阈值均用显式配置。主动探活应使用独立配额；阶段 1 的内核探测还须核对实际内核授予的容量，不用内核版本代替证明。

## 4. 冻结 HTTP 子集（阶段 1A 的验收目标，不是已实现解析器）

|路径|允许|拒绝/关闭|
|---|---|---|
|请求|HTTP/1.1 origin-form，唯一 Host，GET/HEAD/POST；无 TE 且无 CL 为零体，或唯一合法有限 CL|重复 CL、TE+CL、折行或坏数字 400；超过体上限 413；不支持 Expect 为 417，头超限 431，未实现的方法/传输编码 501，头超时 408|
|响应|HEAD、204/304 不消费体；或合法固定 CL；允许带体但无长度时以关闭定界，不复用|中间 1xx、101、TE 均未支持。前置坏响应 502，等待超时 504，无可用节点 503；若已向下游发送状态行，则只关闭、记截断|
|复用/转发|同一连接同时最多一笔交换；分片头仅拷入有界 scratch；收/发体保持流式|Connection: close、关闭定界或不干净的边界禁止入池。提前最终响应：停发上传，不复用上游；客户端原请求未读完则在响应后关闭|

剥离逐跳字段以及 Connection 点名的字段；若点名关键 Host/CL 则拒绝而非删掉继续。只转发固定上游，不提供隧道、CONNECT、TLS、压缩、缓存、动态配置或盲传未识别定界。仅未发出任何请求字节且可证明时才可有限重选；可能已交付不得重放。类似地，RR/LC/一致性哈希在本阶段只冻结配置和租约：LC 不计空闲；亲和取规范化客户端 IP，哈希协议 v1；阈值错误/超时可计入熔断，客户端关闭、代理资源不足、普通业务状态码不等同上游故障。实际实现属于阶段 1C。

## 5. 可观察的结果与交接门

[指标字典](../contracts/metrics.toml) 中名称、类型、单位、标签和加计事件须与代码同步。QPS 是每秒完成数：`sum(rate(urproxy_requests_total[1m]))`；成功交换时延为首次解析首字节至最后一次 successful send 完成，取消/截断另行计数。只记录互斥桶，导出时合并所有 worker 后累积，+Inf 与 count 从同次桶求和；sum/活跃数是近似同刻。P50/P90/P99 分别代入 `histogram_quantile(q,sum by(le)(rate(urproxy_request_duration_seconds_bucket[5m])))`，不平均各 worker 的分位数。P99.9 从客户端原始成功样本计算并报告失败率。冻结的指标不表示本阶段存在 HTTP 暴露端口。

[场景清单](../bench/scenarios.toml) 冻结负载、correctness oracle、对照臂、采样门槛和 A/A 噪声带。1D 以后只向实验自建 origin 发流量；直连先验容量，UrProxy 两臂匹配配置，Nginx 需匹配 HTTP/keepalive/worker/流式传输与重试。开环和闭环分开，原始输出、每路退出码、实际后端、特性、资源、硬件与环境都须留存。TCG 冒烟不能出 KVM/实机性能结论。

当前门禁是 bash scripts/verify.sh；1A 补分片/边界/复用黄金向量，1B 补两真实驱动、资源回收和内核资格，1C 补有界选择与健康状态，1D 补指标导出与隔离拓扑。只有阶段 2 的真实集成通过后才能声称软件会代理请求，阶段 3 才报告性能。
