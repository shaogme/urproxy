# Worker metrics (阶段 1D)

启动时用 `Metrics::new(NonZeroUsize)` 建立一个 cache-line 对齐的固定分片/worker。将返回的每个不可 Clone 的 `WorkerMetrics` 移交给相应 worker；管理线程可克隆只读 `Metrics`。数据面只写自己的分片，没有互斥、动态串、逐笔分配或跨 worker 的原子读改写。计数器以 u64 饱和，汇总以 u128；这种 Relaxed 读写是**观测**，不证明 FD 所有权、后端状态或操作完成。

- 只有“首字节到最后一次下游 send 成功完成”的成功交换进入时延直方图（微秒输入、秒输出）。失败/截断/取消只计入固定 outcome。每个样本只增一个互斥桶；抓取时每桶只读一次，跨 worker 相加后累积，`+Inf` 与 `_count` 必定一致。不同原子不是全局一致快照，`_sum`、各计数器与 gauges 可能来自相近但不同时间点。
- 进入 credit wait 与内核 ENOBUFS 分开；提交批数与成功提交的票数分开。不要用无进展轮询增加计数。端点、URL、用户/IP、任意字符串都不能成为标签，当前字典只含 outcome/cause 及直方图的静态 le。
- `metrics.ready(admitting)` 和 `metrics.write_prometheus(admitting, &mut text)` 只在监管者仍接入且所有 worker 已报告驱动/上游就绪时给出就绪；writer 被丢弃时清除就绪，单个统计变量不代替实际的状态发布。由集成层在回环管理端口实现 GET /ready 和 GET /metrics，数据面不负责监听。
- QPS：`sum(rate(urproxy_requests_total[1m]))`；P50/P90/P99：`histogram_quantile(q,sum by(le)(rate(urproxy_request_duration_seconds_bucket[5m])))`，无需也不能平均每个 worker 的百分位。客户端 P99.9 属于独立的原始样本与超时报告。

`cargo run --locked -q -p urproxy-metrics --example exposition | promtool check metrics`。事件定义、单位、枚举及有限桶是仓库根的 `contracts/metrics.toml`。
