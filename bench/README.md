# 1D：先验证路径和计量，再做引擎比较

> 本页保留组件交付时的范围。当前服务入口、端到端验收与 KVM 运行条件见[阶段 2 集成](../docs/phase2.md)。

此阶段交付两个可以独立验收的东西：`urproxy-metrics` 的生产记录/导出接口，以及**不需要 UrProxy 监听端口**的封闭台架。真正的 UrProxy 端口、脚本/真实驱动装配、/metrics、/ready、故障摘除及恢复是阶段 2；Epoll 对 Ring 的性能结论是阶段 3。这里的 A/A 是 Nginx 对自身；“compare”是 Nginx 对单个直连 origin，仅检验流水线，不能给某个代理或引擎判胜。

## 本机一键冒烟

Linux x86_64，已有 Nix、Python ≥ 3.11、Cargo。只访问新建的回环端口，无 sudo；不支持传任意目标 URL。每一次使用新的、**位于 checkout 以外**的证据目录：

```sh
tools=$(nix-build --no-out-link -A labTools)
export PATH="$tools/bin:$PATH"
python3 bench/test_analysis.py
cargo run --locked -q -p urproxy-metrics --example exposition > /tmp/urproxy-metrics.txt
promtool check metrics < /tmp/urproxy-metrics.txt
python3 bench/check_metrics.py < /tmp/urproxy-metrics.txt
python3 bench/run.py functional --out /tmp/urproxy-functional
python3 bench/run.py smoke --tool wrk --out /tmp/urproxy-wrk
python3 bench/run.py smoke --tool vegeta --method POST --body 1024 --out /tmp/urproxy-vegeta
python3 bench/analyze.py /tmp/urproxy-vegeta  # 从原始结果完全重建摘要
```

一个自建客户端、一个 Nginx、两个可计数的 HTTP/1.1 origin。GET、POST、HEAD 同一连接，逐笔核对固定长度、请求序号、应答体；POST 还逐字节比对收到的 body。直连和代理都记录 origin 数据请求数 / 数据连接数（不计读统计的连接）。NGINX 必须向两个节点都分配请求、保留下游同一连接、复用上游；不把“配置了 keepalive”当作已经复用的证据。原始配置归档。退出时收回前台子进程。无 UrProxy 时不伪造其指标。

`npins/sources.json` 的不可变 revision 和 NAR 内容哈希约束 Nix 包；不支持用 channel、最新分支或 NPINS_OVERRIDE 代替发表结果。保持一份 Cargo.lock。输入变更须重新固定并验收。`nix-build -A urproxyd` 构建当前阶段二进制并跑配置/指标测试，不会将基准协议变为运行时依赖。

## 四节点 NixOS 拓扑

`nix-build -A checks.proxyVM` 启动 client 10.79.0.2 → proxy .10 → origin1 .11 / origin2 .12；client 也可直连两个 origin。四台 VM 的 eth1 使用同一虚拟的专用 VLAN，不使用外网目标，防火墙仅在实验接口开放目标端口。`nix-build -A benchVM` 用两种负载工具跑 1 秒单轮冒烟并导出证据目录；不是发表用的计时环境。CPU、网络和包来自 `bench/topology.nix`。构建 VM 需要对应 Nix builder 支持 KVM；没有 /dev/kvm 时可跑上述本机功能测试，不可把求值成功说成 VM 已执行。TCG 即使运行也只记功能冒烟。

要收正式数据，应使用独占宿主或独立物理机。KVM 的每个 VM **在启动 QEMU 前**绑定不同的宿主物理核 CPU 集（例如以 `taskset -c <cpus> qemu-system-x86_64 ...` 启动相应机器），包含它的 vCPU、I/O 线程；核对所有 TID 的 `Cpus_allowed_list`、各 CPU 的 `physical_package_id/core_id/thread_siblings_list`、网卡 IRQ 与负载工具布局；同时归档宿主与 guest 上 NUMA、频率策略、virtio/MTU、RPS/XPS、队列/软中断。默认 NixOS 冒烟不保证宿主 CPU 独占。虚拟机/loopback/物理网卡的数字不得合表。

## 运行模式和证据

- `functional`：只运行确定性协议和复用断言。`smoke`：有上述断言，再逐路运行两个直连控制、NGINX/NGINX、直连/NGINX，1 秒无预热，不报置信区间。
- `baseline`：**单格**机制与 smoke 相同，20 秒预热、60 秒测量、至少七对、固定顺序种子；选项 `--connections 1|16|128|512 --workers 1|4 --threads 1|2|4 --head 256|2048 --reply 64|4096|262144 --method GET|POST --body 0|1024|65536 --tool wrk|vegeta --rate N --seed N`。wrk 是固定连接闭环，Lua 校验内容/未完成 ID；不要从 wrk 摘要推断逐请求 P99.9。Vegeta 是固定到达率开环，保存完整 bin、JSONL 和可还原的 targets 生成参数（流式逐请求唯一序号），按状态码、URL 内序号、头字段与每个响应字节确认成功，显式区分超时、实际发出率、有效完成率和成功响应分位数。每条路径另起负载进程，配对内随机化执行顺序；不同工具、方法或负载不要混算。wrk 提供精确头填充；Vegeta 根据固定请求头、Host 和 Content-Length 计算应用层目标长度，发布前在直连网络核验真实线上长度。原始应答可占据大量磁盘，尤其是 256 KiB 格；预先预留空间或拆轮，不以截断原始体冒充完整验证。
- `manifest.json`、`machine.json`、`commands.jsonl`、`nginx.conf`、`functional.json`、`exit-codes.tsv` 保留用途、revision、配置/工具散列与版本、拓扑、退出码及双端复用；`timings.csv`、`counters.csv`、`summary.csv` 和 `paired.json` 逐格保留轮次、原始分子/分母和样本量。监测失败/不可用不能当成读数零。`metrics.txt` 在 1D 明确标为无 UrProxy，非模拟指标。原始性能数据不入库。
- 统计单位是**同一对轮次**；取臂1/臂0比，按轮次重采样 95% 区间；A/A 吞吐区间完全落在 [0.95,1.05] 才标稳定。不以错误请求换快，不通过降样本门讨好 P99.9；成功样本每格每臂每轮 ≥100000 才给该轮 P99.9。客户端不足发、任一侧饱和、A/A 未稳、配对缺失或 PMU 不可用都应明确记录，不宣称优胜。合成 Python origin / Lua 完整内容验证可能先饱和，先报告两个直连控制；低于计划到达率或出现积压时先解决生成器/源端瓶颈。不同 arm 的进程状态、池预热须记录；本 runner 的前几步已建立连接，并非冷池试验。

## 阶段 2 / 3 交接

挂上真实 UrProxy 后，逐笔检查请求边界/资源回收、早响应和不可复用、异常 origin 恢复、ready 转换，再分别强制 A=epoll、B=uring 并记录实际 buffer 模式及失败退出；不能用 `auto` 降级冒充 B。NGINX 显式 HTTP/1.1、Connection 清除、流式请求和响应、禁重试/压缩/访问日志、固定 RR 和两个上游；其 upstream `keepalive 64` 是每 worker 总闲置上限，**不是**每节点 32 的同义词；`max_conns` 与同一 worker 的所有 FD 预算也不可直接相等。对齐双方的 worker、超时、请求上限、健康状态与观测开销，不能匹配的参数单列。增加慢读/过载/中断和 50/80/95% 开环负载；p99.9 只从客户端原始成功样本得出。raw capture 比较前端和上游实际消息；运行阶段 2 前不对 UrProxy 健康、性能作任何结论。

正式归因另开观察轮：代理进程/CPU 范围的 `perf stat`、短 `strace -f -c`、`vmstat -w 1`、指定 CPU 的 /proc/softirqs、/proc/stat、RSS、FD；需要时独立计稳态分配，不把跟踪轮性能当主数据。区分请求数、SQE/CQE/批数、系统调用数，不把内核后台和其他任务的时间全部归给代理。不可用事件记 N/A。

## 阶段 3：真实引擎和论文证据

上面的 `run.py baseline` 始终是阶段 1D 的直连/Nginx，不是论文里的 UrProxy 多臂比较。现在使用 [`phase3.py` 和四角色网络入口](../docs/phase3.md)；[实测记录](../docs/evidence/phase3/README.md)区分正式格和机制演练。
