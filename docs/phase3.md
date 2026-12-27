# 阶段 3：比较代理，先证明测的是同一种请求

对应《UrProxy 技术设计：让一次完成事件对应一份仍然有效的资源》§7、§8 的“比较与论文证据”。研究问题不是“io_uring 应该比 epoll 快多少”，而是：在相同合法报文、相同上游池、相同硬件资源下，**哪条路径的有效完成率、成功请求尾延迟、进程 CPU 与系统调用发生了什么变化**？这几个量分别作答。功能边界沿用[阶段 2](phase2.md)。实际结果、退化和未测项见[本次证据](evidence/phase3/README.md)。不把工具可运行当作性能更好。

## 指标和判定

|证据|本章如何计算|不能据此声称|
|---|---|---|
|闭环容量|wrk 的 Lua oracle 校验状态、响应体每个字节和线程内未完成请求号；有效响应数 / wrk 实际测量时长|wrk 无逐请求成功原样本；其汇总分位不是开环 P99.9。并发时 wrk 的 ID 校验域是 worker，不证明同一 worker 不同连接间的回包顺序|
|开环交付|Vegeta 固定到达率；逐结果校验方法、目标、请求号、200、响应头 ID / 长度、真实正文及捕获字节。另列计划/发出/缺失、超时、正确完成和稳态窗口内完成，统计最后请求完成超出窗口的排空时间|在远低于容量的负载下，各臂都完成目标 RPS 不意味着同等容量；只看成功分位不表示超时也变快|
|成功响应 P50/P90/P99/P99.9|客户端每臂每轮原始记录按 nearest-rank；每个参比臂每轮 ≥100,000 成功请求才计算该轮 P99.9|不得合并七轮凑阈值或比较不同拓扑的尾延迟|
|配对不确定性|每轮候选/参照；对轮次而非请求重采样 5,000 次，给比率中位数的 95% 百分位区间。A/A 对**该指标**的区间须完全在 `[0.95,1.05]`|稳定带是预登记筛查，不是“等效性证明”；未定不是 0%，不同指标不合成为单一胜者|
|内核与用户态成本|独立 `perf` 用户态 cycles/instructions、短 `strace -f -c`、vmstat、代理 CPU 集 `/proc/softirqs`/`/proc/stat`、目标进程 CPU/RSS/FD；单独构建的 Ring 审计核对整个运行期实际 SQE 入队和最终 CQE 收割|`io_uring_enter` 不是 SQE 数；应用提交批数不是系统调用数；软中断计数是核上的所有来源而非全归代理；RSS 求和会重复共享页，不是物理占用|

强制三条路线：A=`epoll/pool`、B1=`uring/pool`、B2=`uring/provided`，外部参照 C=Nginx。每个 UrProxy worker 的启动日志必须与预期**逐个**相符，管理端 ready；不接受 `auto`、静默降级或某个“看起来差不多”的代理。每臂新建两个带请求/数据连接计数的受控源站和一个代理；用同一客户端连接做八笔混合 GET/HEAD/POST 校验（含回包 ID、完整正文、上游复用），然后独立预热。主计时只是正常的一次发送或读取完成路径；未开启 `SEND_ZC`、multishot，也未禁用/绕过系统的权限检查。

Nginx 匹配 worker 数、CPU、两个 RR 源站、HTTP/1.1、上游复用/超时、流式请求及响应、关闭压缩、访问日志和重试，使用其正常的 TCP_NODELAY。尚不同：Nginx 的每 worker 总闲置上限不等于 UrProxy 的每节点上限；两者的 active 上限、超时边界、健康检查和管理线程语义也不同。因此 **Epoll vs 两种 Ring** 才是引擎比较，Nginx 是整机应用参照。Python 源站、Lua/Go 验证器、共享主机的缓存与调度都可能成为瓶颈；直连 headroom 门不等于物理 CPU 独占。

## 复现接口

所有流量仅到自建回环或隔离的固定私有网段。以下命令在仓库根目录运行，`$OUT` 必须在 checkout 外；每格目录不存在才能启动，不覆盖失败样本。Nix 从 `npins/sources.json` 固定 revision 和 NAR hash，依赖由 `Cargo.lock` 固定。保留实际二进制摘要及工具版本。没有 Nix 时可供应同版工具，自行记录来源并重新做 A/A，不能与已发表轮次续接。

```sh
tools=$(nix-build --no-out-link default.nix -A researchTools)
export PATH="$tools/bin:$PATH"
cargo build --release --locked -p urproxyd
OUT=/tmp/urproxy-paper-$(date -u +%Y%m%dT%H%M%SZ)
mkdir -p "$OUT"
# 在共享机器上所有计时、归因和压力用例使用同一把锁；其他任务不要同时编译。
LOCK=${URPROXY_BENCH_LOCK:-/tmp/urproxy-bench.lock}
# 决定研究集合。list 只是列清单，不运行；全笛卡尔积不是本次实测覆盖。
python3 bench/phase3_matrix.py list > "$OUT/catalog.jsonl"
flock -x "$LOCK" python3 bench/phase3.py smoke --out "$OUT/local-smoke"
flock -x "$LOCK" python3 bench/phase3_wire.py --out "$OUT/wire"
flock -x "$LOCK" python3 bench/phase3.py formal --workers 1 --connections 1 --threads 1 --out "$OUT/closed"
# 四个网络命名空间共用 Linux 内核，各有私有 veth，没有默认路由、NAT 或宿主端口。
# 先在同一拓扑同一报文校准；--rate 用该格最低可持续闭环容量的预登记比例，而非最快臂。
flock -x "$LOCK" python3 bench/phase3_netns.py smoke --connections 16 --out "$OUT/ns-pilot"
RATE=$(PYTHONPATH=bench python3 -c 'import sys;from pathlib import Path;from phase3_matrix import derive;print(derive(Path(sys.argv[1]),50)[0])' "$OUT/ns-pilot")
flock -x "$LOCK" python3 bench/phase3_netns.py formal --tool vegeta --connections 16 --rate "$RATE" --out "$OUT/ns-open"
python3 bench/phase3_report.py "$OUT/closed"
python3 bench/phase3_export.py export "$OUT/closed" --out "$OUT/share-closed"
python3 bench/phase3_export.py redraw "$OUT/share-closed"
```

`formal` 固定 20s 预热、60s 测量、7 轮；`smoke` 1s 验证 runner，统计上不能判胜。每格先分别直连两个 origin（闭环使用相同负载；开环以计划到达率的 125% 检查余量），再完成 7 对 A/A；候选交叉块共享同轮同一参照，参照在轮首/轮尾平衡，候选在轮内以固定种子洗牌，不会同时跑。一个含三个候选的正式格约 59 分钟，不能把 1 秒 smoke 拼成 60 秒主测。闭环两路直连各须达到最快代理的 110%；开环两路直连都要交足更高到达率。错误、非预期超时、丢样本、后端不符、A/A 不稳或没有对照余量时，保留原数但不给该指标胜负。

`phase3_matrix.py run --cell ID --out DIR` 支持只跑指定格，由 `--calibration DIR` 提供闭环校准。闭环范围：w1/w4，c1/16/128/512，GET 两种头 × 三种应答体，POST 1/64KiB；开环有 50/80/95/120%，120% 是过载观察，不是稳态收益。五个 `ablate-*` 单独改变批量、上/下游保活、LC 或一致性哈希，参照均为 Ring Pool；普通 B1/B2 则独立对比 buffer path。`stress-slow-reader` 有一条独立小接收窗口的验证慢流，`stress-overload` 为拥有的源站注入 10ms 每次延迟，不是生产异常率。`scripts/phase2_integration.py` 还验证过载隔离、故障摘除/恢复等功能；它不是一个基准样本。

配置不会把示例中的每 worker **126** 误算成 512：c 及额外慢流可全部偏到一个 `SO_REUSEPORT` worker。每个 worker 核对 `min(C, floor((blocks-reserve)/(2H)), floor((op_slots-control_slots-1)/4))`，按该值和 worker 总数生成人数/体块/头 scratch 预算。源站和生成器另占物理核；不用 SMT 兄弟冒充不同核。记录 /proc/cpuinfo 中核拓扑、当前 affinity；主机以外的网络、IRQ 独占、频率策略或硬件计数器看不见时明确记 N/A。

## 原始证据和空间边界

每格的 `schedule.json`、`manifest.json`、`machine.json`、`timings.csv` 和 `exit-codes.tsv` 记录输入、实际顺序、时长和返回码；每臂保留原配置、真实启动日志、温身/测量的指标快照、源站计数、CPU快照、wrk 原始输出或 Vegeta 的 `*.requests.csv.gz`。普通格不接受错误内容或未完成配对。停止 origin 用 SIGTERM，退出记录 `-15` 是预期清理；被中断的测量臂不会标作成功。`phase3_report.py` 离线重建 `summary.csv`、`resources.csv`、`paired.json` 和吞吐图；`phase3_export.py` 导出一份可独立重画的紧凑包，并列出每个本地原始文件的 SHA-256。公开包不含主机其他进程、私有目录或凭据。

Vegeta 按期望体长**多取 1 字节**以识别超长应答，`attack → encode → validator` 通过管道；解码并比对完整期望模式和 ID、长度、状态、传输错误，再保留每请求的发起时间、耗时、已捕获/实际解码字节数、SHA-256 和判定。错误或过长样本不算成功，截断的过长体不冒充完整线速字节。原始体不完整地落盘再宣称“验证了内容”是不允许的；也不能用 `-max-body=0` 把请求统计成零字节。256 KiB 格 / 100,000 次采样若同时保留 `.bin` 和 Base64 JSONL 约需 **57 GiB/臂**（未计头部/预热）；这里的流式检查省磁盘，计算代价仍存在，故有实际到达率和 headroom 门。

## 独立归因与 KVM

```sh
flock -x "$LOCK" python3 bench/phase3_observe.py --kind perf --binary target/release/urproxyd --out "$OUT/perf"
flock -x "$LOCK" python3 bench/phase3_observe.py --kind strace --binary target/release/urproxyd --out "$OUT/strace"
cargo build --release --locked -p urproxyd --features urproxy-io/bench-counters --target-dir "$OUT/counted-target"
flock -x "$LOCK" python3 bench/phase3_observe.py --kind ring-counts --binary "$OUT/counted-target/release/urproxyd" --out "$OUT/ring-counts"
nix-build default.nix -A checks.stage3VM  # 需 KVM；四台 NixOS 虚机，每路验证小流量，并非发表用的 CPU 绑定
```

`bench-counters` 默认不编译进主计时二进制；只在专门的观察构建上记 SQE 入队、实际收割的终结 CQE 和批大小，含预检以后的工作、直至干净 drain，不含新 ring 发布前的启动 NOP。`strace` 也覆盖受控进程生命周期和预检流量，注明分母，不当作无跟踪吞吐。主计时、观察和虚拟化各自成表。P-state、网卡 IRQ 与环境隔离不能完全控制时，不给“io_uring 普遍快于 epoll”或跨平台结论。

**辅助证据导出。** `phase3_supplement.py --out DIR --screen 标记=原始格 --observe 观测目录 --tcp 对照目录 --wire 线长目录` 将逐臂合法/错误/超时、过载丢 offer、观测工具可用性和 SQE/CQE 等写成 CSV；`--screen`、`--observe` 可重复。附录保留已完成的无效/过载臂，不从一秒筛查计算“显著提升”。观察构建还记录工作池的用户态活租约峰值和关闭时余额：普通池在提交前领租约，provided 在 CQE 确认 BID 时才把租约交给用户态，后者不含已交内核但尚未收割的预留，不能把两者峰值之差当作节约的常驻内存。原始进程快照同时保留当前 RSS、按 PID 的 VmHWM 和 FD；多进程 VmHWM 之和只是各自生存期峰值之和，未必同时出现。
