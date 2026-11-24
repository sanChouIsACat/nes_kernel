# 实验计划与统计模块改造方案

> 分支：`feat/metrics-extension`（基于 `feat/step1-worker-resource-model` @ `4288d4db92`）
> 状态：设计稿，待实现
> 适用范围：本文档只记录**已选定**的实验，以及为跑这些实验而必须给 NES 增加的统计能力。

---

## 0. 选定的实验

| 编号 | 实验 | 变量 | 主要指标 | 是否需要改系统 | 依赖记录 |
|---|---|---|---|---|---|
| E1 | 吞吐-在途时间曲线 | 输入速率 | 吞吐、`onlinetime` 分位 | 需要（`onlinetime`） | R1 |
| E2 | 链路边限速下的退化 | 带宽 × RTT | 吞吐保持率、`onlinetime` | 需要（同 E1） | R1 |
| E5 | 跨节点字节 | 放置算法 × 负载 | 每边 bytes/s、跨节点占比 | **不需要**（OS sidecar） | R5 |
| A3 | 临时节点获利 | $\lvert N_i\rvert$、α、β | 每节点 utility、每算子 money | 需要（执行时间 + 支付明细） | R1、R2、R4 |
| A4 | 预算平衡 | 同一批数据跑两次 | $\sum t_i-\Delta C$ | 需要（支付明细） | R4、R5 |
| B1 | 最优性 gap | $\lvert O\rvert,\lvert N\rvert$ | 归一化 gap | **不需要**（纯外部模拟） | — |
| C1 | 放置阶段耗时 | $\lvert O\rvert,\lvert N\rvert,\lvert N_i\rvert$ | 分阶段墙钟时间 | 需要（优化器埋点） | R3 |
| C2 | 支付步骤开销 | $\lvert\mathcal A\rvert=\bar\alpha/\delta$ | 支付耗时、重跑次数 | 需要（支付循环埋点） | R3 |

---

## 1. 统计模块设计

### 1.1 设计约束

1. **热路径只做两件事**：采集 + 打标，写入 sidecar 能取到的无锁环形缓冲。热路径上**不允许**：加锁、堆分配、序列化、syscall、日志。
2. **循环写**：环形缓冲满即覆盖/丢弃，绝不阻塞执行；丢弃必须计数。
3. **一个 sidecar 线程**：负责给每条记录补**墙钟时间戳**，并写入外部存储（本地磁盘文件；或一块跨进程可访问的共享内存）。
4. **外部采集**：阿里云 LogTail 从落盘目录采集，写入 SLS；NES 不直接依赖 SLS SDK。
5. **可关闭**：编译期开关 + 运行期 YAML 开关；关闭时不产生任何热路径开销（编译期关闭走 `NullSink`）。

> 注意区分两种 sidecar：
> - **内嵌 sidecar 线程**（本节，进程内，指标管线）
> - **网络 sidecar**（§3.3，OS 层，采跨节点字节；与 NES 无关）

### 1.2 数据流

```
[worker 线程 0] ─┐
[worker 线程 1] ─┤  每个线程一个 SPSC 环形缓冲（定长记录，无锁）
[worker 线程 n] ─┤        │
[optimizer 线程]─┘        │  sidecar 线程每 drain_interval 轮询所有 ring
                          ▼
                  补墙钟时间戳 + 轮转写文件
                          ▼
              /var/log/nes-experiments/<node>/<stream>/<file>.jsonl
                          ▼
                    LogTail（文件采集） → SLS
```

- 每个进程（coordinator、每个 worker）各跑一个 sidecar 线程，各写各的目录。
- 记录里带 `node_id`，分析时按 `node_id → host` 映射（R0）还原拓扑。

### 1.3 热路径写什么

只写**定长 POD 记录**（`static_assert(std::is_trivially_copyable_v<T>)`），字段见 §2。

时间戳在热路径取 `std::chrono::steady_clock::now()`（单调，跨线程可比，不受 NTP 跳变影响）；
墙钟时间由 sidecar 统一补，理由：热路径调 `system_clock` 会引入 vDSO 抖动，且 NTP 跳变会污染数据。

### 1.4 数据面环形缓冲 / 控制面队列

两类记录走两条路：

| 类别 | 记录 | 通道 | 能否丢 |
|---|---|---|---|
| 数据面 | `task` | 每线程定长环（SPSC，无锁） | **可以丢**，丢弃计数上报 |
| 控制面 / 流程面 | `node`、`pipeline`、`placement`、`payment` | 每线程 `ControlRecordQueue`（mutex + deque，无界） | **不能丢** |

控制面记录不在热路径上：`node` 每进程一次，`pipeline` 每条流水线启动一次，`placement`/`payment` 在规划阶段产生。丢了它们后果比丢 task 严重得多——少了 `node` 记录就没法把 `nodeId` 映射回 host，少了 `pipeline` 记录 A3 的 join 就断了，少了 `payment` 记录账目就是错的。所以它们进无界队列、不设丢弃策略；`loss.jsonl` 只统计数据面环的丢弃。

数据面环形缓冲的参数：

| 项 | 取值 | 说明 |
|---|---|---|
| 粒度 | 每线程一个 | 避免多写者竞争；sidecar 轮询 |
| 容量 | 2^18 条（约 16 MiB @64B） | 按吞吐可调 |
| 满时策略 | **丢弃最新**（`DROP_NEWEST`，默认） | 环形复用、绝不阻塞；丢弃数必须上报。可选 `OVERWRITE_OLDEST`：生产者继续写、消费者跳过被回收的记录，适合「最新样本更重要」的场景 |
| 丢弃计数 | 每线程 `dropped` / `overwritten` 计数器 | sidecar 在变化时写一条 `loss` 记录，用于对账 |
| 写入成本 | ~20–40 ns（一次指针推进 + memcpy） | 无锁、无分配 |

**为什么默认丢最新而不是覆盖最旧**：SPSC 环上「覆盖最旧」意味着生产者会写消费者正在读的槽，严格来说是一次数据竞争；「丢最新」只让生产者放弃本次写入，消费者读到的永远是完整记录。两者都满足「循环复用 + 不阻塞」，实验关心的是稳态分布，丢哪一端都可以，关键是**丢弃必须可见**——`loss.jsonl` 里能看到 `dropped`/`overwritten`。

### 1.5 时间戳语义（两段式）

```
热路径：steady_ns  = steady_clock::now()            // 单调
sidecar：wall_now  = system_clock::now()            // 每批取一次
         wall(i)   = wall_now - (steady_now - steady_ns(i))
```

- 误差 = 一批内的 steady 漂移（纳秒级）+ 一次 system_clock 采样（µs 级），足够。
- 每条落盘记录额外带 `ts`（Unix epoch ms，sidecar 补）。
- 同一台机器内比较用 `steady_ns`，跨机器对齐用 `ts`。

### 1.6 落盘与 SLS

- 目录：`<spool_dir>/<node_id>/<stream>.jsonl`（**固定文件名，追加写，不轮转**）
- `stream` ∈ `task | pipeline | placement | payment | node | loss`
- 格式：JSONL，一行一条；字段名即 §2 的列名
- 落盘策略：sidecar 每轮 drain 后 `flush()`；进程退出前做最后一次 drain + flush，所以短实验也不会丢尾巴
- 保留：由外部（LogTail 消费进度 / cron）负责清理，NES 只追加
- LogTail：文件采集模式，采集路径固定为 `<spool_dir>/*/<stream>.jsonl`，解析模式 JSON，topic 按 `node_id` 分

```json
{
  "configName": "nes-experiments",
  "inputType": "file",
  "inputDetail": {
    "logPath": "/var/log/nes-experiments/*/*.jsonl",
    "logType": "json",
    "topicFormat": "default",
    "filePattern": "*.jsonl"
  }
}
```

> **已确认（2026-11-24）**：不轮转，固定文件名追加。理由：LogTail 对「按时间轮转 + 通配目录」的 inode 跟踪不可靠，而固定路径下追加写不需要跟踪 rename。代价是文件会持续变大，由 LogTail 的采集位点 + 外部清理策略兜底。

### 1.7 配置

对应的 C++ 结构（`NES::Metrics::MetricsConfig`，见 `nes-common/include/Metrics/Metrics.hpp`：

```cpp
MetricsConfig config;
config.enabled = true;
config.spoolDirectory = "/var/log/nes-experiments";
config.nodeId = "worker-1";        // 目录名
config.nodeOrdinal = 1;            // 记录里的 nodeId
config.taskCapacity = 1u << 16;    // 每线程 task 环容量
config.drainInterval = std::chrono::milliseconds(10);
config.overflowPolicy = OverflowPolicy::DROP_NEWEST;
```

```yaml
# worker 进程（worker 自己的配置文件 / CLI 参数）
worker:
  experiment_metrics:
    enabled: true
    spool_directory: /var/log/nes-experiments
    node_id: worker-1
    node_ordinal: 1
    drain_interval_ms: 10

# 协调器（拓扑 YAML 的 optimizer 段）
optimizer:
  experiment_metrics:
    enabled: true
    spool_directory: /var/log/nes-experiments
    node_id: coordinator
    node_ordinal: 0
    drain_interval_ms: 10
```

- 采样（`sample_ratio`）尚未实现：如果需要降量，先在热路径调用点做取模，再在 sidecar 里聚合成 1 s 窗口。

### 1.8 开销预算

| 项 | 估算 |
|---|---|
| 单条记录写入 | 20–40 ns + 48–64 B memcpy |
| 记录速率 | 1 个 task ≈ 1 个 4 KiB buffer；50k task/s → 3.2 MB/s |
| 目标开销 | 吞吐下降 < 2%（E1 同负载 on/off 配对验证） |

若实测超预算：先降 `sample_ratio`，再把 sidecar 的 1 s 聚合打开（热路径不变）。

---

## 2. 记录 schema

记录里的 id、计数和时长都用 `NESStrongType` 包装，落盘时才取 `getRawValue()`：`MetricNodeId`、`MetricTaskId`、
`MetricTupleCount`、`MetricTimestampNs`、`MetricWallClockMs`、`MetricDurationNs`、`MetricOperatorCount`、
`MetricWorkerCount`、`MetricBidCount`、`MetricRecordCount`，加上已有的 `PipelineId`、`OperatorId`、`ComputeCapacity`、`MemoryCapacity`、
`Payment`、`UnitReward`、`Coefficient`。这样 `nodeId`、`taskId`、`tuples` 之类的值在编译期就不会互相赋值。

所有记录都隐含 `ts`（sidecar 补的墙钟 ms）与 `node_id`。

`query_id` 是**定长 40 字节字符串**，内容是**流查询的分布式 id**（`DistributedQueryId`）。NES 的 `QueryId` 里还有一个 worker 本地的 UUID，那个只在本 worker 内有意义，落盘时**不写**——否则不同 worker 的记录会各用各的键，A3 就没法把 task 记录和 payment 记录对上。

### R0 `node_meta`（每进程启动一次）

| 字段 | 类型 | 说明 |
|---|---|---|
| `node_id` | u32 | worker 序号 |
| `host` | string | `host:port`，与拓扑 YAML 一致 |
| `kind` | string | `STABLE` / `TEMPORARY` |
| `compute_capacity` | u64 | $F_n$ |
| `memory_capacity` | u64 | $M_n$ |
| `alpha` | f64 | 能耗系数（部署时注入） |

### R1 `task`（热路径，每个 task 一条）

| 字段 | 类型 | 说明 |
|---|---|---|
| `query_id` | char[40] | 流查询的分布式 id（`DistributedQueryId`） |
| `node_id` | u32 | 执行该 task 的 worker |
| `pipeline_id` | u64 | |
| `task_id` | u64 | 引擎内单调 |
| `enqueue_ns` | u64 | task 入队时刻（steady） |
| `start_ns` | u64 | 开始执行（steady） |
| `end_ns` | u64 | 执行完成（steady） |
| `tuples` | u32 | 该 buffer 的元组数 |

派生量：

```
wait_ns   = start_ns   - enqueue_ns     // 排队时间
exec_ns   = end_ns     - start_ns       // 执行时间（A3 用）
online_ns = end_ns     - enqueue_ns     // 在途时间（E1/E2 用）
```

> 语义说明：本设计把 `onlinetime` 定义为**在途时长**（入队到完成），而不是「时刻」。若你要的是时刻，字段应为 `online_ts`，请确认（§6 问题 1）。

**为什么用它替代「队列长度」**：worker 的执行引擎按 task 乱序消费，且不像云端调度器那样按 query 分区，所以全局队列长度既不能归因到某个查询，也不能反映某条流水线的堆积——长度增加可能只是别的查询在跑。可归因的替代量有两个，都由 R1 派生：

- `online_ns` 的分位数（在途时间）；
- **在途 task 数**：同一 `(query_id, pipeline_id)` 在某个时刻处于 `[enqueue_ns, end_ns)` 区间的 task 数量。记录在 task 完成时写出，但带上了 `enqueue_ns`，所以可以事后做扫描线重建：每个记录在 `enqueue_ns` 处 +1、在 `end_ns` 处 −1，按 1 s 桶聚合即得在途数时间序列。

E1/E2 两个都报，互相印证：饱和时在途时间会抬升，在途 task 数会持续增长。

**投影**：
- E1/E2：按 `(query_id, node_id)` 聚合 `online_ns` 的分位数（p50/p99），以及按 pipeline 的在途 task 数。
- A3：按 `(query_id, node_id, pipeline_id)` 聚合 `exec_ns`。

### R2 `pipeline_meta`（每个 pipeline 启动时一条）

| 字段 | 类型 | 说明 |
|---|---|---|
| `query_id` | char[40] | 流查询的分布式 id（`DistributedQueryId`） |
| `node_id` | u32 | |
| `pipeline_id` | u64 | |
| `operator_ids` | u64[] | 该 pipeline 内的算子（按链序） |
| `is_sink` | bool | 该 pipeline 是否是 sink pipeline；源不构成 ExecutablePipeline（源线程直接向下游吐 buffer），所以没有 `is_source` |

这就是 A3 里「一个 pipeline 里有哪些 operatorId」的来源。**只写一次**，任务记录只带 `pipeline_id`，分析侧 join。

### R3 `placement`（C1/C2，coordinator 进程）

| 字段 | 类型 | 说明 |
|---|---|---|
| `query_id` | char[40] | 流查询的分布式 id（`DistributedQueryId`） |
| `phase` | string | `total` / `baseline` / `knapsack` / `payment` / `decompose`（eligibility 与 knapsack 在同一个循环里，合并计时） |
| `duration_ns` | u64 | 该阶段墙钟 |
| `op_count` / `node_count` / `temp_node_count` | u32 | 实例规模 |
| `grid_size` | u32 | $\lvert\mathcal A\rvert$（仅 payment） |
| `reruns` | u32 | 支付重跑次数（仅 payment） |
| `feasible` | bool | 是否得到合法放置 |

### R4 `payment`（A3/A4，coordinator 进程 + 通知）

| 字段 | 类型 | 说明 |
|---|---|---|
| `query_id` | char[40] | 流查询的分布式 id（`DistributedQueryId`） |
| `worker` | char[64] | 临时节点的 host；支付在协调器上算，协调器不知道远端节点的数值 id，靠 R0 的 `node` 记录做映射 |
| `operator_id` | `OperatorId` | 被认领的算子；汇总行用 `OperatorId::INVALID`（0，真实算子 id 从 1 开始） |
| `money` | f64 | 该算子分到的支付 = $r_i\cdot F_o(o)$ |
| `unit_reward` | f64 | $r_i$ |
| `allocated_compute` | u64 | $X_i$ |
| `node_total` | f64 | $t_i$ |
| `payment_ms` | f64 | 该节点支付计算耗时 |
| `alpha_reported` | f64 | 报价 $\hat\alpha_i$（注入值，实验已知） |

### R5 `net`（E5/A4，OS sidecar，不进 NES）

| 字段 | 类型 | 说明 |
|---|---|---|
| `ts` | u64 | 采集时刻（ms） |
| `src` / `dst` | string | `host:port`（由五元组映射） |
| `bytes` / `pkts` | u64 | 1 s 增量 |
| `iface` | string | veth / eth |
| `cross_node` | bool | `src != dst` |

---

## 3. 逐实验设计

### 3.1 E1 吞吐-在途时间曲线

**目的**：在不同输入速率下比较各放置策略的吞吐上界与在途时间增长，找 MST。

**变量**：输入速率 $r\in\{10k,20k,50k,100k,200k,300k,500k,750k,1M\}$ events/s（先做 3 点预实验定范围）。
**固定**：拓扑（先 8 节点：3 稳定 + 2 临时 + 源/汇）、查询（Nexmark q5/q8 或 YSB）、β、α、δ。

**指标**：
- 吞吐 = 源端实际发出元组数 / 稳态时长（**源端测量，不依赖引擎埋点**）
- `onlinetime` 的 p50/p99（R1）
- 在途 task 数（按 pipeline，R1 扫描线重建；这是「队列长度」的可归因替代量）
- MST = 源端达成率 ≥ 95% 且 `onlinetime` p99 不随 $r$ 线性增长的最大 $r$

**基线**：`DISTANCE_ILP`（NES 默认）、P^B（stable-only）、MGPA、Greedy-cost、Greedy-locality、Random-feasible。

**做法**：
1. 每档速率预热 30 s、稳态采 60 s、重复 10 次；
2. 关闭 turbo、固定 CPU 亲和，记录 CPU 型号；
3. 同一份输入文件、同 seed，保证不同策略的输入一致；
4. 报中位数 + IQR，配对比较用 Wilcoxon。

**产出**：吞吐 vs 速率折线 + p99 `onlinetime` vs 速率折线（双图，共享横轴），标 MST。

**注意**：本实验的「延迟」用 `onlinetime` 代理，**不**测端到端事件时间延迟（那需要 sink 侧打点，本期不做，写进 limitation）。

### 3.2 E2 链路边限速下的退化

**目的**：放置差异只有在链路带宽有差异时才有物理意义；测各策略在受限边下的吞吐保持率。

**变量**：选定一条关键边 $e^{*}$（**规则**：基线放置下字节最大的跨节点边，保证对比公平），
带宽 $\{1,10,100\}$ Mbps × RTT $\{5,50\}$ ms，共 6 组 + 1 组不整形对照。

**指标**：吞吐保持率（相对不整形）、`onlinetime` p99、是否出现丢弃/超时。
**基线**：同 E1。
**做法**：在容器 netns 内对 veth 做 `tc qdisc add ... tbf` + `netem delay`；先用 iperf3 标定实际带宽与 RTT；用 E5 的 sidecar 验证整形生效。

**注意**：
- 整形必须在**容器内**做，宿主机 `tc` 看不到 veth peer；
- $e^{*}$ 对每个基线都要报告（基线可能选中不同边），否则「只挑对 MGPA 有利的边」会被质疑。

### 3.3 E5 跨节点字节

**目的**：把「跨节点流量」做成一等指标，与吞吐并列。

**变量**：放置算法 × 负载（与 E1 共用同一次运行，避免重复实验）。
**指标**：每边 bytes/s、跨节点字节占比 = 跨节点 bytes / 总发出 bytes、总 bytes。

**实现（不动 NES）**：OS 级 sidecar
- 首选：eBPF，挂 `tcp_sendmsg` / `tcp_cleanup_rbuf`，按 socket 五元组累加 bytes；
- 兜底：`ss -tinp` 1 s 轮询 + `/sys/class/net/*/statistics`；
- 映射：`(src_ip, src_port, dst_ip, dst_port) → (host_i, host_j)`，用拓扑 YAML 的 `data_address`；
- 输出：R5，写入同一个 spool 目录，LogTail 一起采。

**验证**：与 `tc -s qdisc` 的字节计数对账，误差 < 1%。

**注意**：同节点流量（回环/同 worker）必须单独标记，不能混进跨节点统计。

### 3.4 A3 临时节点获利

**目的**：对每个临时节点，验证实测获利 ≥ 0（IR），并与模型预测对比；给出「钱花在哪个算子上」。

**变量**：$\lvert N_i\rvert\in\{1,2,4,8\}$；α 分布（低/中/高三档，重尾）；β。
**指标**：
- 模型获利：$U_i=t_i-\alpha_i X_i$（R4）
- 实测获利：$t_i-\alpha_i\cdot c(\sum \text{exec\_ns})$，其中 $c$ 是「每 $F_o$ 单位对应秒数」的标定系数
- 每算子 money、每节点 $X_i$、认领算子数

**需要的三处改造**：
1. **执行引擎拿 task 时记录执行时间** → R1 的 `start_ns/end_ns`，标签 `(query_id, node_id, pipeline_id, exec_ns)`；
2. **支付时记录每算子 money** → R4，标签 `(query_id, node_id, operator_id, money)`；
3. **pipeline → operatorIds 映射** → R2，在 pipeline 启动时写一次。

**实现要点**：
- 引擎侧钩子已存在：`ThreadPool::WorkerThread::operator()(WorkTask&)` 已发 `TaskExecutionStart/TaskExecutionComplete` 事件（`nes-query-engine/QueryEngine.cpp`），把记录写进 ring 即可；
- `WorkTask` 目前没有入队时间，需在 `emitWork` / `addInternalTask` 构造 task 时打 `enqueue_ns`；
- `Pipeline` 的算子链通过 `getRootOperator()` + `getChild()` 可得，但 `RunningQueryPlanNode` 只留 `pipeline_id` 与 `stage`，所以 operatorIds 必须在 `PipeliningPhase` 构造 Pipeline 时取好并带到 worker。

**标定**：用单算子微基准测「每 $F_o$ 单位对应的秒」，否则实测获利不可比。
**产出**：每节点获利柱状（模型 vs 实测）+ 模型/实测散点。

### 3.5 A4 预算平衡

**目的**：平台付出去的钱，和它省下的钱，差多少。

**定义**：
- 平台在 MGPA 下的支出 = $\sum_i t_i+\sum_{n\in N_j}\alpha_n F_n^{\text{used}}$
- 基线放置下的支出 = $\sum_{n\in N_j}\alpha_n F_n^{\text{used}}$（无支付）

**做法（同一批数据跑两次）**：
- run A：MGPA 放置；
- run B：基线放置（P^B 或 `DISTANCE_ILP`）；
- 两次输入必须完全相同（文件源 + 固定 seed），用 checksum 验证结果一致（放置不该改变语义）。

**指标**：赤字/盈余 $=\sum t_i-\Delta C$；每节点支付；能耗差（RAPL，若可用）。
**采集**：R4 + R5 + RAPL（OS 侧，脚本采）。
**注意**：$\Delta C$ 要区分「模型成本差」与「实测能耗差」，两个都报；10 次配对取中位数。

### 3.6 B1 最优性 gap（纯外部模拟）

**目的**：MGPA 离最优有多远。

**做法**：不进系统。
1. 生成 JSON 实例：图 $G$、拓扑 $T$、$F_n/M_n$、$F_o/M_o$、β、α、$\mathcal A$；
2. Python 参考实现（**论文原目标**的精确求值 + 可加近似 $\sum\Delta$），枚举所有合法放置（$\lvert N\rvert\le5,\lvert O\rvert\le10$，$5^{10}\approx10^7$ 可在秒级完成）；
3. 与 C++ `placeMGPA` 的输出**对拍**（先用 `MGPAPlacementTest` 的 18 个实例确保两边一致，否则 gap 无意义）。

**指标**：$\text{gap}=(\Phi^{*}-\Phi)/\lvert\Phi^{*}\rvert$；同时报「可加 $\sum\Delta$」与「真实 $\Delta\Phi$」的差。
**产出**：gap 箱线图（按 $\lvert O\rvert$ 分组）+ gap 分解。

### 3.7 C1 放置阶段耗时

**目的**：放置本身有多贵；分阶段拆开。

**变量**：$\lvert O\rvert\in\{10,20,50,100,200\}$，$\lvert N\rvert\in\{5,8,16,32\}$，$\lvert N_i\rvert\in\{0,2,4,8\}$。
**指标**：每查询的墙钟时间（ms），分阶段：baseline / eligibility / knapsack / payment / decompose；标签 `(query_id, placement_ms)`。
**采集**：R3。
**改造**：`QueryOptimizer::optimizeWithPayments` 增加 `queryId` 参数（`StatementHandler` 里 `statement.id` 在 optimize 之前就已存在），各阶段用 `steady_clock` 计时。
**注意**：单查询测量（多查询并发会串行化，污染数据）；冷启动与热缓存分开报；报 p50/p99。

### 3.8 C2 支付步骤开销

**目的**：关键值支付要重跑 $\lvert\mathcal A\rvert$ 次分配，代价是多少；二分优化能省多少。

**变量**：$\lvert\mathcal A\rvert=\bar\alpha/\delta\in\{10,20,50,100,200\}$。
**指标**：支付总耗时、单次重跑耗时、重跑次数；对比二分临界值（$X_i(s)$ 单调 ⇒ $O(\log\lvert\mathcal A\rvert)$ 次）。
**采集**：R3 的 `payment` 阶段（`reruns`/`grid_size`）。
**注意**：支付在 coordinator 上，报告时区分「每查询」与「每临时节点」。

---

## 4. 改造清单

| # | 位置 | 改什么 | 服务 | 优先级 | 估时 |
|---|---|---|---|---|---|
| 1 | `nes-common/include/Metrics/`（新增） | RingBuffer、定长记录、sidecar 线程、固定文件追加写、配置 | 全部 | P0 | **已完成** |
| 2 | `nes-query-engine/Task.hpp`、`QueryEngine.cpp` | `WorkTask` 加入队时间；worker 执行完成时写 R1 | E1/E2/A3 | P0 | **已完成** |
| 3 | `nes-query-compiler/src/Phases/PipeliningPhase.cpp`、`nes-executable/include/Pipeline.hpp` | 提取 pipeline 内 `operatorIds`（走 `getChild()` 链） | A3 | P0 | **已完成** |
| 4 | `nes-query-engine/RunningQueryPlan.hpp/.cpp` | 携带 `operatorIds`；`StartPipelineTask` 时写 R2 | A3 | P0 | **已完成** |
| 5 | `nes-query-optimizer/QueryOptimizer.hpp/.cpp` | `optimizeWithPayments(plan, queryId)`；阶段计时 R3 | C1 | P0 | **已完成** |
| 6 | `nes-query-optimizer/src/Placement/MGPAPlacement.cpp` | 支付循环写 R4（每算子 money）+ 计时 | A3/C2 | P0 | **已完成** |
| 7 | `nes-query-optimizer/include/Placement/PlacementInput.hpp` | `NodePayment` 增 `claimedOperators`（或单独 PaymentRecord 列表） | A3 | P0 | **已完成** |
| 8 | `nes-frontend/src/Statements/StatementHandler.cpp` | 把 `statement.id` 传给 `optimizeWithPayments` | C1/C2 | P0 | **已完成** |
| 9 | `nes-single-node-worker`、`nes-configurations` | 启动/收尾 sidecar；YAML 配置项 | 全部 | P0 | **已完成** |
| 10 | `scripts/experiments/`（新增） | 拓扑生成、tc 整形、网络 sidecar（`ss` 版）、spool 汇总 | E1/E2/E5/A4 | P0 | **已完成**（画图待补） |
| 11 | `docs/` | 本文档 + 运行手册 | — | P1 | 1 d |

合计约 **2–3 周**（1 人）。其中 1–9 是模块本体（约 1 周），10 是实验脚手架（约 1 周）。

---

## 5. 验证与校准

| 检查 | 方法 | 通过标准 |
|---|---|---|
| 记录完整性 | 源端 emit 元组数 × fan-out ≈ task 记录数 + `dropped` | 偏差 < 0.1% |
| 丢弃率 | sidecar 汇总的 `dropped` / 总记录 | < 1e-4 |
| 开销 | E1 同负载 metrics on/off 配对 10 次 | 吞吐下降 < 2%（Wilcoxon 显著则需降采样） |
| 时间戳 | sidecar 的 `ts` 与 NTP 偏差；`steady→wall` 映射每批更新 | 偏差 < 1 ms |
| 网络字节 | R5 汇总 vs `tc -s qdisc` / veth 计数 | 误差 < 1% |
| 可复现 | 同实例 10 次，`onlinetime` p99 | CV < 5% |

---

## 6. 风险与待确认

1. **`onlinetime` 语义**：**已确认（2026-11-24）为在途时长**，即 `end_ns - enqueue_ns`，落盘字段 `onlineNs`。
2. **记录量 vs SLS 成本**：50k task/s/worker → 约 3.2 MB/s/worker，8 节点约 1.6 GB/h。必要时在调用点采样或在 sidecar 做 1 s 聚合，论文里写清。
3. **LogTail 轮转文件**：需确认通配目录 + 时间轮转的 inode 跟踪；不可靠则改固定文件名追加。
4. **多查询**：`query_id` 已在记录里，分析可分离；但没有跨查询容量账本，A4 只做单查询。
5. **α 折算系数**：A3 的「实测获利」依赖标定（每 $F_o$ 单位对应秒数），否则不可比。
6. **coordinator 与 worker 的 sidecar 是两个进程**：`node_id` 命名空间要统一（用 `coordinator` 与 worker 序号）。
7. **关闭统计的行为**：编译期 `NES_ENABLE_EXPERIMENT_METRICS=OFF` 时，热路径调用必须被完全消除（宏 + `if constexpr`），否则会污染 E1 的开销对照。

---

## 7. 变量速查表

| 实验 | 自变量 | 固定量 | 因变量 | 重复 |
|---|---|---|---|---|
| E1 | 输入速率（9 档） | 拓扑、查询、β、α | 吞吐、`onlinetime` p50/p99、在途 task 数、MST | 10 |
| E2 | 边带宽（3）× RTT（2） | 同上 + 选中边 $e^{*}$ | 吞吐保持率、p99、丢弃 | 10 |
| E5 | 算法（6） | 负载（复用 E1） | 每边 bytes/s、跨节点占比 | 10 |
| A3 | $\lvert N_i\rvert$（4）× α 档（3） | β、拓扑 | 每节点 utility、每算子 money | 10 |
| A4 | 运行方式（MGPA / 基线） | 同一批数据 | $\sum t_i-\Delta C$ | 10 配对 |
| B1 | $\lvert O\rvert$（≤10）× $\lvert N\rvert$（≤5） | 实例族 | 归一化 gap | 每族 50 实例 |
| C1 | $\lvert O\rvert$（5）× $\lvert N\rvert$（4）× $\lvert N_i\rvert$（4） | — | 分阶段 ms | 20 |
| C2 | $\lvert\mathcal A\rvert$（5） | 实例固定 | 支付 ms、重跑次数 | 20 |

---

## 8. 实现状态（2026-11-24）

### 8.1 已落地

`feat/metrics-extension` 分支上的第一块拼图：**纯库 + sidecar，不含任何引擎接线**。

| 文件 | 内容 |
|---|---|
| `nes-common/include/Metrics/MetricsRecord.hpp` | `TaskRecord` / `PipelineRecord` / `PlacementRecord` / `PaymentRecord` / `NodeRecord` / `LossRecord`，全部 `static_assert` 为 trivially copyable |
| `nes-common/include/Metrics/RingBuffer.hpp` | SPSC 环形缓冲；`DROP_NEWEST`（默认）/ `OVERWRITE_OLDEST`；`dropped()` / `overwritten()` 计数 |
| `nes-common/include/Metrics/ControlRecordQueue.hpp`、`src/Metrics/ControlRecordQueue.cpp` | 控制面/流程面记录的无界、无损队列（`std::variant` + mutex/deque） |
| `nes-common/include/Metrics/Metrics.hpp` | `MetricsConfig` + `MetricsPipeline` 门面（`start` / `stop` / `record` / `drainNow` / `lossTotals`） |
| `nes-common/include/Metrics/MetricsSink.hpp`、`src/Metrics/MetricsSink.cpp` | JSONL 追加写：`<spool>/<nodeId>/{task,pipeline,placement,payment,node,loss}.jsonl` |
| `nes-common/src/Metrics/Metrics.cpp` | 每线程 ring 注册、sidecar 线程、steady→wall 时间戳换算、退出前最后一次 drain |
| `nes-query-engine/Task.hpp`、`Task.cpp` | `WorkTask::enqueueNs`：任务入队时打 steady 时间戳（指标关闭时为 0，不产生时钟开销） |
| `nes-query-engine/QueryEngine.cpp` | worker 取出 task 后记 `startNs`，`TaskExecutionComplete` 之后写 R1（`queryId`/`nodeId`/`pipelineId`/`taskId`/`enqueueNs`/`startNs`/`endNs`/`tuples`）；`PipelineStart` 之后写 R2 |
| `nes-executable/include/Pipeline.hpp`、`CompiledQueryPlan.hpp` | `Pipeline::getOperatorIds()`（沿 root→child 走链）；`ExecutablePipeline` 与 `CompiledQueryPlan::Sink` 携带 `PipelineOperatorSet{operatorIds, isSink}` |
| `nes-query-compiler/.../LowerToCompiledQueryPlanPhase.cpp` | 把每个 pipeline 的算子集合挂到 `ExecutablePipeline`；sink pipeline 打 `isSink` |
| `nes-query-engine/RunningQueryPlan.hpp/.cpp` | `RunningQueryPlanNode` 携带算子集合，供 pipeline 启动时上报 |
| `nes-query-optimizer/include/Placement/PlacementInput.hpp` | `PlacementPhaseObserver` 接口：算法只回调阶段耗时，本身不碰 metrics |
| `nes-query-optimizer/src/Placement/MGPAPlacement.cpp` | baseline / knapsack / payment 三段计时；支付阶段额外返回重跑次数 |
| `nes-query-optimizer/.../PlacementMetrics.{hpp,cpp}` | 把阶段计时写成 R3，`opCount`/`nodeCount`/`tempNodeCount`/`gridSize` 从 `PlacementInput` 推导 |
| `nes-query-optimizer/.../OperatorPlacer.cpp` | 总放置时间 + 分解时间写 `total`/`decompose`；计数来自 plan 与 worker catalog |
| `nes-frontend/.../StatementHandler.cpp` | 把 `statement.id`（分布式 id）一路传到优化器 |
| `nes-query-optimizer/.../PlacementInput.hpp` | `NodePayment` 增 `alphaReported`、`claimedOperators`、`paymentNs`：支付流水可拆到算子 |
| `nes-query-optimizer/.../PlacementMetrics.cpp` | `recordPayments()`：每节点一条汇总 + 每个被认领算子一条，`money = r_i·F_o` |
| `nes-configurations/.../ExperimentMetricsConfiguration.{hpp,cpp}` | `experiment_metrics` 配置段（enabled / spool_directory / node_id / node_ordinal / drain_interval_ms），挂在 `worker.` 与 `optimizer.` 下 |
| `nes-common/.../MetricsRuntime.{hpp,cpp}` | 进程级启停：`start(config, nodeRecord)` + `stop()`，启动时写一条 R0 |
| `nes-single-node-worker/.../SingleNodeWorkerStarter.cpp` | worker 启动时按 `worker.experiment_metrics` 拉起 sidecar，退出前 flush |
| `nes-frontend/apps/cli/CLIStarter.cpp` | 协调器按 `optimizer.experiment_metrics` 拉起 sidecar |

设计取舍（与 §1 的差异都记录在这里）：

1. **门面类叫 `MetricsPipeline`**，不是 `Metrics`：`NES::Metrics` 已经是命名空间，同名会与类名冲突。
2. **每线程 buffer 按「配置代」重建**：`start()` 会递增代际并清空 registry，线程下次 `record()` 时用新容量重建；旧 buffer 由 thread-local 的 `shared_ptr` 保活，不会出现悬垂指针。
3. **没有实现采样与聚合**：先把原始记录落盘，量太大时再在调用点采样。
4. **`queryId` 是 40 字节定长字符串**（见 §2）：NES 没有数值 query id，用字符串才能跨 worker / 协调器 join。
5. **入队时间戳只在指标开启时才取**：`WorkTask` 构造里先查 `running()`，关闭时热路径只多一次原子读。

### 8.2 测试

| 测试 | 覆盖 |
|---|---|
| `ControlRecordQueueTest`（3 个） | 记录按序入队/出队、类型保持、空队列语义 |
| `MetricsRingBufferTest`（6 个） | 顺序、空环、`DROP_NEWEST` 丢 2 条、`OVERWRITE_OLDEST` 保留最新、容量向上取 2 的幂、20 万条 SPSC 并发无丢失无乱序 |
| `MetricsSinkTest`（8 个） | task 行字段、跨两次 start/stop 追加到同一文件、pipeline 的 `operatorIds`、placement/payment 字段、node 的 host、丢记录写 `loss.jsonl`、关闭时不产生文件、**task 环溢出时控制面记录一条不丢** |
| `MetricsSmokeTest`（2 个） | **sidecar 自动 drain**（不调 `drainNow`，5 ms 后文件里已有 100 行）；**4 线程 × 5000 条**全量落盘且 `lossTotals()` 为 0 |
| `MetricsIntegrationTest`（1 个，`nes-query-engine`） | **真跑一个查询**：TestingHarness 起引擎、注入数据、等 sink 收到 buffer，校验 `task.jsonl` 里每条记录的 `queryId` 是分布式 id（不是本地 UUID）、`enqueueNs ≤ startNs ≤ endNs`、`onlineNs == endNs - enqueueNs`，且每个执行过的 pipeline 都有对应的 `pipeline.jsonl` 记录 |
| `PipeliningPhaseFanOutTest.PipelineOperatorIdsAreUniqueAcrossThePlan`（1 个，`nes-query-compiler`） | 走真实 PipeliningPhase：每个 pipeline 的算子集合非空、全计划内不重复、sink 算子只出现在 sink pipeline、中间算子被某个 pipeline 认领 |
| `MGPAPlacementTest.ReportsPhaseTimingsToTheObserver`（1 个） | 算法按 baseline → knapsack → payment 顺序回调；只有 payment 有重跑（9 次） |
| `PlacementMetricsTest`（4 个，`nes-query-optimizer`） | 另含 `PlacementOperatorCountTest`：计划里的算子计数（回归 `getRootOperators()` 的悬垂临时量崩溃） | 开启指标后写 3 条 R3：`queryId`、`opCount`/`nodeCount`/`tempNodeCount`、`gridSize`、`reruns`、`durationNs` 全部正确；R4 写出「1 条汇总 + 每个认领算子 1 条」，`money`、`nodeTotal`、`alphaReported`、`paymentMs` 正确；指标关闭时一个文件都不落 |
| `MGPAPlacementTest.PaymentRemembersClaimedOperatorsAndBid` | 支付账本带上报价 α 和被认领算子（A3 拆分依据） |
| `MetricsRuntimeTest`（2 个，`nes-common`） | 开启时写一条 `node.jsonl`（nodeId/host/kind/F_n/M_n/α），关闭时一个文件都不落 |
| `ExperimentMetricsConfigurationTest`（3 个，`nes-query-optimizer`） | `optimizer.experiment_metrics.*` 与 `worker.experiment_metrics.*` 都能解析；**旧配置（没有该段）仍能解析且默认关闭** |

构建与运行（在开发容器里，宿主机不需要装工具链）：

```bash
docker run --rm -u "$(id -u):$(id -g)" -e HOME=/tmp -v "$PWD:$PWD" \
  -w "$PWD" nebulastream/nes-development:local \
  bash -lc 'cmake --build cmake-build-debug -j 16 \
    --target metrics-ring-buffer-test metrics-sink-test metrics-smoke-test'

docker run --rm -u "$(id -u):$(id -g)" -e HOME=/tmp -v "$PWD:$PWD" \
  -w "$PWD/cmake-build-debug" nebulastream/nes-development:local \
  bash -lc 'ctest -R Metrics --output-on-failure'
```

当前结果：**44/44**（16 metrics + 2 runtime + 20 `MGPAPlacementTest` + 6 `PlacementMetricsTest`/配置解析）；`PipeliningPhaseFanOutTest` 9/9、前端 20/20、引擎回归 40/40 均无回归。另外做了一次**进程级冒烟**：用 `--worker.experiment_metrics.*` 启动 worker，`node.jsonl` 里出现 `nodeId:5` 的那条记录，六个固定文件都创建成功。

### 8.3 实验脚手架（`scripts/experiments/`）

| 脚本 | 作用 | 覆盖实验 |
|---|---|---|
| `generate_topology.py` | 生成拓扑 YAML：STABLE/TEMPORARY 节点、逐边带宽、`optimizer.experiment_metrics` | E1/E2/C1/C2 |
| `shape_links.sh` | 在 worker 容器内用 `tc`/`netem` 整形，让模型里的慢链路真的慢 | E2 |
| `net_bytes_sidecar.py` | bpftrace 挂 `tcp_sendmsg`/`kretprobe:tcp_sendmsg`，按目的地址聚合字节数并写 `net.jsonl`（R5）；`--backend ss` 为无权限时的回退 | E5 |
| `summarize_spool.py` | 把 `<spool>/<node>/*.jsonl` 聚合成 task / pipeline / placement / payment / loss 汇总 | 全部 |

`README.md` 里有完整的运行步骤（生成拓扑 → 启动 worker → 整形 → 跑查询 → 采网络 → 汇总）和 spool 文件说明。

**测试**：27 个纯 Python 用例（`python3 -m unittest discover -s scripts/experiments/tests`），覆盖拓扑渲染与参数校验、百分位聚合、`ss` 解析、bpftrace 输出解析与地址换算、后端选择、对端映射、增量换算、落盘（含用假 `bpftrace` 的端到端用例）。`scripts/check_preamble.py` 通过。

**已知缺口**：eBPF 程序只归属 IPv4 目的地址（IPv6 走 `skc_v6_daddr`，当前读作 `0.0.0.0` 被跳过）；需要 bpftrace + 内核 BTF + BPF 权限。还没有画图脚本（汇总 JSON 直接喂给分析 notebook）。

### 8.4 下一步

1. ~~`QueryEngine` 接线（改造清单 #2）~~ 已完成；
2. ~~`PipeliningPhase` → `RunningQueryPlanNode` 的 `operatorIds`（#3、#4）~~ 已完成；
3. ~~优化器 `optimizeWithPayments(plan, queryId)` 与阶段计时（#5、#8）~~ 已完成；
4. ~~支付循环的每算子 money（#6、#7）~~ 已完成；
5. ~~worker / coordinator 启动 sidecar 与 YAML 配置（#9）~~ 已完成。

改造清单 1–10 已落地（#10 的画图脚本除外）；运行手册见 `scripts/experiments/README.md`，剩下的只有画图/分析与真实实验的执行。
