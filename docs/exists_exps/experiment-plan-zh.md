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

### 1.4 环形缓冲

| 项 | 取值 | 说明 |
|---|---|---|
| 粒度 | 每线程一个 | 避免多写者竞争；sidecar 轮询 |
| 容量 | 2^18 条（约 16 MiB @64B） | 按吞吐可调 |
| 满时策略 | 覆盖最旧（循环写） | 与「循环写」要求一致 |
| 丢弃计数 | 每线程 `dropped` 计数器 | sidecar 周期性作为一条记录写出，用于对账 |
| 写入成本 | ~20–40 ns（一次指针推进 + memcpy） | 无锁、无分配 |

**为什么可以覆盖最旧**：实验关心的是稳态分布（吞吐、`onlinetime` 分位），丢掉最旧的一小段不影响分位数；但**必须**把丢弃量报出来，否则会被质疑数据被静默截断。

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

- 目录：`<spool_dir>/<node_id>/<stream>/<YYYYMMDD-HHMMSS>.jsonl`
- `stream` ∈ `task | pipeline_meta | placement | payment | net | node`
- 轮转：单文件 64 MiB 或 300 s，先到先转
- 格式：JSONL，一行一条；字段名即 §2 的列名
- 保留：本地保留 2 h（可配），防止 LogTail 长时间落后时打爆磁盘
- LogTail：文件采集模式，采集路径 `<spool_dir>/**/*.jsonl`，解析模式 JSON，topic 按 `node_id` 分

```json
{
  "configName": "nes-experiments",
  "inputType": "file",
  "inputDetail": {
    "logPath": "/var/log/nes-experiments/**/*.jsonl",
    "logType": "json",
    "topicFormat": "default",
    "filePattern": "*.jsonl"
  }
}
```

> 需确认：LogTail 对「按时间轮转 + 通配目录」的 inode 跟踪行为；若不可靠，退化为固定文件名 + 追加写（由 sidecar 做更粗粒度轮转）。

### 1.7 配置

```yaml
experiment_metrics:
  enabled: true
  spool_dir: /var/log/nes-experiments
  node_id: worker-1          # 或 workers[].host
  ring_capacity: 262144      # 每线程记录数
  drain_interval_ms: 10
  rotate_bytes: 67108864
  rotate_interval_s: 300
  sample_ratio: 1.0          # 1/N 采样，热路径用计数器取模
  flush_on_shutdown: true
```

- `sample_ratio` 用于高吞吐场景降量：采样在热路径做（`if (++n % N) return;`），对分位数影响可控，但要在论文里写清。

### 1.8 开销预算

| 项 | 估算 |
|---|---|
| 单条记录写入 | 20–40 ns + 48–64 B memcpy |
| 记录速率 | 1 个 task ≈ 1 个 4 KiB buffer；50k task/s → 3.2 MB/s |
| 目标开销 | 吞吐下降 < 2%（E1 同负载 on/off 配对验证） |

若实测超预算：先降 `sample_ratio`，再把 sidecar 的 1 s 聚合打开（热路径不变）。

---

## 2. 记录 schema

所有记录都隐含 `ts`（sidecar 补的墙钟 ms）与 `node_id`。`query_id` 一律用 `DistributedQueryId`（跨进程唯一，worker 侧 `QueryId::createDistributed` 由它派生）。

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
| `query_id` | u64 | |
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
| `query_id` | u64 | |
| `node_id` | u32 | |
| `pipeline_id` | u64 | |
| `operator_ids` | u64[] | 该 pipeline 内的算子（按链序） |
| `is_source` / `is_sink` | bool | |

这就是 A3 里「一个 pipeline 里有哪些 operatorId」的来源。**只写一次**，任务记录只带 `pipeline_id`，分析侧 join。

### R3 `placement`（C1/C2，coordinator 进程）

| 字段 | 类型 | 说明 |
|---|---|---|
| `query_id` | u64 | |
| `phase` | string | `total` / `baseline` / `eligibility` / `knapsack` / `payment` / `decompose` |
| `duration_ns` | u64 | 该阶段墙钟 |
| `op_count` / `node_count` / `temp_node_count` | u32 | 实例规模 |
| `grid_size` | u32 | $\lvert\mathcal A\rvert$（仅 payment） |
| `reruns` | u32 | 支付重跑次数（仅 payment） |
| `feasible` | bool | 是否得到合法放置 |

### R4 `payment`（A3/A4，coordinator 进程 + 通知）

| 字段 | 类型 | 说明 |
|---|---|---|
| `query_id` | u64 | |
| `node_id` | u32 | 临时节点 |
| `operator_id` | u64 | 被认领的算子；汇总行用 `INVALID` |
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
| 1 | `nes-common/include/Metrics/`（新增） | RingBuffer、定长记录、sidecar 线程、轮转写盘、配置 | 全部 | P0 | 3–5 d |
| 2 | `nes-query-engine/Task.hpp`、`QueryEngine.cpp` | `WorkTask` 加入队时间；`emitWork`/`addInternalTask` 打点；R1 写入 | E1/E2/A3 | P0 | 2 d |
| 3 | `nes-query-compiler/src/Phases/PipeliningPhase.cpp`、`nes-executable/include/Pipeline.hpp` | 提取 pipeline 内 `operatorIds`（走 `getChild()` 链） | A3 | P0 | 1–2 d |
| 4 | `nes-query-engine/RunningQueryPlan.hpp/.cpp` | 携带 `operatorIds`；`StartPipelineTask` 时写 R2 | A3 | P0 | 0.5 d |
| 5 | `nes-query-optimizer/QueryOptimizer.hpp/.cpp` | `optimizeWithPayments(plan, queryId)`；阶段计时 R3 | C1 | P0 | 1 d |
| 6 | `nes-query-optimizer/src/Placement/MGPAPlacement.cpp` | 支付循环写 R4（每算子 money）+ 计时 | A3/C2 | P0 | 1–2 d |
| 7 | `nes-query-optimizer/include/Placement/PlacementInput.hpp` | `NodePayment` 增 `claimedOperators`（或单独 PaymentRecord 列表） | A3 | P0 | 0.5 d |
| 8 | `nes-frontend/src/Statements/StatementHandler.cpp` | 把 `statement.id` 传给 `optimizeWithPayments` | C1/C2 | P0 | 0.5 d |
| 9 | `nes-single-node-worker`、`nes-configurations` | 启动/收尾 sidecar；YAML 配置项 | 全部 | P0 | 1–2 d |
| 10 | `scripts/experiments/`（新增） | 拓扑/负载生成、tc 整形、eBPF sidecar、汇总、画图 | E1/E2/E5/A4 | P0 | 5–7 d |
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

1. **`onlinetime` 语义**：本文档按「在途时长（ns）」设计。若你要的是「时刻」，字段改 `online_ts`，且 E1/E2 的曲线含义会变（变成「在途任务的时间戳分布」）。**需要确认。**
2. **记录量 vs SLS 成本**：50k task/s/worker → 约 3.2 MB/s/worker，8 节点约 1.6 GB/h。建议 sidecar 做 1 s 聚合或 `sample_ratio=1/8`，论文里写清。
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
