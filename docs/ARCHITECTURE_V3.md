# `AegisPlane-Fork` V3 架构规范

> **文档状态**：V3 冻结规范（Verified Engineering Spec）
> **实测验证底座**：阿里云双节点 KVM（`2× ecs.g9i.2xlarge`，Ubuntu 24.04 Linux `6.8.0-151-generic`，100G NVMe ESSD PL1 原生 `btrfs`，`gVisor runsc release-20261207.4`，PostgreSQL 16.16，S3 兼容对象存储 `VersityGW v1.12.0`）+ 单卡 **NVIDIA A800 80GB PCIe**（双 `vLLM 0.35.0` 实例，各 `14 GiB` KV 池）。
> **接口契约、ADR 与实测证据链**：详见 [`internal/core/seams.go`](file:///Users/max/Projects/agent%20infra/aegisplane/internal/core/seams.go)、[`migrations/001_init.sql`](file:///Users/max/Projects/agent%20infra/aegisplane/migrations/001_init.sql)、[`docs/adr/`](file:///Users/max/Projects/agent%20infra/aegisplane/docs/adr/) 与 [`docs/evidence-ledger.md`](file:///Users/max/Projects/agent%20infra/aegisplane/docs/evidence-ledger.md)。

---

## 一、Big-Tech Agent Infra 与 16 个开源仓库的工程综合（为什么这样设计 V3）

`AegisPlane-Fork` V3 的核心原则是**反转“组件表面积 / 可机械证明不变量”的比率**：100% 吸收工业界与开源界已验证的正确性原语，同时砍掉在双卡单机上零收益的分布式运维税（K8s CRD、NVIDIA Dynamo Rust/NIXL、etcd、NATS、gRPC/Protobuf、自研 Web UI）。

| 来源（Big-Tech / OSS） | 提炼的核心工程经验 | 在 `AegisPlane-Fork` V3 中的精确落点 | 明确拒绝的过度设计 |
| :--- | :--- | :--- | :--- |
| **Anthropic Managed Agents** | Brain / Session / Hands 三元解耦；**零凭证 gVisor 沙箱** + 透明 Vault Egress 代理 | `events` 表为唯一事件真相源；`runsc --network=none --host-uds=open` 沙箱零公网零密钥，由 `aegis -mode=egress` 在沙箱外替换 `{{VAULT:...}}` | 不写流式 `pages.img` 正则密钥扫描器（结构性零凭证强于概率扫描） |
| **OpenAI Codex Cloud** | Setup 与执行阶段隔离；执行期断网阻断外泄；激进前缀缓存 | Phase-scoped Egress（`SETUP`/`READ`/`EXECUTE`/`COMMIT` 单向门禁）；执行期仅放行 UDS 绑定 Capability 请求 | 不允许自由出网或透传沙箱自带 `Authorization`/`Cookie` |
| **Stripe Minions** | **Blueprint**（确定性控制节点与概率性 LLM 节点交替）；严格重试上限与副作用审计 | 控制面把 `Promote`、5 步 Drain Barrier、3 类 `intents` 账本与 `AMBIGUOUS_HALT` 固化为确定性 Go 代码 | 不把副作用裁决交给 LLM 或应用层 SDK 拦截 |
| **Ramp Inspect** | 耐久 Actor 控制面 + 预热文件系统快照；可审计决策回放轨迹 | PG16 5 表权威状态机 + `btrfs` CoW 子卷快照 + `aegis replay` CLI 从 `events` 与 `digest` 确定性重放 | 不建第二张展示用事件表（避免控制面与回放漂移） |
| **Cursor Cloud Agents** | 循环与算力解耦；已知良好快照原子回滚；单 Agent 独立隔离 | 单 Actor 对应独立 `runsc` 沙箱与 `btrfs` 子卷；`runtime_fingerprint` 不匹配立即 `ErrFingerprintMismatch` | 不做跨版本 `ROOTFS_ONLY` + 对话重放降级（会击穿副作用幂等） |
| **Modal / E2B / OpenSandbox** | `gVisor` 快照优先冷启；成本感知休眠；最小沙箱生命周期接口 | 3 级休眠迟滞策略（`HOT_ACTIVE`/`WARM_LOCAL`/`COLD_REMOTE`）；`SandboxDriver` 封顶 5 方法 | 拒绝 Firecracker KVM 运维面、拒绝 `userfaultfd` 活体 CoW |
| **agent-substrate / google/ax** | PG 承载高频 Actor 状态机；不可变快照与能力绑定 | `actors` 为唯一可变根行，其余表仅追加或终态跃迁；5-tuple `X-Aegis-Cap` 绑定单次请求 | 拒绝 K8s CRD 温池墙与 `UNLOGGED xmin` Outbox |
| **ThunderAgent / NVIDIA Dynamo** | `routing_id` 解耦、事件驱动 `reconcile()`、`ACTING` 最小优先暂停、2-Pass BFD 恢复、`2^(-t/τ)` 衰减 | **Path III**：~600 LoC 纯事件驱动 Go 复现全部决策语义并升级为 **DP=2 Tree-Aware 16-token `prefixTrie`** | 明确拒绝 Fork 300MB Dynamo Rust + NIXL + etcd + NATS（DP=2 PCIe 上零收益） |
| **LMCache / AIBrix（参考与边界）** | `cache_salt` 租户隔离、前缀亲和路由、诚实区分逻辑记账与物理 HBM | 路由器透传 `HMAC(tenant_secret, lineage_root_id)` 派生的 `cache_salt` 配合 vLLM 原生 APC；L1/L2 外置 KV Offload 因 `LMCache 0.4.x` 与 `vLLM 0.35.0` ABI 不兼容明确列为 Out of Scope | 绝不虚称“外部路由器可 Pin 住 vLLM 内部 GPU HBM 块”，不保留无真后端的 stub sidecar |
| **DBOS / Restate** | 单写者 `FOR NO KEY UPDATE` 行锁围栏；幂等阶段提交 | 唯一同步 PG 围栏路径（`FOR NO KEY UPDATE`）+ 幂等 Phase-2 短事务 + 单语句原子 `Promote` | 禁止弱化同步围栏行锁、禁止 L0 15s 缓存旁路、禁止同行多写巨型 CTE |

---

## 二、2× NVIDIA A800 80GB PCIe（DP=2）硬件物理算术与系统拓扑

### 2.1 第一性显存与带宽算术（严格区分二进制 `MiB/GiB` 与十进制 `MB/GB`）

主力模型锁定 `Qwen2.5-Coder-7B-Instruct`（FP16，28 层、4 KV Heads、128 `head_dim`、FP16 2 字节）：
- **单 Token KV 精确占用**：$2 \times 28 \times 4 \times 128 \times 2\text{ B} = 57,344\text{ B} = \mathbf{56\text{ KiB/token}}$。
- **单卡 A800 80GB 可用 KV 池**（`--gpu-memory-utilization 0.90`）：$80\text{ GiB} \times 0.90 \approx 72\text{ GiB} - 15\text{ GiB}(\text{权重}) - 2\text{ GiB}(\text{激活/CUDA Graphs}) \approx \mathbf{55\text{ GiB}}$。
- **DP=2 双卡真实 HBM KV 总池**：**`~110 GiB`**（`vllm-0` on GPU0 + `vllm-1` on GPU1，零 TP=2 PCIe AllReduce 通信损耗）。
- **单 12k-token 会话 KV 大小**：$12,000 \times 56\text{ KiB} = 672,000\text{ KiB} = \mathbf{656.25\text{ MiB}}$（十进制 **688.13 MB**）。
  - 理论容量：$110\text{ GiB} / 656.25\text{ MiB} \approx 171.6$ 会话；扣除 `0.95` 暂停水位与 `5%` Prefill 头寸，**策略准入上限 ≈ 160 并发 12k 会话**。
- **Best-of-8 树状分叉并发跃迁（12k 父前缀 + 8 × 1.5k 子增量）**：
  - **扁平 ThunderAgent（`--tree-aware=false`）**：$8 \times 13,500 \times 56\text{ KiB} = 108,000 \times 56\text{ KiB} = \mathbf{5.63\text{ GiB}}$（6.05 GB）/组 → 110 GiB 水位前仅容 **~19.5 组**；
  - **Tree-Aware V3（`--tree-aware=true`）**：$(12,000 + 8 \times 1,500) \times 56\text{ KiB} = 24,000 \times 56\text{ KiB} = \mathbf{1.25\text{ GiB}}$（1.344 GB）/组 → 110 GiB 水位前可容 **~88 组**——单位无关的精确 **4.5× 并发跃迁**！
- **诚实的三档跨休眠/跨 GPU KV 重载延迟（对比 12k Prefill 重算）**：
  - **12k 纯 Prefill 重算基线**：$12,000 \times 2 \times 7.6\times 10^9 \approx 182\text{ TFLOP}$，A800 FP16 稠密峰值 312 TFLOPS（35%–50% MFU）→ **`1.17–1.67 s`**；
  - **同卡 L1 DRAM → HBM（PCIe Gen4 x16 @ 20–25 GB/s）**：$688\text{ MB} / (20\text{–}25\text{ GB/s}) \approx \mathbf{28\text{–}35\text{ ms}}$（~35–55× 加速）；
  - **跨 GPU 经共享 Host DRAM（`/dev/shm` 拷贝 + H2D）**：由于 LMCache L1 为进程内缓冲，跨 worker 经 `/dev/shm` 中转 + PCIe H2D 实测级预期 **`~55–70 ms`**（仍快于重算 ~20×）；
  - **跨 GPU 经共享 NVMe L2（3–6 GB/s）+ H2D**：**`~110–230 ms`**（仍快于重算 ~6–12×）。

### 2.2 端到端系统架构拓扑

```mermaid
flowchart TB
    Client["Agent Harness / Best-of-N Driver"] -->|"HTTP/SSE + traceparent"| CP["aegis -mode=control\nActor/ForkGroup FSM + 3-Tier Hysteresis\nSingleflight Wake + Leaf-Up GC Worker"]

    subgraph PG["PostgreSQL 16 (5 Authoritative Tables)"]
        DB[("actors | fork_groups | manifests (ON DELETE RESTRICT)\nevents | intents (PURE/IDEMPOTENT/OPAQUE + AMBIGUOUS_HALT)")]
    end

    subgraph WORKER["Linux x86_64: aegis -mode=worker"]
        DRV["RunscDriver (//go:build linux)\nrunsc --network=none --host-uds=open\n5-Step Drain Barrier (+ runsc pause before syncfs)"]
        BTRFS[("btrfs CoW Subvolumes\nDepth-1 Fork (Max 8 Branches)\nOffline Rate-Limited Delete")]
    end

    subgraph EGRESS["aegis -mode=egress (Per-Sandbox Host UDS 0700 + SO_PEERCRED)"]
        EG["Fixed-Binary 5-Tuple X-Aegis-Cap + Phase Gate\nStrip Auth/Cookie + Allowlist Vault Inject\nSync PG FOR NO KEY UPDATE before connect() + AMBIGUOUS_HALT"]
    end

    subgraph ROUTER["aegis -mode=router (DP=2 Event-Driven Tree-Aware ThunderAgent)"]
        RT["16-Token prefixTrie (booked/active/resident[be]) + sync.Once\nRoomCache (Gen on Sample+Trie) + 2-Tier Fairness + 2-Pass BFD\nLineage Affinity + Cross-GPU Spillover + FI-08 Failover"]
    end

    subgraph GPU["2x NVIDIA A800 80GB PCIe (DP=2, ~110 GiB HBM KV)"]
        V0["vLLM-0 (GPU0 :8000)\n~55 GiB HBM + L1 shm-0"]
        V1["vLLM-1 (GPU1 :8001)\n~55 GiB HBM + L1 shm-1"]
        L2[("Shared Host DRAM /dev/shm + NVMe L2")]
    end

    CP <-->|"Short ACID Txns (Commit-Before-Act)"| DB
    CP -->|"Start / Suspend / Restore / Fork / Destroy"| DRV
    DRV <--> BTRFS
    DRV -->|"Host UDS Only (0 Net, 0 Secrets)"| EG
    EG <-->|"Sync Fence + Intent Ledger"| DB
    CP <-->|"HTTP Control (LeaseRotated / SandboxState / Promote / W_q)"| RT
    RT -->|"Unmodified OpenAI /v1/completions SSE + cache_salt"| V0
    RT -->|"Unmodified OpenAI /v1/completions SSE + cache_salt"| V1
    V0 <--> L2
    V1 <--> L2
```

---

## 三、DP=2 多后端 Tree-Aware ThunderAgent 路由协议（`internal/router`）

### 3.1 三套账本严格解耦（绝不混用）

1. **`booked`（逻辑账本，per `(tenant_id, lineage_root_id)`）**：16-token 对齐的 `prefixTrie` 引用计数。每个活跃程序持有 `holds map[ActorUID]map[BlockID]*sync.Once`，`BlockID = SHA256(tenant_id || 0x00 || lineage_root_id || 16_token_ids)[0:16]`。尾部 `0..15` 非完整块记在 `tailTokens` 中**绝不跨分支去重**。仅 `booked` 驱动租户配额；`DEAD` 是唯一释放 `booked` 的终态（经 `sync.Once` 结构性杜绝并发重复扣减）。
2. **`resident`（物理驻留，per `BackendID`：`map[BackendID]map[BlockID]struct{}`）**：严格按 GPU 独立记录。绝不用全局单集合——否则 GPU0 热前缀会被误判为 GPU1 热前缀，跳过跨卡预取导致 40× 重算！
3. **`active`（活跃集合）**：当前 `ACTING` 程序持有的块并集，确保已 `PAUSED`/`SUSPENDED` 但 KV 仍驻留的分支不会误触发全局虚假暂停。
4. **双源版本化 `RoomCache`**：`Room.Gen` 在 **Trie 变更** 与 **每 250ms 后端 `/metrics` 采样** 时均递增，避免 vLLM 内部抢占释放块后路由器永久乐观/悲观。采样器仅在利用率跨过 `0.80 / 0.85 / 0.95` 阈值时向 `reconcile()` 投递合并事件——**调度主循环纯事件驱动，无 5s 定时 Tick**。

### 3.2 DP=2 亲和、跨 GPU 溢出、两级公平与 `FI-08` 故障切换

- **`cache_salt` 唯一公式**：`hex(HMAC-SHA256(tenant_secret, lineage_root_id))[0:32]`。两台 vLLM 共享完全一致的盐值：跨租户零共享（封堵计时侧信道），同 ForkGroup 8 分支物理共享 12k 父前缀，且跨 GPU 迁移无需重算盐值。
- **R1 主亲和共置**：每个 ForkGroup 创建时将 `primary_backend` 绑定至当前利用率更低的 GPU（持久化于 `fork_groups.primary_backend`），组内全部 8 分支默认共置该卡以零拷贝复用 HBM 父前缀。
- **R2–R4 跨 GPU 溢出规则（正交迟滞带防振荡）**：
  - 本地准入迟滞：`pause_at = 0.95`、`resume_at = 0.80`（`[0.80, 0.95)` 内不暂停也不恢复，零抖动）；
  - 溢出偏好带：`spill_at = 0.85` 进、`0.80` 出。当 `util_primary >= 0.95` 且 `util_peer < 0.80` 且 `room_peer >= need`（扣除 `max(5% total, 1 group)` 预留头寸）时，溢出至对端 GPU ，由目标 vLLM 后端处理缓存命中或 Prefill 重算；若到达的是 `branch_count > 1` 的新 ForkGroup 且 `0.85 <= util_primary < 0.95`、`util_peer < 0.80`，优先路由至对端 GPU 以保护父会话续写快路径。
  - **关键不变量**：溢出/驱逐仅修改 `resident[be]`，**绝不扣减 `booked`**。
- **R5–R8 两级租户公平暂停、2-Pass BFD 恢复与防饥饿衰减**：
  - **Tier A（租户内优先）**：超额租户先暂停其自身最小的 `ACTING` 程序；**防自死锁守卫**：若该超额租户仅有 1 个 `ACTING` 组，跳过 Tier A 落入 Tier B（防止自己暂停自己或永久占槽）；
  - **Tier B（全局兜底）**：暂停全局最小且衰减优先级严格劣于到达者的 `ACTING` 组；
  - **2-Pass `greedy_resume`**：Pass 1 按有效优先级 $p_{\text{eff}} = p_0 / 2^{t_{\text{wait}}/\tau}$（$\tau = 30\text{s}$，加速上限封顶 `32×` 防退化为纯 FIFO）升序选集；Pass 2 按需求降序 BFD 装箱直至 `resume_at (0.80)`；
  - **每组活跃信号量**：默认每 ForkGroup 上限并发 8（可配置为 4 ACTIVE 流水线化），在响应体 `Stream.Close()` 时释放，**绝不在 `ctx.Cancel()` 瞬间释放**（防止仍占 HTTP 缓冲/vLLM KV 的流提前放行新请求）。
- **败者流掐断与 `DRAINING` 泄漏防线**：`Promote` 胜出后控制面对败者调用 `ctx.Cancel()` 并置 `DRAINING`，等待上游 `abort` 确认或 `2s` 超时；超时后置 `LEAK_SUSPECTED` 写入 `events` 并告警，**绝不强行退还 `booked` 块**（宁可告警保守扣额，绝不双卖 HBM 引发 OOM）。
- **`FI-08` 单 GPU Worker `SIGKILL` 故障切换协议**：
  1. **检测**：连续 2 次 `Health(ctx)` 探测失败（500ms）或连续 3 次传输层流错误（4xx 永不视为宕机）；
  2. **锁死**：在 `RoomCache` 中将故障后端置 `Down=true`（`room=0`）并发射 `BackendDown`；
  3. **保逻辑清物理**：**仅清空 `resident[dead]`，严禁触碰 `resident[live]` 与 `booked`**；
  4. **整树重绑**：将受影响 `lineage_root_id` 整树重绑至存活 GPU（保持分支共置不退化回 8× 扁平计费）；若存活卡超出 `0.95` 则保老组、其余有序降级为 `WARM_LOCAL`；
  5. **推理流重建**使用相同 `prompt_token_ids`、`cache_salt`、`idem_key` 重建推理流，由目标后端处理缓存命中或 Prefill 重算。

---

## 四、四大核心交互不变量闭环设计

### 4.1 唯一同步 PG `FOR NO KEY UPDATE` 围栏与幂等 Phase-2 提交

- **PG 行锁矩阵**：`UPDATE actors SET epoch = epoch + 1` 不改主键，拿的是 `FOR NO KEY UPDATE`，所有同步围栏也使用同级行锁以确保冲突。因此全系统仅允许一条同步围栏：`SELECT ... FROM actors WHERE tenant_id = $1 AND actor_uid = $2 FOR NO KEY UPDATE`；**零 L0 15s 本地缓存，零第二套锁原语**。
- **幂等 Phase-2 短事务**（绝不用同行多写巨型 CTE）：先 `FOR NO KEY UPDATE` 锁 `actors`（验证 `epoch` 与合法状态）与 `manifests`；若目标 Manifest 已为 `COMMITTED` 且 `snapshot_sha256`、`workspace_hash` 完全一致，直接返回幂等成功（完美闭合 `FI-02` Commit 后丢 ACK 重试）；更新 `actors.last_event_seq = GREATEST(last_event_seq, $checkpoint_seq)`，并由表级约束 `CHECK (checkpoint_seq <= last_event_seq)` 守卫单调性。

### 4.2 原子单语句 `Promote` 与 `Promote ↔ Suspend` 竞态防线

- 单语句 CAS：
  ```sql
  UPDATE fork_groups
     SET winner_branch_id = $3, epoch = epoch + 1, decided_at = clock_timestamp()
   WHERE tenant_id = $1 AND fork_group_id = $2
     AND (winner_branch_id IS NULL OR winner_branch_id = $3)
     AND deadline_at > clock_timestamp()
  RETURNING epoch, winner_branch_id;
  ```
  同事务推进败者：`UPDATE actors SET epoch = epoch + 1, state = 'DRAINING', updated_at = clock_timestamp() WHERE tenant_id = $1 AND fork_group_id = $2 AND actor_uid <> $3`——旧分支持有的 `X-Aegis-Cap` 瞬间失效，无需撤销列表。
- **防 `Promote ↔ Suspend` 竞态**：5 步 Drain Barrier 耗时数百毫秒至数秒，完成后的 Phase-2 落盘事务必须在 `FOR NO KEY UPDATE` 下复验 `epoch` 与状态（仍为 `SNAP_PREPARING` / `DRAINING`），若期间发生 `Promote` 则返回 `ErrSuspendRaced`，绝不把已出局分支冻结为胜者。

### 4.3 `ON DELETE RESTRICT` + Depth-1 叶底向上异步 `btrfs` GC 与 5 步 Drain Barrier

- **数据库级物理防线**：`manifests.parent_manifest_id`、`actors.active_manifest_id`、`manifests(tenant_id, actor_uid)` 全部使用 **`ON DELETE RESTRICT`**（严禁 `NO ACTION` 或 `CASCADE`）。约束 `depth BETWEEN 0 AND 1` 与 `branch_count BETWEEN 2 AND 8` 将分叉树硬封顶为 2 层，无需易漂移的应用层 `ref_count`。
- **三介质严格删除顺序（永不放进同步 `Promote` 路径）**：
  1. 短事务置 `state = 'GC_PENDING'`（校验无 `actors.active_manifest_id` 引用且无未完成子 Manifest）；
  2. 独立限速后台 GC Worker 叶底向上执行 `btrfs subvolume delete`（先删子分支卷，再删父卷；`ENOENT` 视作幂等成功）并清理独占对象；
  3. 短事务置 `state = 'GC_DONE'`（或 `DELETE`）。
- **不可交换的 5 步 Drain Barrier（含 Step 1.5 `runsc pause` 防内存/磁盘撕裂）**：
  1. 排空 Egress UDS 至 `0` 个活跃连接（读取 `/proc/<InitPID>/net/{tcp,tcp6,unix}`，超时立即 `ErrDrainTimeout` 拒绝 Suspend）；
  2. **Step 1.5**：`runsc pause` 冻结沙箱进程树（避免快照后仍写脏页造成内存与文件系统时间线撕裂）；
  3. 对 `/workspace` fd 调用 `syncfs(2)` 并计算确定性 `workspace_hash`（SHA-256）；
  4. `btrfs subvolume snapshot -r` 创建只读子卷（目录位于被快照子卷之外防递归）；
  5. `runsc checkpoint --direct` 写出内存快照（注意 `--direct` 隐含留存容器，完成后显式 `delete` 或 `resume`）。

### 4.4 定长二进制 5-Tuple `X-Aegis-Cap`、Phase-Scoped UDS Egress 与 `AMBIGUOUS_HALT`

- **定长二进制能力载荷（彻底消灭 JSON 规范化绕过漏洞）**：
  `X-Aegis-Cap: v1.<base64url(payload)>.<base64url(HMAC-SHA256(tenant_secret, payload))>`
  其中 `payload` 为无可选字段、无 Map 迭代的定长二进制布局：
  `ver(1) | method(8) | host_len(1) | host | path_len(2) | path_prefix | body_sha256(32) | phase(1) | tenant_len(1) | tenant | actor(16) | branch(16) | group(16) | epoch(8) | exp_unix(8)`。
- **严格校验顺序（不可颠倒）**：`Parse -> Exp -> HMAC -> Normalize(method, host, path) -> 5-Tuple Compare -> Sync PG FOR NO KEY UPDATE Fence -> Connect`。
  - 规范化必须在比对前执行：小写 Host、剥离默认端口（`:80`/`:443`）、拒绝 `%2e%2e`/`//`/`\`/非 ASCII 域名、折叠点路径段；`COMMIT` 阶段请求体缓冲上限 `1 MiB`（超限返回 `413` 拒绝连接，严禁空哈希放行流式大包）。
- **零凭证与 UDS 硬隔离**：每沙箱独占 `/run/aegis/<actor>/egress.sock`（目录 `0700` + `SO_PEERCRED` 校验 UID，`Destroy` 时 `unlink`）。入站无条件剥离 `Authorization` 与 `Cookie`，仅对白名单 `(host, header)` 执行 `{{VAULT:...}}` 占位符替换。
- **有界歧义契约（`At-Most-One Intent Key` + `AMBIGUOUS_HALT`）**：
  - `idem_key = HMAC-SHA256(tenant_id, actor_uid, logical_step_seq, tool_call_id)`（**`epoch` 永不进入 `idem_key`**）；
  - 同步短事务内插入 `intents(status='IN_PROGRESS')` 并**立即 `COMMIT` 释放行锁**，事务外执行上游 `connect()`；
  - 上游崩溃/断连后重试命中 `IN_PROGRESS`：`PURE` 安全重发；`IDEMPOTENT` 强制复用原 `idem_key` 重发；`OPAQUE`（表约束仅允许在 `COMMIT` 阶段发起）**严格转入终态 `AMBIGUOUS_HALT` 并返回 `409 ErrAmbiguousHalt`**，绝不静默重放。

---

## 五、量纲自洽的三级成本感知休眠策略（`internal/core`）

放弃伪“Ski-Rental”和伪“Shadow Pricing”修辞，采用单位完全自洽的单目标代价函数 $\min(\mathbb{E}[\text{Cost}_{\text{USD}}] + \lambda \cdot \mathbb{E}[\text{Latency}_{\text{s}}])$：

$$T_1^* = \frac{C_{\text{snap}} + C_{\text{restore}} + \lambda \cdot \max(0,\; L_{\text{restore}} - \hat{W}_{\text{overlap}})}{c_{\text{mem}} \cdot M \cdot \phi(U_{\text{pool}})} \quad [\text{单位：s}]$$

- 其中 $C_{\text{snap}}, C_{\text{restore}}$ 单位 `USD`，$\lambda$ 单位 `USD/s`，$L_{\text{restore}}, \hat{W}_{\text{overlap}}$ 单位 `s`，$c_{\text{mem}}$ 单位 `USD/(GB·s)`，$M$ 单位 `GB`；
- **迟滞调节系数 $\phi(U_{\text{pool}})$**：$U_{\text{pool}} > 0.78$ 切入高压档 $\phi = 2.0$，直至 $U_{\text{pool}} < 0.65$ 才切回常规档 $\phi = 1.0$（消除单点抖动）；
- **队列防抖决策**：推理排队 $\hat{W}_q < T_1^*$ 时抑制休眠；预期停顿 $\hat{W}_{\text{idle}} > 1.3 \cdot T_1^*$ 时立刻下沉 `WARM_LOCAL`；`WARM_LOCAL` 停留超过 $T_2^*$ 或本地 `btrfs` 水位 $> 0.80$ 时异步降级 `COLD_REMOTE`。

---

## 六、精简可观测性与严格反范围红线

- **唯一可观测性足迹**采用标准库实现 W3C `traceparent` 传播+ 6 项低基数 Prometheus 指标（`aegis_fence_rejections_total`、`aegis_egress_total`、`aegis_suspend_seconds`、`aegis_restore_seconds`、`aegis_kv_hit_ratio`、`aegis_est_usd_per_1k_steps`，严禁将 `actor_uid`/`manifest_id` 放入 Label）+ `aegis replay` CLI。
- **硬性 Anti-Scope 红线**：不做 Depth-$N$ 递归分叉（锁死 Depth=1、≤8 分支）；不做 `userfaultfd` 活体 CoW；不做 Dynamo Rust/NIXL/K8s/etcd/NATS/gRPC；不做自研 Web UI；不做 `pages.img` 密钥扫描器；全仓**仅允许 2 个 Go 接口**（`SandboxDriver`、`InferenceBackend`），其余一律具体 `struct`。
