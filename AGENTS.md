# redis_proxy 仓库指南

`redis_proxy` 是 C++17 实现的 RESP2 代理。客户端通过 IPv4 明文 TCP 连接代理，代理按白名单校验命令，把通过校验的请求转发给同一个 Redis 实例，再按每个客户端的请求顺序返回结果。Redis 持有键值数据，代理只维护连接、缓冲区和在途请求。[中文架构图](architecture.html) · [运行与配置契约](README.md) · [架构决策](DECISIONS.md)

## 目标与非目标

- **目标**：提供低开销的单实例 IPv4 明文 RESP2 代理（白名单校验、流水线转发、单客户端严格保序）及配套固定到达速率压测客户端 `proxy-benchmark`。
- **非目标**：不支持集群/分片/主从复制/哨兵、TLS、认证/ACL、RESP3、事务/Pub/Sub/Lua 脚本/阻塞与管理命令；不提供代理侧数据持久化，也不自动重放后端故障时的在途批次。

## 仓库地图与文档分区

| 路径 | 角色 |
| --- | --- |
| `include/redis_proxy/` · `src/` | 代理核心头文件与实现（配置、服务、Worker、会话、RESP 解析、白名单、缓冲区、协程 I/O、后端池与通道）。 |
| `proxy-benchmark/` | 独立固定到达速率压测客户端进程及其单元/CLI 回归测试。 |
| `tests/` | C++ 单元与集成测试、Lint 自测（`lint_self_test.sh`）及 Redis 6.2 单元测试适配集（`tests/redis/`）。 |
| `formal/` | 零生产代码入侵的轻量 TLA+ 协程状态机模型与变异检查脚本（[D013](DECISIONS.md#d013-仅在协程状态机层保留轻量-tla-形式化验证)）。 |
| `scripts/` · `cmake/` | `clang-format`/`clang-tidy` 检查脚本、jemalloc 构建脚本与 CMake 辅助模块。 |
| `thirdparty/` | 受锁定的外部子模块（`cpp_util`、`libco`、`jemalloc`）；除用户明确要求外不改动。 |

- **公开文档**：[README.md](README.md)（面向使用者的构建、运行、配置、命令支持、测试与压测契约）。
- **内部工程文档**：[AGENTS.md](AGENTS.md)（当前架构总览与工作入口）、[architecture.html](architecture.html)（中文架构图）、[DECISIONS.md](DECISIONS.md)（重大架构决策与重大延期记录）、[formal/README.md](formal/README.md)（TLA+ 形式化验证说明）、[benchmark-report.md](benchmark-report.md)（D011 历史压测报告）。
- **文档写入分区**：
  - **常规随变更同步更新**：`AGENTS.md`（架构事实、归属、边界或验证入口变化时）、`architecture.html`（架构事实或主链路变化时）、`README.md`（构建、配置、命令支持或测试/压测契约变化时）、`DECISIONS.md`（新增、替代或纠错重大架构决策及重大延期决定时，须在实施前实质记录）、`formal/README.md`（`formal/` 范围或用法变化时）。
  - **仅按需或明确要求更新**：`benchmark-report.md`（历史压测报告，仅在重新执行对应压测或明确要求更新时修改，不随普通改动改写历史数据）。
  - **规格/Issue 文档区与交接**：本仓库未声明独立规格或 Issue 文档区；不自行创建规格区或交接文件，重大架构决策记入 [DECISIONS.md](DECISIONS.md)，中途停止或跨会话交接内容写在最终回复中。

## 项目红线

- **严禁回复错序或跨会话串包**：同一客户端回复必须严格按请求 FIFO 顺序返回；会话退出/中止后不得残留悬空 `ReplySink*`，也不得将撤回或丢弃批次的回复错发给其他会话。
- **严禁静默重放已开始发送的批次**：后端通道故障或断连时清空通道队列并通知受影响会话中止，不自动重放已触及发送路径的批次。
- **严禁绕过命令白名单**：未知或受限命令绝不转发至后端 Redis；改用黑名单或外部配置须先更新设计并取得确认。
- **严禁降低验证门禁或擅改子模块**：不得通过关闭 `-Werror`、放宽 `make lint`、跳过或削弱 CTest / `redis_unit_tests` 断言换取通过；未经明确要求不修改 `thirdparty/`。变更协程状态机挂起点、队列或超时策略时，须同步维护 `formal/` TLA+ 模型并验证。
- **严禁脱离服务端核对宣称性能**：性能变更或压测结论须在同机对照下对齐独占 Redis `INFO commandstats` 实收数与客户端成功数，并报告错误/丢弃计数与完整口径。

## 当前架构

| 模块 | 职责与状态归属 |
| --- | --- |
| [启动与配置](src/main.cpp) · [Config](src/config.cpp) | 启动时按参数出现的顺序应用配置文件和命令行选项，全部应用后统一校验并创建服务。配置项与默认值见 [config.h](include/redis_proxy/config.h)。 |
| [ProxyServer](src/proxy_server.cpp) | 持有监听 fd、命令规则表和 Worker 集合。主线程直接运行非阻塞 `poll`/`accept` 循环接受连接，按连接轮询分配 Worker。[D014](DECISIONS.md#d014-压测端全平台去-libco-解耦纳秒指标与代理核心单轨化简化) |
| [Worker](src/worker.cpp) | 每个 Worker 拥有一个线程、libco 事件循环、会话集合、一个 BlockPool 和一个 BackendPool。接入线程把 fd 放入受锁保护的队列，通过 FdNotifier 唤醒 Worker，由 Worker 创建会话并回收已结束的会话。macOS 多 Worker 高并发小批场景下，事件循环末尾运行自适应滞回批合并以减少 `kevent` IPI 唤醒与后端单条写。[批合并 D011](DECISIONS.md#d011-macos-自适应事件批合并回包直写快路径与压测器去-hook-解耦) |
| [ClientSession](src/client_session.cpp) | 每个客户端连接有一对读写协程。读协程用 [RespParser](src/resp_parser.cpp) 以 O(1) 内存扫描命令帧，经 [CommandRules](src/command_rules.cpp) 定长 ASCII 哈希表校验，将连续合法帧作为一批提交。会话持有输入缓冲区、待写回复队列（统一按 `client_out_bytes_ + in_flight_out_bytes_` 校验上限并以显式 `writer_active_` 互斥直写）、当前通道和待回包数；当无后续在途回复且输出空闲时，回包经非阻塞直写快路径直接回写，否则或部分写时交由写协程按序续写。[直写快路径 D011](DECISIONS.md#d011-macos-自适应事件批合并回包直写快路径与压测器去-hook-解耦) |
| [BackendPool](src/backend_pool.cpp) · [BackendChannel](src/backend_channel.cpp) | 每个池管理本 Worker 通往同一 Redis 的 1–4 条通道。首次提交或此前待回包数归零时，选取健康通道中未完成命令数最少的通道。每条通道独占一个后端套接字，用 [RespParser](src/resp_parser.cpp) 以单一 O(1) 内存迭代扫描回复帧，经发送队列和待回复队列将 Redis 的有序回复交给各会话；空闲连接跨过 `read_timeout_ms` 保持存活，在途回复读超时按提交或最近读进展计时并对后端回复帧大小设限。[D014](DECISIONS.md#d014-压测端全平台去-libco-解耦纳秒指标与代理核心单轨化简化) |
| [形式化验证层](formal/README.md) | 零生产代码入侵的轻量 TLA+ 模型，在有限配置下穷举检验 `ClientSession` / `BackendChannel` / `BackendPool` / `CoroutineSignal` 的 8 条安全性不变式与 2 条活性属性。[轻量 TLA+ D013](DECISIONS.md#d013-仅在协程状态机层保留轻量-tla-形式化验证) |

### 顺序与失败边界

- 同一会话只要仍有待回包，后续批次就沿用原通道。通道用一次非阻塞写发送已排队的批次，在写协程让出执行权前按顺序登记已开始批次的回复归属和数量。一次写未取得进展时，写协程只领取队首批次等待可写。会话退出时撤下尚未领取的批次，已开始写的批次保留回复位置，后续丢弃其回复。[会话](src/client_session.cpp) · [通道合写 D008](DECISIONS.md#d008-合并同一后端通道中已排队的写入)
- 对能解析但未通过命令校验的帧，会话等先前的后端回复入队，再排入本地错误并继续解析。遇到协议错误时，会话停止读取，排空先前的回复，写出错误后关闭。若排空期间发生 I/O 故障，会话直接中止。[会话](src/client_session.cpp)
- 无健康通道可提交时，会话直接中止。通道连接故障会清空该通道的队列，并通知有待处理批次的会话中止。通道后台重连，已受影响的批次不会自动重放。[连接池](src/backend_pool.cpp) · [通道](src/backend_channel.cpp)

### 固定速率压测客户端

[`proxy-benchmark/`](proxy-benchmark/) 是独立的客户端进程，可连接代理或直连 Redis。每个 I/O 工作线程独占其客户端套接字、在途时间戳和当秒统计，按空闲容量从共享原子令牌桶批量领取额度，按 FIFO 结算完整回复或最终失败。主线程管理计时和排空，结算剩余额度并合并各线程同一窗口的数据。[限速决策 D009](DECISIONS.md#d009-工作线程从共享原子令牌桶按需领取额度) · [统一模板决策 D012](DECISIONS.md#d012-压测客户端统一为---cmd-模板与单一流式回复解析) · [架构图](architecture.html#benchmark) · [运行契约](README.md#固定-qps-压测)

[Workload](proxy-benchmark/workload.cpp) 仅保留 `--cmd` 模板入口，预编译固定长度 RESP2 帧（上限 64 MiB，无占位符时零拷贝复用），每条请求凭 64 位种子独立替换各处 `__rand__int__` 与 `__rand_str__`；回复端由 [RespReplyStream](proxy-benchmark/reply_stream.cpp) 以 O(1) 内存流式状态机消费任意 RESP2 回复（含 `HGETALL` 等大数组），并将顶层 `-` 错误计入 `reply_errors`。工作线程仅缓存当前批次的动态帧，部分写按相同种子续传。

全部客户端连接在计时前建立。工作线程只向空闲连接提交新批次，默认一条命令，显式配置 `--pipeline-len` 可提高批量上限。收到本批最后一条完整回复后，这条连接重新可用，所属线程可立即领取下一批额度。[批次复用决策 D006](DECISIONS.md#d006-显式设置流水线长度与空闲连接复用)

工作线程内部按职责分为 [PollSet](proxy-benchmark/poll_set.cpp)、[Connection](proxy-benchmark/connection.cpp)（内嵌 [RespReplyStream](proxy-benchmark/reply_stream.cpp)）与 [WaitPacer](proxy-benchmark/wait_pacer.cpp)：`PollSet` 在 macOS 用 `kevent64`（零超时走 `KEVENT_FLAG_IMMEDIATE` 避免 XNU 13.4 µs 上下文切换）、其他平台用 POSIX `poll` 持续监听本线程客户端套接字；每条 `Connection` 直接持有 RAII fd 与 `PollSet::Slot` 句柄（零 `libco` 与 `redis_proxy_core` 依赖），关闭前先 `detach` 注销槽位以防止 fd 复用重连残留事件，仅在建连或发送受阻时关注可写事件；工作线程维护 O(1) 空闲环、懒超时扫描与共享大帧 scratch 缓冲；`WaitPacer` 统一决策全平台活跃后混合忙轮询（`--busy-poll-us`）与 macOS 多线程全在途小批自适应滞回合并（受 `wake_at` 裁剪，`--no-coalesce` 关闭）的互斥等待策略。直方图原生以 `ns` 入桶（`0..255 ns` 精确 1 ns，稀疏重置/合并），每秒与 `summary` 输出 `avg_ns p50_ns p99_ns p999_ns p9999_ns max_ns`。存在空闲连接时，等待时间同时受下一枚令牌到达时刻约束。主线程切换运行阶段时通过 macOS 的 kqueue 用户事件或其他平台的控制通知管道唤醒工作线程。[事件监听 D007](DECISIONS.md#d007-macos-压测线程持续监听套接字) · [共享限速 D009](DECISIONS.md#d009-工作线程从共享原子令牌桶按需领取额度) · [批合并与去 hook D011](DECISIONS.md#d011-macos-自适应事件批合并回包直写快路径与压测器去-hook-解耦) · [全平台解耦 D014](DECISIONS.md#d014-压测端全平台去-libco-解耦纳秒指标与代理核心单轨化简化)

### 已知限制与待决项

- **已采纳但待实施的架构变更**：当前无。
- **已知实现边界**：
  - 仅支持 IPv4 明文 TCP 与单一后端 Redis 实例，未实现 TLS、认证、RESP3 或集群路由。
  - macOS 自适应事件批合并（[D011](DECISIONS.md#d011-macos-自适应事件批合并回包直写快路径与压测器去-hook-解耦)）仅在 Apple 平台启用；非 Apple 平台保持零合并原生事件循环，且尚未在 Linux 宿主机实测。
  - [`formal/`](formal/) TLA+ 模型仅在有限配置下穷举验证协程状态机，不覆盖内核 TCP 语义、`libco` 汇编切换或解析/缓冲/规则等纯函数模块。

## 代码边界与命令策略

- 代理实现放在 `src/`，对应头文件放在 `include/redis_proxy/`。保持 `redis_proxy` 命名空间、头文件引用风格和已有类边界。[Buffer](src/buffer.cpp) 管理块池与切片（`BufferChain` 内联 2 个切片并在单热块清空时原地复用），[CoSocket](src/co_socket.cpp) 封装套接字 I/O（经 `libco` 持久 `FdWatcher` 等待读写，内置 `next_read_wait_` 短读等待状态机并返回类型化 `ReadResult` 区分超时/关闭/错误，单切片直走经 `dlsym(RTLD_NEXT)` 绕过 hook 的原始 `read`/`write`，跨部分写强制总写超时），[CoroutineSignal](src/coroutine_signal.cpp) 协调同一 Worker 的协程。[性能优化决策 D010](DECISIONS.md#d010-libco-原生-arm64-切换持久-fdwatcher-与双端热路径优化) · [D011](DECISIONS.md#d011-macos-自适应事件批合并回包直写快路径与压测器去-hook-解耦)
- `thirdparty/cpp_util/conn_util` 提供通用的 Endpoint、套接字工具和 FdNotifier，`thirdparty/cpp_util/redis` 提供 RESP 编码，`thirdparty/libco` 提供 Worker 协程运行时。将命令、会话和路由策略留在代理层。除用户明确要求，保留子模块内容和版本。依赖及可选 jemalloc 的接入见 [CMakeLists.txt](CMakeLists.txt)。
- 命令采用显式白名单，未知命令默认拒绝。新增允许命令只在 [CommandRules::Default()](src/command_rules.cpp) 登记参数数量范围（含命令名），并补充 [命令规则测试](tests/command_rules_test.cpp)。命令选项及数据语义由 Redis 校验。危险、阻塞、事务、Pub/Sub、脚本、认证、管理、模块、集群与复制命令默认拒绝。

## 工作约定

- **全局规则与访问边界**：遵守用户级全局 `AGENTS.md`（`~/.agents/AGENTS.md` 及 Antigravity 插件同名规则），所有子任务、脚本、MCP、CodeGraph、workflow 与 swarm worker 同样适用。任何情况下禁止访问当前用户的 `~/Desktop/`、`~/private/` 及其内容（含符号链接）。实现、调试、排查或审查开始时检索 `~/.codex/LESSONS.md`（写入须先经人类批准）。当前任务所需 Docker 测试默认授权；创建或改写 Git 提交（含 `commit`/`--amend`/`merge`/`rebase`/`cherry-pick`）须有用户明确授权。仓库根目录存在 `.codegraph/` 时，理解或定位代码优先使用 CodeGraph。
- **设计与范围控制**：首次修改代码前说明实施方案并取得明确确认（非平凡改动写方案 artifact 或经 `/plan` 确认，局部修复在回复中简述确认）。严格按已批准范围做最小可维护修改，保留用户改动、现有契约、资源生命周期及无关行为，不做顺带重构或无关优化；发现设计缺陷或需扩大范围时先说明影响并取得确认。
- **工程技能与复核**：方案、实现（含修复与重构）和审查必用 `engineering-principles`，代码审查同时使用 `code-review`；性能基准与调优宣称前按 `benchmark-checklist` 核查；同类失误复发（≥2 次）用 `correct` 升级到架构/类型/Lint/CI/测试层根治。相关验证通过后，必对最终差异（含生产代码与测试）做复杂度收敛审查（`code-simplification-review`）并重跑受影响验证。涉及高风险变更（协程调度与回复保序、D008/D011/D013 状态机不变式、协议/命令白名单契约、资源所有权与生命周期，或修改受保护门禁）须由未参与实现的独立全新上下文 subagent 复核，并记录会话链接、覆盖范围与结论（自审不算独立复核）。本仓库为 C++17 项目，不适用 Go Architecture Guard，沿用下文门禁。
- **测试、实测与文档同步**：协议、缓冲区、调度、命令校验等共享行为须有回归测试。新增/改变可观察行为或修复缺陷遵循先红后绿，纯行为保持重构前后运行同组回归；变更热路径开销、并发/超时/取消或配置兼容性时执行最小运行时实测。交付时对照真实 diff 与命令输出报告结果、验证证据、复杂度收敛结论与实际限制；并按上文文档写入分区同步更新 `architecture.html`、`AGENTS.md`、`DECISIONS.md`、`README.md` 与 `formal/README.md`。

## 验证

每次提交代码前，必须在仓库根目录运行 `make test`，确认所有测试与 Lint 门禁通过后再提交。常用入口：`make clean` 清理编译目录，`make` 默认编译 Release 版本，`make test` 会检出缺失子模块、在严格编译器告警（`-Werror`，隔离 `thirdparty/`）下构建项目并通过 CTest 运行全部测试（C++ 单元与集成用例、`proxy-benchmark` 单元与 CLI 用例、Lint 自测用例 `lint_self_test`、已注册的 libco 用例以及 Redis 单元测试 `redis_unit_tests`，也可单独运行 `make test-redis`），随后执行 `make lint`（`.clang-format` 格式校验与 `.clang-tidy` 静态分析）。日常格式化与单独检查可运行 `make format`、`make lint`；涉及内存安全、并发或未定义行为变更时运行 `make test-asan`、`make test-ubsan`、`make test-tsan` 或 `make test-sanitizers`（自动关闭 jemalloc）；修改 `ClientSession` / `BackendChannel` / `BackendPool` / `CoroutineSignal` 的挂起点、队列或超时策略时运行 `make verify-formal` 与 `make verify-formal-mutate`（需 Java 21 与 `tla2tools.jar`，详见 [formal/README.md](formal/README.md)）。需要关闭可选 jemalloc 时，按 [构建说明](README.md#构建) 配置。[构建说明](README.md#构建) · [测试与压测](README.md#测试与压测) · [Redis 单元测试清单](tests/redis/unit/manifest.json)

```bash
make clean
make
make format
make lint
make test
make test-sanitizers
make test-redis
make verify-formal
make verify-formal-mutate
```

`redis_unit_tests` / `make test-redis` 自行启动隔离的临时 `redis-server` 与代理并在结束后清理，依赖 `bash`、`tclsh` 和 `redis-server`，缺少任一依赖时失败退出。[集成测试](tests/integration_proxy_test.cpp) 自行启动临时 Redis 和代理；`PATH` 中缺少 `redis-server` 时打印跳过信息并成功退出。性能变更还需在相同客户端数、流水线深度和测量时长下比较直连 Redis 与经代理的结果，并核对独占 Redis `INFO commandstats` 计数。[压测方法](README.md#测试与压测)
