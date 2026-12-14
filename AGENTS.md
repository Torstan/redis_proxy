# redis_proxy 仓库指南

`redis_proxy` 是 C++17 实现的 RESP2 代理。客户端通过 IPv4 明文 TCP 连接代理，代理校验命令，把通过校验的请求转发给同一个 Redis 实例，再按每个客户端的请求顺序返回结果。Redis 持有键值数据，代理只维护连接、缓冲区和在途请求。[中文架构图](architecture.html) · [运行与配置契约](README.md)

## 当前架构

| 模块 | 职责与状态归属 |
| --- | --- |
| [启动与配置](src/main.cpp) · [Config](src/config.cpp) | 启动时按参数出现的顺序应用配置文件和命令行选项，校验结果后创建服务。配置项与默认值见 [config.h](include/redis_proxy/config.h)。 |
| [ProxyServer](src/proxy_server.cpp) | 持有监听 fd、命令规则表和 Worker 集合。主线程的接入协程接受连接，按连接轮询分配 Worker。 |
| [Worker](src/worker.cpp) | 每个 Worker 拥有一个线程、libco 事件循环、会话集合、一个 BlockPool 和一个 BackendPool。接入线程把 fd 放入受锁保护的队列，通过 FdNotifier 唤醒 Worker，由 Worker 创建会话并回收已结束的会话。macOS 多 Worker 高并发小批场景下，事件循环末尾运行自适应滞回批合并以减少 `kevent` IPI 唤醒与后端单条写。[批合并 D011](DECISIONS.md#d011-macos-自适应事件批合并回包直写快路径与压测器去-hook-解耦) |
| [ClientSession](src/client_session.cpp) | 每个客户端连接有一对读写协程。读协程用 [RespParser](src/resp_parser.cpp) 识别命令帧，按规则校验，将连续合法帧作为一批提交。会话持有输入缓冲区、待写回复队列、当前通道和待回包数；当无后续在途回复且输出空闲时，回包可经非阻塞直写快路径直接回写，否则或部分写时交由写协程按序续写。[直写快路径 D011](DECISIONS.md#d011-macos-自适应事件批合并回包直写快路径与压测器去-hook-解耦) |
| [BackendPool](src/backend_pool.cpp) · [BackendChannel](src/backend_channel.cpp) | 每个池管理本 Worker 通往同一 Redis 的 1–4 条通道。首次提交或此前待回包数归零时，选取健康通道中未完成命令数最少的通道。每条通道独占一个后端套接字，用发送队列和待回复队列将 Redis 的有序回复交给各会话。 |

### 顺序与失败边界

- 同一会话只要仍有待回包，后续批次就沿用原通道。通道用一次非阻塞写发送已排队的批次，在写协程让出执行权前按顺序登记已开始批次的回复归属和数量。一次写未取得进展时，写协程只领取队首批次等待可写。会话退出时撤下尚未领取的批次，已开始写的批次保留回复位置，后续丢弃其回复。[会话](src/client_session.cpp) · [通道合写 D008](DECISIONS.md#d008-合并同一后端通道中已排队的写入)
- 对能解析但未通过命令校验的帧，会话等先前的后端回复入队，再排入本地错误并继续解析。遇到协议错误时，会话停止读取，排空先前的回复，写出错误后关闭。若排空期间发生 I/O 故障，会话直接中止。[会话](src/client_session.cpp)
- 无健康通道可提交时，会话直接中止。通道连接故障会清空该通道的队列，并通知有待处理批次的会话中止。通道后台重连，已受影响的批次不会自动重放。[连接池](src/backend_pool.cpp) · [通道](src/backend_channel.cpp)

### 固定速率压测客户端

[`proxy-benchmark/`](proxy-benchmark/) 是独立的客户端进程，可连接代理或直连 Redis。每个 I/O 工作线程独占其客户端套接字、在途时间戳和当秒统计，按空闲容量从共享原子令牌桶批量领取额度，按 FIFO 结算完整回复或最终失败。主线程管理计时和排空，结算剩余额度并合并各线程同一窗口的数据。[限速决策 D009](DECISIONS.md#d009-工作线程从共享原子令牌桶按需领取额度) · [统一模板决策 D012](DECISIONS.md#d012-压测客户端统一为---cmd-模板与单一流式回复解析) · [架构图](architecture.html#benchmark) · [运行契约](README.md#固定-qps-压测)

[Workload](proxy-benchmark/workload.cpp) 仅保留 `--cmd` 模板入口，预编译固定长度 RESP2 帧（无占位符时零拷贝复用），每条请求凭 64 位种子独立替换各处 `__rand__int__` 与 `__rand_str__`；回复端以 O(1) 内存流式状态机消费任意 RESP2 回复（含 `HGETALL` 等大数组），并将顶层 `-` 错误计入 `reply_errors`。工作线程仅缓存当前批次的动态帧，部分写按相同种子续传。

全部客户端连接在计时前建立。工作线程只向空闲连接提交新批次，默认一条命令，显式配置 `--pipeline-len` 可提高批量上限。收到本批最后一条完整回复后，这条连接重新可用，所属线程可立即领取下一批额度。[批次复用决策 D006](DECISIONS.md#d006-显式设置流水线长度与空闲连接复用)

macOS 压测线程用一个 kqueue 持续监听本线程的客户端套接字，直接持有 RAII fd 而不链接 `libco` syscall hook，连接建立或发送受阻时才关注可写事件；多线程高并发全在途且连续小批时启用受 `wake_at` 裁剪的自适应滞回合并窗口。其他平台用 libco 的 `co_poll` 等待就绪。存在空闲连接时，等待时间同时受下一枚令牌到达时刻约束。主线程切换运行阶段时通过 macOS 的 kqueue 用户事件或其他平台的控制通知管道唤醒工作线程。[事件监听 D007](DECISIONS.md#d007-macos-压测线程持续监听套接字) · [共享限速 D009](DECISIONS.md#d009-工作线程从共享原子令牌桶按需领取额度) · [批合并与去 hook D011](DECISIONS.md#d011-macos-自适应事件批合并回包直写快路径与压测器去-hook-解耦)

## 代码边界与命令策略

- 代理实现放在 `src/`，对应头文件放在 `include/redis_proxy/`。保持 `redis_proxy` 命名空间、头文件引用风格和已有类边界。[Buffer](src/buffer.cpp) 管理块池与切片（`BufferChain` 内联 2 个切片并在单热块清空时原地复用），[CoSocket](src/co_socket.cpp) 封装套接字 I/O（经 `libco` 持久 `FdWatcher` 等待读写，单切片直走经 `dlsym(RTLD_NEXT)` 绕过 hook 的原始 `read`/`write`），[CoroutineSignal](src/coroutine_signal.cpp) 协调同一 Worker 的协程。[性能优化决策 D010](DECISIONS.md#d010-libco-原生-arm64-切换持久-fdwatcher-与双端热路径优化) · [D011](DECISIONS.md#d011-macos-自适应事件批合并回包直写快路径与压测器去-hook-解耦)
- `thirdparty/cpp_util/conn_util` 提供通用的 Endpoint、套接字工具和 FdNotifier，`thirdparty/cpp_util/redis` 提供 RESP 编解码，`thirdparty/libco` 提供协程运行时。将命令、会话和路由策略留在代理层。除用户明确要求，保留子模块内容和版本。依赖及可选 jemalloc 的接入见 [CMakeLists.txt](CMakeLists.txt)。
- 命令采用显式白名单，未知命令默认拒绝。新增允许命令只在 [CommandRules::Default()](src/command_rules.cpp) 登记参数数量范围（含命令名）与读写属性，并补充 [命令规则测试](tests/command_rules_test.cpp)。命令选项及数据语义由 Redis 校验。危险、阻塞、事务、Pub/Sub、脚本、认证、管理、模块、集群与复制命令默认拒绝。改用黑名单或外部配置须先更新设计并取得确认。

## 工作约定

- 遵守 `~/.codex/AGENTS.md` 的文件访问和批准边界，子任务与工具同样适用。任何情况下都禁止访问当前用户的 `~/Desktop/`、`~/private/` 及其内容，包括通过符号链接间接访问。开始时按任务检索 `~/.codex/LESSONS.md`。仓库根目录存在 `.codegraph/` 时优先使用 CodeGraph。创建或改写 Git 提交须有用户明确授权。
- 方案、代码实施和审查使用 `engineering-principles`，代码审查同时使用 `code-review`。首次修改代码前说明方案并取得明确确认。按已批准范围实施，保留用户改动、现有协议、资源生命周期及无关行为。需要扩大范围时先说明影响并取得确认。
- 协议、缓冲区、调度、命令校验等共享行为须有回归测试。新增行为或修复缺陷时，先从可观察契约构造或复用失败用例，再用同一用例验证修复。纯重构前后运行同组回归。交付前检查最终差异及生产代码和测试的复杂度。
- 修改实现后对照代码核对 [架构图](architecture.html)，在同一变更中更新受影响的部分。架构事实变化时同步更新本文总览。重大架构决策与重大延期决定先记入根目录 `DECISIONS.md`，首次需要时创建。已确认但待实施的方案单列，使用与配置说明维护在 [README](README.md)。

## 验证

每次提交代码前，必须在仓库根目录运行 `make test`，确认所有测试与 Lint 门禁通过后再提交。常用入口：`make clean` 清理编译目录，`make` 默认编译 Release 版本，`make test` 会检出缺失子模块、在严格编译器告警（`-Werror`，隔离 `thirdparty/`）下构建项目并通过 CTest 运行全部测试（C++ 单元与集成用例、`proxy-benchmark` 单元与 CLI 用例、Lint 自测用例 `lint_self_test`、已注册的 libco 用例以及 Redis 单元测试 `redis_unit_tests`，也可单独运行 `make test-redis`），随后执行 `make lint`（`.clang-format` 格式校验与 `.clang-tidy` 静态分析）。日常格式化与单独检查可运行 `make format`、`make lint`；涉及内存安全、并发或未定义行为变更时可运行 `make test-asan`、`make test-ubsan`、`make test-tsan` 或 `make test-sanitizers`（自动关闭 jemalloc）。需要关闭可选 jemalloc 时，按 [构建说明](README.md#构建) 配置。[构建说明](README.md#构建) · [测试与压测](README.md#测试与压测) · [Redis 单元测试清单](tests/redis/unit/manifest.json)

```bash
make clean
make
make format
make lint
make test
make test-sanitizers
make test-redis
```

`redis_unit_tests` / `make test-redis` 自行启动隔离的临时 `redis-server` 与代理并在结束后清理，依赖 `bash`、`tclsh` 和 `redis-server`，缺少任一依赖时失败退出。[集成测试](tests/integration_proxy_test.cpp) 自行启动临时 Redis 和代理；`PATH` 中缺少 `redis-server` 时打印跳过信息并成功退出。性能变更还需在相同客户端数、流水线深度和测量时长下比较直连 Redis 与经代理的结果。[压测方法](README.md#测试与压测)
