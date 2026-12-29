# 架构决策

## D001 固定到达速率与逐请求结算

**状态**　部分替代。`proxy-benchmark` 的总速率和逐请求结算继续适用，默认深度与连接复用规则见 [D006](#d006-显式设置流水线长度与空闲连接复用)，线程领取额度的方式见 [D009](#d009-工作线程从共享原子令牌桶按需领取额度)。

**背景**　现有 `proxy_bench` 的脚本按批次等待回复并读取最终 JSON。测量指定到达率下的积压和尾延迟，需要让发送进度独立于回复进度，同时限制在途内存。

**决定**　保持原工具的使用契约。新工具由一个单调时钟令牌桶控制所有 I/O 线程的总额度，按可用容量批量分配。容量耗尽的计划请求记为本地跳过。每条 TCP 连接独占有序时间戳队列，按完整 RESP2 回复或最终失败结算每个已开始发送的请求。超时关闭连接，重连只发送新命令。各线程的同秒直方图合并后计算分位数。

**取舍与复核**　集中按批分配需要线程间交接，便于保持低速和多线程下的总速率与跳过数准确。关闭超时连接会同时结束该连接上的后续请求，使迟到回复无法错配。若实际发送持续低于指定速率，通过服务端实收数、发送端 CPU、在途数和跳过数复核调度成本后再改变分配方式。历史批测结果继续按原工具的定义解读。

## D002 按编号生成压测数据

**状态**　已替代。`--command` 专有键/值生成路径由 [D012](#d012-压测客户端统一为---cmd-模板与单一流式回复解析) 的 `--cmd` 模板与占位符体系替代；十进制补零/二进制编码规则保留于 `__rand__int__`。

**决定**　客户端按需将编号映射到本轮的固定长度键。十进制空间足够时使用补零的十进制字符串，短键需要更多取值时使用已有的二进制键空间。同一个编号在预填、压测、部分写续传和清理时得到相同的键。预填及 SET 的 value 来自进程共享的随机字节缓冲区，编号决定切片的起点。

**取舍**　逐键保存请求帧会让客户端在第一次连接前分配与键数成正比的内存。按需生成只需保存本轮种子、只读数据和当前发送批次，代价是发送时要编码编号。用相同键数下的首条预填时间、内存和正式压测吞吐检验这个取舍。Redis 仍以 SET NX 的回复确定哪些键归本轮清理。

**验证**　两版使用相同的 Release 编译选项和 jemalloc。配置 100 万个 16 字节键、3 字节 value，用临时服务端在第一条完整 SET NX 到达时采样并拒绝创建。GET 各运行四次，启动到首条命令的中位数从 49.60 ms 降到 5.45 ms，进程峰值 RSS 从 71.38 MiB 降到 8.05 MiB。这个用例只测首条命令前的客户端开销。另用 257 个键、64 字节 value 在临时 Redis 验证预填、请求和清理，直连及经代理的 GET、SET 每组成功 200 万条。

## D003 SET 单轮写入并保留数据

**状态**　已替代。2026-12-10 已由 [D012](#d012-压测客户端统一为---cmd-模板与单一流式回复解析) 移除 `--command SET` 单轮有限写入路径，压测统一使用 `--cmd`。

**决定**　SET 测量一轮普通写入。客户端建立连接后开始计时，第一条 Redis 命令就是计入统计的 `SET key value`。每个编号最多开始一次，已存在的同名键按 Redis 的 SET 语义覆盖，写入的数据由操作者保留。每条连接继续按 D001 排空并结算在途请求。

**边界**　`--key-count` 是这一轮的键数，`--seconds` 是发放额度的时间上限。全部编号已开始写出、到达上限或收到 Ctrl+C 时停止发放。容量不足时计入本地跳过，尚未写出的编号仍可使用后续额度。已开始发送的失败请求不重放。各工作线程负责互不重叠的编号区间，按实际开始写出的帧数推进。GET 的读取契约见 [D004](#d004-get-直接读取既有数据)。

**验证**　Release 直连临时 Redis，以 4 个线程、50 条连接、目标 100 万 QPS 写入 1,000 万个键，键和值均为 16 字节。用时 10.011 秒，Redis 记录 1,000 万次 SET，结束时保留 1,000 万个键，客户端失败和跳过均为零。

## D004 GET 直接读取既有数据

**状态**　已替代。2026-12-10 已由 [D012](#d012-压测客户端统一为---cmd-模板与单一流式回复解析) 合并至 `--cmd` 统一命令模板。

**决定**　GET 在连接就绪后按指定速率轮转读取，数据由 Redis 和操作者管理。命中的二进制字符串、空字符串与缺键的 RESP2 nil 均为正常回复。时延覆盖整个响应的接收，Redis 错误回复仍计失败。`--value-size` 指定 SET 写入的字节数。

**与 D002 的关系**　原有的随机起始键和临时数据准备、清理流程会使独立 GET 无法复用之前留下的数据。SET 和 GET 现在都从编号零开始，同一键长和编号跨进程产生相同的字节串。即使改变访问的键数，已写入的编号仍可寻址。

**验证与复核**　独立进程从上次 SET 留下的数据读取 20 万次，Redis 记录 20 万次命中，期间 SET 和 DEL 的增量均为零。独立审查者 Codex（workload）核对了 D003 和 D004 的编号分配、部分写、在途排空、GET 回复解析及 CLI 用例，另以 Release 验证了跨进程键映射、分片回复和中断结算。复核通过，待修复项为零。

## D005 GET 逐请求均匀随机选键

**状态**　部分替代。逐请求独立均匀随机抽样保留于 `--cmd` 的 `__rand__int__` 占位符，`--command GET` 入口由 [D012](#d012-压测客户端统一为---cmd-模板与单一流式回复解析) 替代。

**决定**　每条 GET 从零到 `--key-count - 1` 独立等概率抽取一个编号。一个键可重复命中，运行期间也可能有键从未被选中。按现有编码读取 SET 留下的数据。一次请求只使用一个编号，部分写续传时沿用已选键。

**依据**　用连续编号访问按编号写入的键可能受益于缓存局部性。随机抽样用来测量分散访问。每个工作线程使用自己的伪随机数生成器，所需状态与键数无关。新旧结果按各自的访问分布比较。

**验证**　两版 Release 在同一临时 Redis 8.10.1 上读取 1,000 万个键，键和值均为 16 字节。Redis 配置一个 I/O 线程，关闭持久化。客户端使用 4 个线程、50 条回环连接，每连接在途上限 1024，目标 400 万 GET/s。两种分布分别预热后，按顺序、随机、随机、顺序各测 8 秒。合计服务端调用数除以观测总时长，顺序为 3,977,805 GET/s，随机为 3,976,382 GET/s。Redis 进程每次 GET 分别消耗 0.227 和 0.237 微秒 CPU 时间，两组均为全命中。在相同参数下经单 Worker、单后端连接的代理各跑 8 秒，两版的服务端实收数也均与客户端成功数相等。

## D006 显式设置流水线长度与空闲连接复用

**状态**　部分替代。连接复用规则继续适用，工作线程在连接空闲时直接领取额度，见 [D009](#d009-工作线程从共享原子令牌桶按需领取额度)。

**决定**　压测前建好全部 `--clients` 条 TCP 连接。每次从空闲连接中选一条，在当前令牌额度内发送最多 `--pipeline-len` 条命令，默认值为 1。只要本批还有未结算的命令，该连接就保持忙碌。最后一条完整回复使这条连接重新可选，各连接独立工作。部分写出的命令继续在原连接写完。超时、断开、每条回复的计时和错误归类沿用 [D001](#d001-固定到达速率与逐请求结算)。

**兼容性与限速**　旧版默认每连接在途上限为 1024，部分回复就能腾出位置。使用旧参数 `--max-inflight` 会退出并提示改用 `--pipeline-len N`，或删除旧参数以使用深度 1。单一令牌桶控制每秒命令总数，每条命令消耗一个令牌。工作线程发布新可用容量时唤醒调度，连接可在下一次定时检查前获得额度。

**验证**　两条连接分别扣住和放行回复。在深度 1 和 64 下，快连接均在本批最后一条回复收齐后发出下一条命令，此时慢连接仍在等回复。另用 Release 对临时 Redis 的 32,768 个 16 字节键做随机 GET，值为 16 字节，目标 100 万命令/秒，4 个线程、50 条连接，每组 3 秒。服务端记录的吞吐在深度 1、64 下直连分别为 179,482、997,011 GET/s，经单 Worker、单后端连接的代理分别为 45,001、854,903 GET/s。四组的 Redis 命中数均与客户端成功数一致。

**独立复核**　Codex（workload）复核了整批回复边界、连接交替忙闲时的调度唤醒、SET 断线后的编号、参数迁移及上述服务端计数。复核通过，待修复项为零。

## D007 macOS 压测线程持续监听套接字

**状态**　部分替代。套接字持续监听继续适用。macOS 运行阶段切换使用 kqueue 用户事件，见 [D009](#d009-工作线程从共享原子令牌桶按需领取额度)。

**决定**　每个 macOS 压测工作线程持有一个 kqueue。通知管道和连接在各自 fd 的生命周期内持续监听可读事件，连接建立和写入受阻时按需监听可写事件。其他平台沿用 libco 的等待路径。令牌分配、连接容量和统计窗口沿用 [D001](#d001-固定到达速率与逐请求结算) 和 [D006](#d006-显式设置流水线长度与空闲连接复用)。

**依据**　默认流水线深度为 1 时，采样在同一组长连接的就绪探测、kqueue 注册和移除上反复取到调用栈。每个压测线程独占这些 fd，只运行一个收发循环，可以复用内核中的注册。重连得到的套接字须重新注册，即使系统复用了同一个 fd 数值。若线程上开始调度其他协程，须重新评估在本线程直接等待事件的做法。

**验证**　macOS 上将进程 fd 配额设为 18，单线程可建立 12 条客户端连接并完成 SET。额外创建 libco 事件队列的中间版本只能建立 11 条，工作线程直接运行 kqueue 循环后恢复到 12 条。连续两次收到不完整回复和 EOF 时，三条先后建立的连接复用了同一 fd 数值，9 个 SET 分别结算为 6 个成功和 3 个断连，收端未见重放。[CLI 回归](proxy-benchmark/tests/benchmark_cli_test.py)

## D008 合并同一后端通道中已排队的写入

**状态**　已采纳。

**决定**　通道写协程可以一次 `writev` 发送已排队的多个批次，不额外等请求凑批。后端字节流和回复归属都按提交顺序推进。短写时只交接本次写入触及的批次，部分写入的批次续写至完整。发送缓冲区已满时，写协程按单批路径领取队首并等待可写。后续尚未领取的批次仍可随会话退出撤回。沿用原有写超时、通道故障通知和不重放语义。

**依据**　默认深度 1 的多个客户端常在同一通道各排入一个短请求。逐批调用会为每个请求执行一次写系统调用。一次写可以跨越多个批次，但内核只保证返回实际接收的字节数。写协程和回复协程在同一 Worker 上协作调度，写协程须在下次挂起前登记已触及批次的回复位置。

**验证**　同一通道预先排入 32 批单条 PING，对端收齐 448 字节并回了 32 个 PONG。实测写系统调用由 32 次降到 1 次。另用 4 MiB SET 制造跨批短写，撤回尚未写出的命令后，下一会话仍收到自己的回复。[短写与撤回回归](tests/backend_channel_test.cpp)

**两项优化的合计实测**　同机 macOS arm64、Release、关闭 jemalloc、libco `8a0a6e8`，独占 Redis 8.10.1 实例预填 1,000 万个 16 字节键和值。代理使用 4 个 Worker、每个 2 条后端连接。压测使用 4 个线程、50 条连接、深度 1，按 300 万次/秒计划随机 GET，各跑 300 秒。Redis 实收由 18,863,746 升至 28,326,692，全部命中，两次客户端失败数均为零。去除首尾各一秒后，压测器进程 CPU 由 365.6% 降至 155.1%，代理由 234.3% 升至 242.3%。按同一窗口的成功数折算，压测器每次 GET 消耗 58.2 → 16.4 µs CPU，代理为 37.3 → 25.7 µs。每进程各 100% 的目标仍未达到。

将目标设为每秒 4 万，另各测 10 秒。Redis 分别实收 399,999 和 399,966 个 GET。此时压测器 CPU 从 398.7% 降至 95.0%，代理从 167.6% 降至 124.9%。

**独立复核**　Codex（verify_io）验证了跨会话短写与撤回、EOF 后复用 fd、重连后的大值续写。Codex（io_review）审查了 D007 与 D008 的最终差异，并复验 fd 配额回归。两项改动的行为与结构审查通过。

## D009 工作线程从共享原子令牌桶按需领取额度

**状态**　已采纳。

**决定**　每个压测工作线程在自己的连接空闲时，从同一令牌桶批量领取最多能立即发送的命令数。所有线程用一个原子游标推进已结算的到达序号，桶容量为 5 ms 的全局目标请求量，向上取整。工作线程按套接字就绪、令牌到达、连接超时和统计窗口安排等待。主线程切换运行阶段时唤醒各线程，macOS 使用 kqueue 用户事件，其他平台使用控制通知管道。任一线程首次观察到 Ctrl+C 时固定停止发放的时刻。

**依据**　在 100 条连接、深度 1 的 GET 压测中，工作线程从 1 增至 4 时，旧调度每千次成功触发的通知管道就绪事件从 219 增至 442。直接在连接所属线程领取额度，省去容量发布、主线程分配和管道唤醒。工作线程继续独占套接字、SET 编号区间和在途请求。全局速率、突发上限及截止时刻的额度在所有线程间共同结算。

**影响范围**　本决定替代 D001 的主线程派发、D006 的容量通知和 D007 对压测器通知管道的监听。各连接的流水线、回复结算与重连规则继续适用。

**回归**　1,000 QPS 下，8 个线程在同一时刻各申请最多 2 枚，20 枚到达量共领取 5 枚、跳过 15 枚。3 QPS 下首枚令牌在 340 ms 仍可领取。截止时刻的最后一枚令牌只发送一次。进度输出管道写满后触发 Ctrl+C，服务端在恢复读输出前就停止收到新请求。macOS 的 16 个 fd 配额可容纳 12 条连接、一个 kqueue 和标准输入输出。[令牌桶测试](proxy-benchmark/tests/metrics_test.cpp) · [CLI 回归](proxy-benchmark/tests/benchmark_cli_test.py)

**同机对照**　macOS arm64、Release、关闭 jemalloc，Redis 8.10.1 使用 1 个 I/O 线程。1,000 万个键和值均为 16 字节，100 条回环连接、深度 1、随机 GET、目标 300 万 QPS、超时 1 秒。代理使用 4 个 Worker、每个 2 条后端连接。两版交替运行，每组两次各 8 秒，第二轮反转次序。表中吞吐为 Redis 实收总数除以 16 秒，CPU 为各轮去除首尾各一秒后的进程均值。

| 压测线程 | 经代理 GET/s，旧 → 新 | 压测器 CPU，旧 → 新 | 直连 Redis GET/s，旧 → 新 |
| ---: | ---: | ---: | ---: |
| 1 | 112,796 → 118,652 | 79.0% → 56.0% | 224,823 → 231,126 |
| 2 | 102,439 → 111,371 | 117.4% → 76.4% | 252,099 → 256,485 |
| 4 | 100,130 → 99,829 | 158.6% → 103.4% | 231,081 → 239,855 |

4 线程经代理时，每次成功 GET 的压测器 CPU 时间从 15.79 降至 10.35 µs。单独测事件，每千次成功 GET 的通知管道就绪次数从 520 降至 0。另将全局速率设为 3 QPS，6 秒内两版均收到 18 条回复，工作线程的空 kqueue 返回从 21,146 次降至 69 次。

**300 秒长测**　新版以同样的 100 条连接和深度 1、4 个压测线程经代理发送，Redis 实收并命中 31,428,782 个 GET，平均 104,763 GET/s。9 亿计划份额中本地跳过 868,571,218 个，已发请求失败数为零。去除首尾各一秒后，压测器、代理、Redis 平均 CPU 分别为 106.8%、241.1%、22.7%，压测器平均请求时延为 0.949 ms。

**隔离应答端**　将下游换成同机 8 线程 RESP2 应答端，直接为每个 GET 返回 16 字节固定值。客户端沿用 100 条连接和深度 1，1、2、4 线程各交替测两轮，每轮 6 秒。收端核对的新版本吞吐依次为 170,950、174,577、161,028 GET/s。另在 4 线程的领取路径单独计数，503,798 次 CAS 尝试中有 3,311 次重试。移除逐批通知降低了 CPU 成本，固定并发下的端到端吞吐仍未随线程数线性增长。

在同一应答端给连接读取路径加计数器后，965,108 个成功 GET 对应 965,108 次有数据的 `recv` 和 965,108 次返回 `EAGAIN` 的 `recv`。每次完整回复后，当前读循环会再探测一次套接字。[连接读取路径](proxy-benchmark/connection.cpp)

**独立复核**　Codex（rate_review）核对了并发领取、截止与中断、有限 SET 的首字节和排空、阶段通知的生命周期，以及原始 Redis 和应答端计数。低速舍入和输出受阻时中断的反例已修正并通过复测。

## D010 libco 原生 ARM64 切换、持久 FdWatcher 与双端热路径优化

**状态**　已采纳。2026-12-10 经用户确认采用方案 B，保留 `redis_proxy` Worker 的 libco 协程架构，一并优化 `/Users/ginobili/code/self/libco`（同步至 `thirdparty/libco`）、`redis_proxy` 与 `proxy-benchmark`。

**背景与采样证据**　在 macOS arm64（Apple M5 Max, Release, 关闭 jemalloc）复现 `proxy-benchmark`（4 线程、100 连接、depth 1、目标 300 万 GET/s）→ `redis_proxy`（4 Worker × 2 后端连接）→ `redis-server`（10 万 16B 键/值）时，采样显示 `redis_proxy` 占 245.8% CPU（111.7k GET/s，21.9 µs/GET，RSS 71 MB），其中 82% 耗时来自 `co_poll` 与 ucontext 切换：`::poll(..., 0)` 50.0%、POSIX `swapcontext`（`sigprocmask`+`__sigaltstack`+`__getrlimit`）14.0%、每次等待的 `kevent(EV_ADD/DEL)` 与哈希节点分配 11.8%、短读后多余 `read -> EAGAIN` ~6.2%；用户态另含 `UnpackOne` 每帧 3 KiB `memset`、`CommandRules::normalize` + `__toupper` 拷贝和 `BufferChain` 堆分配。`proxy-benchmark` 占 105.9% CPU（9.40 µs/GET），存在每轮 4 次全量 O(N) 连接扫描、每请求 ~9 次 `Clock::now()`、单缓冲走 `writev`/`recv` 与 `TokenBucket::retired_` 缓存行伪共享。

**决定**
1. **`libco`**：在 ARM64 启用汇编 `coctx_swap`（保存 `x19`–`x30`、`sp`、`d8`–`d15`）替代 `swapcontext`；新增持久注册接口 `co::FdWatcher`（底层 `EpollCtx::watchAttach/watchUpdate/watchDetach`，macOS 批提交 `kevent` 变更并按需懒禁用未等待方向的过滤器）。
2. **`redis_proxy`**：`CoSocket` 和 `Worker` 通知等待改用 `co::FdWatcher`，短读（`n < writable`）后下次等待优先挂起以省去 `read -> EAGAIN`，单切片直走 `::write`；`BufferChain` 内联 2 个 `BufferSlice`、`IoBuffer::consume` 原地复用单热块；`RespParser` 对常见扁平命令（`argc <= 64`）与标量回复走零 `memset` 快路径并保留 `UnpackOne` 兜底；`CommandRules::validate` 改用 512 槽定长 ASCII 哈希表。
3. **`proxy-benchmark`**：`WorkerPoll::wait` 返回就绪连接索引、`poll.set` 仅在 fd/events 变化时更新、引入 O(1) 空闲连接环形队列与懒超时扫描；收敛 `Clock::now()` 至每批次最多 2 次；单片段写改走 `::write`、读改走 `::read`、`Workload::frame` 原地覆写键区、`Connection` 内联单槽 `Starts`；`TokenBucket::retired_` 按 128 字节对齐隔离缓存行。

**取舍与替代方案**　曾对比方案 A（将 `redis_proxy` Worker 改为无协程的直接事件循环，不改 `libco`）。用户选择方案 B 以保留协程模型并让 `libco` 本身获得原生 ARM64 切换和持久监听能力。代价是每连接仍保留 libco 协程栈，但 ARM64 原生切换使 100 连接常驻 RSS 从 71 MB 降至 17 MB；若未来需要单机数万并发连接，可再评估是否引入无栈状态机或更小协程栈。

**同机实测对照**（Apple M5 Max, macOS arm64, Release, `REDIS_PROXY_USE_JEMALLOC=OFF`, 独占临时 Redis 预填 10 万个 16B 键/值, 100 连接, 目标 300 万 GET/s，失败均为 0，Redis `INFO commandstats` 计数与客户端成功数完全一致）：

| 场景 | 吞吐 (GET/s) | `redis_proxy` CPU / 单 GET | `proxy-benchmark` CPU / 单 GET | `redis-server` CPU | avg / p99 延迟 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 经代理 4w/2b + 4t, depth 1（旧） | 111,733 | 245.8% (21.9 µs, 71 MB) | 105.9% (9.40 µs) | 22.0% | 0.88 / 1.50 ms |
| 经代理 4w/2b + 4t, depth 1（新） | **151,551** (+35.6%) | **209.1%** (13.8 µs, 17 MB) | **133.0%** (8.78 µs) | 74.3% | **0.65 / 0.87 ms** |
| 经代理 1w/1b + 1t, depth 1（新） | **266,819** | **100.1%** (3.75 µs, 12 MB) | **94.4%** (3.54 µs) | **12.3%** | **0.35 / 0.43 ms** |
| 经代理 1w/1b + 4t, depth 1（新） | **276,075** | **99.6%** (3.61 µs, 12 MB) | **169.3%** (6.13 µs) | **12.0%** | **0.36 / 0.48 ms** |
| 直连 Redis + 1t, depth 1（新） | 266,798 | — | 92.6% (3.47 µs) | 99.3% | 0.34 / 0.50 ms |
| 直连 Redis + 4t, depth 1（新） | 271,658 | — | 177.9% (6.55 µs) | 98.9% | 0.36 / 0.56 ms |
| 经代理 4w/2b + 4t, depth 64（新） | **3,000,000** (0 丢弃) | **272.7%** (0.91 µs, 21 MB) | **214.6%** (0.72 µs) | 98.8% | **0.62 / 0.92 ms** |

优化后 `sample` 采样中，`redis_proxy` 的 `poll`（5204 → 0）、`swapcontext`（1461 → 0）、`kevent(ADD/DEL)`（1230 → 0）全部归零，用户态总占比降至 ~2.4%，剩余 CPU 97%+ 为内核 TCP `read`/`write`/`kevent`。同机 100 条 depth 1 连接下，`1w/1b` 单 Worker 在单个 `kqueue` 内自然合批后吞吐达到 276k GET/s（超过直连单 Redis 的 271k GET/s），`redis_proxy` 单 GET CPU 降至 3.61 µs，同时将 `redis-server` CPU 压低至 12.0%。`4w/2b` 在 100 条 depth 1 连接下因后端分散至 8 条连接且 4 线程更频繁唤醒 `kevent`，单 GET 内核开销高于 `1w/1b`。

**独立复核**　独立只读审查者（[Independent Code Reviewer](conversation://100e4174-037b-44a6-9274-d019bd121d10)）核对了 `libco` ARM64 汇编上下文切换与 `FdWatcher`、`redis_proxy` I/O/解析/规则/缓冲，以及 `proxy-benchmark` 事件循环与写分片。首轮检出的两项阻断缺陷（`FdWatcher` 挂起析构 UAF、`WorkerPoll` 关闭 fd 时未清理 `changes_`）及边界建议均已修复并复测通过，最终结论：Approve，待修复项为零。

## D011 macOS 自适应事件批合并、回包直写快路径与压测器去 hook 解耦

**状态**　已采纳。2026-12-10 经用户确认实施，承接 [D010](#d010-libco-原生-arm64-切换持久-fdwatcher-与双端热路径优化)，不修改 `thirdparty/libco` 子模块。

**背景与采样证据**　在 D010 基础上以目标负载（`redis_proxy --workers 4 --backend-conns 2` + `proxy-benchmark --command GET --qps 3000000 --threads 2 --clients 100`，depth 1，Apple M5 Max, Release）剖析，`redis_proxy` 仍占 226.8%–236.1% CPU（157.7k GET/s，14.38 µs/GET，avg 0.624 ms），`proxy-benchmark` 占 118.5%–127.6% CPU（7.51 µs/GET），`redis-server` 占 77.6%–79.8% CPU。`sample` 与 8 组扩展性对照证明：用户态占比仅 2%–3%，97%–98% CPU 位于内核 `kevent`/`read`/`write`；根因是 4 个 Worker（每 Worker 25 连接，约 57% 忙）与 2 个压测线程（每线程 50 连接，约 60% 忙）反复在 `kevent` 睡眠并被每 1–2 个小包触发跨核 Mach IPI 唤醒，导致 87% 的后端写退化为单条 `write()` 且 7 线程争用 XNU 回环锁（对比 `1w/1b + 2t` 达 283.5k GET/s、`proxy` 99.7%、`redis` 13.1%；即使直连 Redis，`2t` 压测器仍占 123.3%）。同时 macOS 上 `proxy-benchmark` 经 `redis_proxy_core` 链接了未使用的 `libco` syscall hook，`CoSocket` 的 `read`/`write` 也经过了该包装层。

**决定**
1. **`redis_proxy` 回包直写与原始系统调用**：`ClientSession::onBackendReply` 在 `state_ == kOpen && pending_replies_ == 0 && client_out_.empty() && client_out_bytes_ == 0` 且回复未超 `max_client_output_bytes` 时，直接执行一次非阻塞 `tryWrite`，完整写出则跳过 `client_out_` 入队与 `writerLoop` 协程唤醒；部分写出则通过 `front_write_offset_` 交由 `writerLoop` 续写。`CoSocket` 在支持 `RTLD_NEXT` 的平台上通过 `dlsym(RTLD_NEXT, ...)` 直调原始 `read`/`write` 绕过 `libco` hook。
2. **`redis_proxy` macOS 自适应事件批合并**：`Worker::run` 在 macOS 上通过 `co::co_eventloop` 的每轮回调运行滞回合并控制器（仅当 `workers > 1 && sessions_.size() >= 4` 且连续 2 轮非空小批时启用，目标批大小 `min(sessions_.size(), 24)`，窗口 `50–125 µs` 步进 `25 µs`；空闲、单 Worker、少连接、孤立突发或自然大批如 depth 64 均自动退回 0）。非 Apple 平台不编译该状态与回调开销。
3. **`proxy-benchmark` 去 hook 解耦与 macOS 自适应合并**：`Connection` 改用直接持有的 RAII `fd_`，macOS 构建仅链接 `cpp_util_conn_util`、`redis_resp`、`pthread`（及可选 `jemalloc`），彻底移除 `libco` hook 包装；`TokenBucket::arrivals` 对 `rate <= UINT64_MAX / 1e9` 走 64 位整数快路径消除 128 位除法；macOS 多线程测量阶段在 `threads > 1 && conns/thread >= 4 && idle_count == 0` 且未中断时启用受 `wake_at` 严格裁剪的滞回合并窗口（`50–100 µs`，目标批大小 `min(conns * 3 / 4, 32)`）。

**取舍与边界**　在多线程高并发饱和场景下，压测器侧微秒级合并窗口可能给单次延迟采样引入最多约半个窗口的偏移（实测因消除内核回环锁争用，端到端 `avg_ms` 反而由 0.624 ms 降至 0.434 ms）；若多 Worker 代理单 Worker 上挂有 `>= 4` 条连接但仅一条连接连续紧簇闭环发压，连续 2 轮 I/O 后也可能进入 `50–125 µs` 窗口（单连接/低 QPS 开环或 `--workers 1` / `--threads 1` 完全零触发）。若未来迁移到支持 `io_uring` 或用户态协议栈的环境，应重新评估并移除基于 `nanosleep` 的合并窗口。

**同机实测对照**（Apple M5 Max, macOS arm64, Release, 默认 jemalloc ON, 独占临时 Redis 预填 20 万个 16B 键/值，失败数均为 0，全部场景的 Redis `INFO commandstats` 执行增量与客户端成功数精确一致）：

| 场景 | 吞吐 (GET/s)，旧 → 新 | `redis_proxy` CPU，旧 → 新 | `proxy-benchmark` CPU，旧 → 新 | `redis-server` CPU，旧 → 新 | avg / p99 延迟，旧 → 新 |
| --- | ---: | ---: | ---: | ---: | ---: |
| `4w/2b + 2t`, 100c, d1（目标） | 157,736 → **211,079** (+33.8%) | 226.8% → **102.9%** (-54.6%) | 118.5% → **81.7%** (-31.1%) | 77.6% → **26.6%** | 0.624 / 0.85 → **0.433 / 0.664 ms** |
| `4w/2b + 4t`, 100c, d1 | 151,551 → **218,299** (+44.0%) | 209.1% → **113.6%** | 133.0% → **112.0%** | 74.3% → **28.8%** | 0.65 / 0.87 → **0.433 / 0.697 ms** |
| `1w/1b + 2t`, 100c, d1 | 283,464 → **269,215** | 99.7% → **98.3%** | 127.3% → **107.4%** | 13.1% → **15.1%** | 0.342 → **0.324 / 0.493 ms** |
| `4w/2b + 4t`, 100c, d64 | 3,000,000 → **3,000,059** | 272.7% → **154.1%** | 214.6% → **186.7%** | 98.8% → **82.8%** | 0.62 / 0.92 → **0.489 / 0.922 ms** |
| `4w/2b + 1c`, 100 QPS | — → **100** | — → **3.1%** | — → **0.7%** | — → **0.4%** | — → **0.178 / 0.293 ms** |
| `4w/2b + 100c`, 20 QPS | — → **20** | — → **2.2%** | — → **0.4%** | — → **0.2%** | — → **0.252 / 0.343 ms** |
| 直连 Redis + `2t`, 100c, d1 | 280,451 → **272,998** | — | 123.3% → **107.6%** | 99.5% → **99.4%** | 0.342 → **0.317 / 0.522 ms** |

**独立复核**　独立只读审查者（[Independent Code Reviewer](conversation://50ecd84f-3fa5-452c-b33c-690f3aa8d063)）核对了 `ClientSession` 直写与 `front_write_offset_` 顺序/部分写/排空/超限守恒、`CoSocket` `dlsym(RTLD_NEXT)`、`proxy-benchmark` RAII `Connection` 与链接解耦、`TokenBucket::arrivals` 溢出边界以及 macOS 合并窗口的 `wake_at`/中断裁剪。无 Critical 缺陷；检出的非 Apple 未屏蔽字段与文档同步两项 P2 及全部 P3 建议（`active_streak_` 饱和计数、成员顺序、多余 `close` 检查、`TokenBucket` 边界单测）均已修正并通过全量 `make test`（23/23 通过）。

## D012 压测客户端统一为 `--cmd` 模板与单一流式回复解析

**状态**　已采纳。2026-12-10 经用户确认，替代 [D002](#d002-按编号生成压测数据)–[D005](#d005-get-逐请求均匀随机选键) 中 `--command PING|GET|SET` 的专有命令与单轮有限 `SET` 路径。

**决定**
1. `proxy-benchmark` 仅保留 `--cmd TEMPLATE` 作为统一命令入口（支持 `PING`、`GET`、`SET`、`HMSET`、`HGETALL` 等任意 RESP2 命令），移除 `--command`、`--key-size`、`--value-size`、`--key-count`、单轮有限 `SET` 状态机（`single_pass_set_`、`unreserved_set`）以及 3 段 `Workload::Frame` 拼接。传入已移除的 `--command` 时退出码 2 并给出迁移至 `--cmd` 的提示。
2. `Workload::frame` 在无占位符时零拷贝返回预编码静态帧，有占位符时凭 64 位种子独立替换各处 `__rand__int__`（支持内联范围与前置补零/二进制编码）与 `__rand_str__`。
3. `Connection::parseReplies` 移除 `consumeGetBulk` 与 `redis::UnpackOne` 兜底分支，统一使用单一 O(1) 内存流式状态机 `consumeReply` 消费任意合法 RESP2 回复（含 `HGETALL` 返回的 `*0\r\n` 与数百 KiB 大数组，并在顶层 header 跨包切分时不提前变更状态），顶层 `-` 错误计入 `reply_errors` 并保持 FIFO 对齐。

**取舍与复核**　不再由压测器自身承担“单轮不重复预填 N 个键”的职责，批量预填交由外围测试/压测脚本（如 `RespClient` 流水线 `SET`/`HSET`/`SADD`）完成；换取压测客户端收发与解析彻底单一路径、减少双套状态与维护成本。若未来需要压测器内置有限顺序写入，可在 `--cmd` 占位符体系中按需增量扩展。

---

## D013: 仅在协程状态机层保留轻量 TLA+ 形式化验证

- **状态**：已接受（2026-12-14）
- **位置**：[`formal/tla/ProxySessionChannel.tla`](formal/tla/ProxySessionChannel.tla)、[`formal/scripts/run_tla.sh`](formal/scripts/run_tla.sh)、[`Makefile`](Makefile)

**背景**　仓库最容易在重构中引入隐蔽回归的逻辑集中在协作式协程交错：`ClientSession`、`BackendChannel`、`BackendPool` 与 `CoroutineSignal` 之间的 D008 合写与 `detachOwner` 回复流对齐、D011 直写快路径互斥、本地校验错误等待屏障、空闲后端 `read_timeout_ms` 交互及关闭活性。初期曾并行试验过 ESBMC 代码级 BMC（含 8 个伪 STL 适配头与 Docker 镜像）和 C++ 轨迹插桩验证，但总体膨胀至 4,000+ 行且入侵生产代码，对纯函数模块（`RespParser` / `Buffer` / `CommandRules`）的维护成本远高于收益。

**决策**　将形式化验证收敛为**零生产代码入侵、无 Docker 依赖**的单一轻量 TLA+ 层（`formal/` 共 ~730 行），作为可选入口挂载到 `make verify-formal` / `make verify-formal-mutate`，不影响默认 `make test` 离线门禁：

1. **状态机穷举验证（TLC）**：在 [`formal/tla/ProxySessionChannel.tla`](formal/tla/ProxySessionChannel.tla) 建模 `ClientSession`、`BackendChannel`、`BackendPool` 与 `CoroutineSignal` 的协作式挂起点，验证 8 条安全性不变式（严格 FIFO、单通道亲和、`queued_commands_` 守恒、后端线序对齐、D011 直写互斥与 `client_out_bytes_` 守恒、退出后无悬空 `ReplySink*`、正常 `drain` 不丢回复、空闲后端读超时不误杀健康连接/新请求）以及 2 条活性属性（`drain/abort` 必终止、`stop` 必达 `Stopped`）。
2. **缺陷与变异负例校准**：`make verify-formal-mutate` 包含 4 组负例——回归复现历史 `BackendChannel::readerLoop` 空闲 `read_timeout_ms` 误杀缺陷（`FixIdleReadTimeout = FALSE`，生产代码已于 commit `e0b1832` 修复），以及去掉 D011 `client_out_bytes_ == 0` 守卫、漏清空 `pending_queue_` 悬空指针、漏发 `writer_signal_.notify()` 死锁 3 组变异——验证模型具备真实检出能力。

**否决的替代方案**
- **保留 ESBMC C++ BMC 与自研 STL compat 层**：2,000+ 行适配成本高、依赖 Docker 且受限于小展开界；解析器、缓冲区与规则表等纯函数模块的缺陷挖掘更适合轻量 Fuzzing（如 libFuzzer + ASan/UBSan）与单元测试。
- **保留手工剧本的 C++ Trace 插桩**：需修改 `src/client_session.cpp`、`src/backend_channel.cpp` 与 `CMakeLists.txt`，且仅回放固定剧本，维护成本高于收益。

**边界与复核条件**
- TLA+ 在有限会话/通道/命令数配置下穷举，不覆盖 OS 内核 TCP 语义、`libco` 汇编切换或非状态机模块。
- 当修改 `ClientSession` / `BackendChannel` / `BackendPool` / `CoroutineSignal` 的挂起点、队列或超时策略时，同步更新模型并运行 `make verify-formal` 与 `make verify-formal-mutate`。回滚仅需删除 `formal/` 与 `Makefile` 中两个可选目标，对生产构建零影响。

---

## D014 压测端全平台去 libco 解耦、纳秒指标与代理核心单轨化简化

- **状态**：已采纳（2026-12-29）。补充记录 `418a463` 引入的压测器破坏性输出变更与 macOS 轮询选项，并采纳随后代码审查提出的全仓结构简化与跨平台契约对齐方案。
- **范围**：[`proxy-benchmark/`](proxy-benchmark/)、[`include/redis_proxy/resp_parser.h`](include/redis_proxy/resp_parser.h)、[`src/resp_parser.cpp`](src/resp_parser.cpp)、[`src/client_session.cpp`](src/client_session.cpp)、[`src/backend_channel.cpp`](src/backend_channel.cpp)、[`src/proxy_server.cpp`](src/proxy_server.cpp)、[`include/redis_proxy/worker.h`](include/redis_proxy/worker.h)、[`src/worker.cpp`](src/worker.cpp)、[`src/co_socket.cpp`](src/co_socket.cpp)。

**背景**
1. 提交 `418a463` 将 `proxy-benchmark` 每秒与 `summary` 输出从毫秒升级为原生纳秒直方图（`avg_ns` / `p50_ns` / `p99_ns` / `p999_ns` / `p9999_ns` / `max_ns`），macOS 改用 `kevent64(KEVENT_FLAG_IMMEDIATE)`，并开放 `--no-coalesce` 与 `--busy-poll-us`；但 `--busy-poll-us` 仅在 `#ifdef __APPLE__` 实现（非 Apple 平台静默失效），且 QoS 提升耦合到 `--no-coalesce`。
2. D011 将 `proxy-benchmark/connection.cpp` 改为原生 RAII fd 后，非 Apple 平台仍仅为了调用一次 `co::co_poll` 而链接整个 `redis_proxy_core`（连带 `libco` syscall hook）并在每线程包裹单条协程。
3. `9e01479` 将请求解析收敛为 O(1) `ScanCommandFrame` 后，`RespParser::nextReplyFrame` 仍保留标量快路径 + `redis::UnpackOne`/`scratch_` 堆倍增双轨路径，残留不可达的 `kNoMemory` 分支、忽略的 `consumed` 出参与 `redis::detail::` 私有命名空间依赖；同时 `ProxyServer` 主线程仅为单一 `acceptLoop` 启动了 `libco` 协程与事件循环。

**决定**
1. **`proxy-benchmark` 纳秒指标与全平台去 `libco` 解耦**：保留 `418a463` 的原生纳秒直方图与 macOS `kevent64(KEVENT_FLAG_IMMEDIATE)`；非 Apple 平台改用 POSIX `::poll` 直接运行在工作线程上，统一全平台 CMake 链接依赖（不再链接 `redis_proxy_core` / `libco`）；将 `--busy-poll-us` 实现为跨平台能力（活跃后忙轮询 `N` µs，零延迟轮询就绪事件），macOS 线程统一设置 `QOS_CLASS_USER_INTERACTIVE` 避免 `--no-coalesce` 混淆调度优先级，并复用 `Worker::frame_heads_` 消除 `Connection::finishPartial` 对大帧的重复堆分配。
2. **`RespParser` 单轨 O(1) 迭代回复扫描**：合并 `FastScanScalarReply` 与 `UnpackOne`/`scratch_` 为单一 O(1) 内存迭代式 `ScanReplyFrame`（固定深度栈数组、短头 32B 内联换行扫描与内联 `ParseSignedInt64` 摆脱 `redis::detail::` 依赖），移除 `ParseStatus::kNoMemory`、`scratch_`、`ClientSession` 不可达分支及 `nextReplyFrame` 冗余 `consumed` 出参。
3. **`ProxyServer` 接入线程去单协程壳与杂项清理**：`ProxyServer::run()` 直接运行基于 `::poll` 的 `acceptLoop()`；清理遗留未使用的 `<poll.h>`、`Worker::id_` 与 `ProxySessionChannel.tla` 过时注释。

**取舍、回滚与复核触发条件**
- `proxy-benchmark` 输出列从毫秒切换为纳秒属于不兼容变更，外部解析脚本需同步适配。
- 非 Apple 平台压测器使用 POSIX `::poll` 以换取零额外依赖与单路径维护；若未来在 Linux 宿主机需压测数千以上并发连接，再按实测剖析按需引入轻量原生 `epoll`，不再回耦 `libco`。
- `RespParser` 单轨扫描只校验帧边界与限额（不构建 AST），若未来代理需要解析并改写回复内容，再按需为具体命令引入轻量解析；各项改动局部可逆。

**验证与实测对照**
- **门禁与跨平台验证**：macOS 上 `make test`（24/24 CTest + `make lint`）、`make test-sanitizers`（ASan / UBSan / TSan 各 24/24）、`make verify-formal`（3 组配置 8 Safety + 2 Liveness）与 `make verify-formal-mutate`（4 组负例）全部通过；Linux Docker（GCC 14.2.0, `-Werror`）验证 `proxy-benchmark` 零 `libco` 符号依赖且 `benchmark_metrics_test` + `benchmark_cli_test`（含 `--no-coalesce --busy-poll-us 50`）全通过，Clang 19.1.7 编译 `redis_proxy_core`（含 `src/resp_parser.cpp`）零告警通过。
- **同机严格交替性能对照**（Apple M5 Max, 18 核, macOS arm64, Release, `REDIS_PROXY_USE_JEMALLOC=ON`，双边均链接 `_je_malloc`，独占临时 `redis-server --io-threads 1`，每组先预热后 5 轮严格交替 A/B/B/A × 4 秒，共 60 次运行全部 `failed=0` 且 `Redis INFO commandstats` 实收增量与客户端成功数 100% 精确一致）：
  - **代理 `HGETALL` 2,500 字段（5,000 元素，~115 KiB/回复，4w/2b + 2t, 20c, d1）**：QPS `8,416 [8,228–8,561]` → **`9,092 [8,434–9,525]`**（+8.0%），avg `2.33 → 2.15 ms`，代理 CPU `151.15 [147.44–155.02]` → **`90.65 [86.82–118.38] µs/op`**（-40.0%，零重叠），代理峰值 RSS `29.6` → **`21.5 MB`**（-27.4%）。
  - **代理 `HGETALL` 200 字段（400 元素，4w/2b + 2t, 50c, d1）**：QPS `95,668` vs `95,465`（`no measurable difference`），代理 CPU `9.43 [9.39–9.59]` → **`8.11 [7.96–8.18] µs/op`**（-14.0%，零重叠），代理峰值 RSS `18.4` → **`16.4 MB`**。
  - **代理 `GET` d1（4w/2b + 2t, 100c）**：QPS `213,860 [211,848–214,050]` vs `213,351 [213,173–216,423]`、代理 CPU `4.98` vs `4.96 µs/op`、压测 CPU `3.92` vs `3.93 µs/op`（吞吐/CPU 均 `no measurable difference`，`sample` 剖析确认 99%+ 活跃耗时位于 XNU 内核 `read`/`write`/`kevent`/`writev`）；代理峰值 RSS `20.5` → **`18.9 MB`**（-1.6 MB）。同配置直连 Redis `GET` d1 为 `279,252 [220,653–282,886]` vs `274,643 [151,092–283,263] GET/s`（前 4 轮含宿主机波动，后 6 轮稳定于 `274.6k–283.3k`、`bench_us/op 3.99` vs `4.01`，`no measurable difference`）。
  - **代理 `GET` d64（4w/2b + 4t, 100c, 目标 3M QPS）**：BASE `2,999,992 [2,997,010–3,000,000]`（3/5 轮含 `34/306/11,960` 丢弃）vs CAND `3,000,000 [3,000,000–3,000,000]`（5/5 轮 0 丢弃），`proxy_us/op 0.60` vs `0.59`、`bench_us/op 0.55` vs `0.58`（`no measurable difference`），代理峰值 RSS `22.8` → **`21.1 MB`**。
  - **低延迟开环 `GET`（`--no-coalesce --busy-poll-us 50`, 4w/2b + 2t, 20c, 10k QPS）**：avg `229.8` vs `223.1 µs`、p99 `350.2` vs `362.5 µs`（区间重叠，`no measurable difference`），代理峰值 RSS `14.7` → **`13.1 MB`**。
- **独立复核**：独立只读审查者（[Independent Code Reviewer](conversation://edd8cc14-a75f-4f0d-8032-bbae13b98120)）核对了全部 20 个变更文件、`ScanReplyFrame`/`ParseSignedInt64` 边界、`ProxyServer` 去协程、`proxy-benchmark` 跨平台解耦与 `frame_heads_[0]` 复用以及 60 轮压测原始日志；生产与测试 C++ 零缺陷，检出的 D014 文档表述偏差（P2）与非 Apple `::poll` `EINTR` 循环/报告区间精度（P3）均已修正并复验。
