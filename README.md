# redis_proxy

`redis_proxy` 是一个用 C++17 编写的 RESP2 代理。它监听 IPv4 TCP 端口，把白名单内的 Redis 命令及流水线（pipeline）请求转发到同一个 Redis 实例，并按客户端的请求顺序返回结果。

代理使用明文 TCP。后端 Redis 需要允许代理连接后直接执行命令。客户端应使用 RESP2，并关闭发送 `AUTH`、`HELLO`、`SELECT` 或 `CLIENT` 等启动命令的选项。

## 构建

需要 Git、CMake 3.16 或更高版本，以及支持 C++17 的编译工具链。本地示例需要 `redis-server` 和 `redis-cli`。

在仓库根目录执行 `make`（默认构建 `Release` 版本到 `build/`，等同于 `make build`）；清理编译目录执行 `make clean`。Makefile 会在 CMake 配置前按仓库锁定的版本检出缺失的子模块（含嵌套子模块），并保留已有的本地检出。首次从 GitHub 拉取子模块需要 SSH 访问权限。

直接使用 CMake 构建并关闭 jemalloc 时，执行以下命令。

```bash
git submodule update --init --recursive
cmake -S . -B build -DREDIS_PROXY_USE_JEMALLOC=OFF
cmake --build build -j
```

| CMake 选项 | 默认值 | 用途 |
| --- | --- | --- |
| `REDIS_PROXY_USE_JEMALLOC` | `ON` | 在构建目录内编译并链接仓库中的 jemalloc（不修改 `thirdparty/jemalloc`）。构建脚本使用 `make`，缺少 `configure` 时还需要 Autoconf。上面的快速构建示例关闭了此选项。 |
| `REDIS_PROXY_BUILD_TESTS` | `ON` | 构建测试程序。 |
| `REDIS_PROXY_BUILD_BENCH` | `ON` | 构建按批次往返的 `proxy_bench` 和固定 QPS 的 `proxy-benchmark`。 |
| `REDIS_PROXY_WERROR` | `ON` | 对项目自有目标启用严格编译器告警并将告警视为错误（`-Werror`，隔离 `thirdparty/`）。 |
| `REDIS_PROXY_SANITIZER` | `none` | Sanitizer 模式：`none`、`asan`、`ubsan`、`asan_ubsan` 或 `tsan`（不可与 `REDIS_PROXY_USE_JEMALLOC=ON` 联用）。 |

## 本地运行

在第一个终端启动临时 Redis。为本次试用创建独立目录，避免 Redis 读入已有的持久化数据。

```bash
redis_demo_dir=$(mktemp -d /tmp/redis-proxy-demo.XXXXXXXX)
redis-server --bind 127.0.0.1 --port 6380 --save "" --appendonly no \
  --dir "$redis_demo_dir"
```

在第二个终端进入仓库根目录并启动代理。

```bash
./build/redis_proxy --listen 127.0.0.1:6379 --redis 127.0.0.1:6380
```

在第三个终端通过代理读写数据。以下命令分别返回 `PONG`、`OK` 和 `hello`。

```bash
redis-cli -2 -h 127.0.0.1 -p 6379 PING
redis-cli -2 -h 127.0.0.1 -p 6379 SET redis-proxy:demo hello
redis-cli -2 -h 127.0.0.1 -p 6379 GET redis-proxy:demo
```

试用结束后，在前两个终端分别按 Ctrl+C 停止进程，然后在第一个终端执行 `rmdir "$redis_demo_dir"`。

## 配置

可以用 `--config` 加载文本配置文件。每行写一个 `key = value`，空行和以 `#` 开头的注释行会被忽略。配置文件和命令行选项按从左到右的顺序应用。把 `--config` 放在前面，就能用后续选项覆盖文件中的值。

例如，将以下内容保存到 `proxy.conf`。

```ini
listen = 127.0.0.1:6379
redis = 127.0.0.1:6380
workers = 1
backend_conns_per_worker = 1
```

```bash
./build/redis_proxy --config proxy.conf --workers 2 --backend-conns 2
```

| 配置键 | 命令行选项 | 默认值 | 用途 |
| --- | --- | --- | --- |
| `listen` | `--listen` | `127.0.0.1:6379` | 代理监听地址，格式为 IPv4 地址加端口。 |
| `redis` | `--redis` | `127.0.0.1:6380` | 后端 Redis 地址，格式为 IPv4 地址加端口。 |
| `workers` | `--workers` | `1` | 工作线程数，须为正整数。 |
| `backend_conns_per_worker` | `--backend-conns` | `1` | 每个工作线程的后端连接数，范围为 1–4。 |
| `max_request_bytes` | | `536870912` | 单个客户端请求帧的字节数上限（512 MiB）。 |
| `max_bulk_bytes` | | `536870912` | 单个 RESP 批量字符串的字节数上限（512 MiB）。 |
| `max_array_elements` | | `1048576` | 单个 RESP 数组的元素数上限。 |
| `max_pipeline_commands_per_read` | | `1048576` | 客户端会话每轮解析的流水线命令数上限。 |
| `max_client_output_bytes` | | `67108864` | 单个客户端会话待回写数据的字节数上限（64 MiB），超限会中止该慢读会话。 |
| `connect_timeout_ms` | | `5000` | 连接后端 Redis 的超时毫秒数。 |
| `read_timeout_ms` | | `30000` | 客户端和后端套接字等待读取的超时毫秒数。 |
| `write_timeout_ms` | | `30000` | 客户端和后端套接字等待写入的超时毫秒数。 |

## 命令支持

- 白名单包含 `PING`、`GET`、`SET`、`DEL`、`EXPIRE`，以及部分哈希、列表、集合和有序集合命令。代理检查命令名和参数数量，命令选项及数据语义由后端 Redis 校验。
- 白名单外的命令会被拒绝，包括认证、事务、发布订阅、阻塞操作、脚本和管理命令，例如 `AUTH`、`MULTI`、`SUBSCRIBE`、`BLPOP`、`EVAL` 和 `FLUSHALL`。
- 格式正确但未通过命令校验的请求会收到 Redis 错误回复，客户端可以继续使用同一连接。流水线中的回复仍按请求顺序返回。

完整白名单和参数数量限制见 [`CommandRules::Default()`](src/command_rules.cpp)。

## 请求处理流程

1. `ProxyServer` 接收客户端连接，轮询分配给各 `Worker`。[`ProxyServer`](src/proxy_server.cpp) · [`Worker`](src/worker.cpp)
2. `ClientSession` 解析并校验 RESP2 请求，把通过校验的命令批量交给工作线程的 `BackendPool`。[`ClientSession`](src/client_session.cpp) · [`BackendPool`](src/backend_pool.cpp)
3. `BackendChannel` 向 Redis 写入批次并按顺序分发回复。一个客户端还有待返回的回复时，该客户端后续提交的批次沿用同一条后端连接。[`BackendChannel`](src/backend_channel.cpp)

## 测试与压测

完整测试需要 Bash、`tclsh`、`redis-server`、`clang-format` 与 `clang-tidy`（macOS 可通过 `brew install llvm` 安装 `clang-tidy`，Linux 可通过 `apt install clang-tidy` 安装），以及 Python 3（用于运行 `clang-tidy` 并发检查与 `proxy-benchmark` 的 CLI 集成测试）。在仓库根目录运行以下命令构建并执行全部测试与 Lint 门禁：

```bash
make test
```

该命令在严格编译器告警（`-Werror`，仅作用于本项目目标，隔离 `thirdparty/`）下构建项目并生成 `build/compile_commands.json`，通过 CTest 运行 C++ 单元与集成用例、`proxy-benchmark` 单元与 CLI 用例、Lint 自测用例（`lint_self_test`）、已注册的 libco 用例以及 Redis 单元测试（`redis_unit_tests`），随后执行全仓 C++ 格式校验（`.clang-format`）与 `clang-tidy` 静态分析（`.clang-tidy`）。Redis 单元测试会自动启动隔离的临时 `redis-server` 和 `redis_proxy`（使用系统分配的本机空闲端口），并在测试结束后关闭进程、核对代理日志无 Sanitizer 报告并清理临时目录。

单独执行代码格式化或静态检查（覆盖 `include/`、`src/`、`tests/` 与 `proxy-benchmark/`）：

```bash
make format
make lint
```

运行 ASan / UBSan / TSan 构建与全量 CTest（使用独立构建目录 `build-asan`、`build-ubsan`、`build-tsan`，自动配置 `-DREDIS_PROXY_USE_JEMALLOC=OFF`；也可通过 CMake 参数 `-DREDIS_PROXY_USE_JEMALLOC=OFF -DREDIS_PROXY_SANITIZER=asan|ubsan|asan_ubsan|tsan` 配置）：

```bash
make test-asan
make test-ubsan
make test-tsan
make test-sanitizers
```

单独运行 Redis 单元测试时执行 `make test-redis`，也可将已启动的代理地址传给测试脚本。用例源自 Redis 6.2 单元测试子集并适配 Redis 6.2/7+/8+ 后端，范围见[测试清单](tests/redis/unit/manifest.json)。

```bash
make test-redis
bash tests/redis/run_unit_tests.sh 127.0.0.1 6379
```

`integration_proxy_test` 同样会自行启动临时 Redis 和代理；若 `PATH` 中没有 `redis-server`，该用例会打印跳过信息并退出，而 `redis_unit_tests` / `make test-redis` 会直接报错退出。

### 形式化验证

仓库在 [`formal/`](formal/) 维护零生产入侵的轻量 TLA+ 状态机模型，用于穷举检验 `ClientSession` / `BackendChannel` / `BackendPool` / `CoroutineSignal` 的并发安全与活性（不影响默认 `make test` 离线门禁，决策见 [D013](DECISIONS.md#d013-仅在协程状态机层保留轻量-tla-形式化验证)）：

```bash
make verify-formal         # TLA+ / TLC 穷举验证（8 条安全性 + 2 条活性，需 JDK 21 与 tla2tools.jar）
make verify-formal-mutate  # 运行缺陷复现与变异负例（验证模型能捕获真实缺陷）
```

工具准备与范围边界见 [`formal/README.md`](formal/README.md)。

保持本地示例中的 Redis 和代理运行，分别测量直连和代理路径的 `PING` 吞吐量。两次测试使用相同的客户端数、流水线深度和运行时间，工具以 JSON 输出每秒请求数（QPS）。

```bash
./build/proxy_bench --port 6380 --clients 16 --pipeline 16 --seconds 10 --command PING
./build/proxy_bench --port 6379 --clients 16 --pipeline 16 --seconds 10 --command PING
```

### 固定 QPS 压测

[`proxy-benchmark`](proxy-benchmark/) 用一个令牌桶控制所有连接的总发送速率。下面的命令用 4 个 I/O 线程和总共 50 个连接，在 1,000 万个键中随机读取，目标为每秒 100 万条 GET。将 `--server` 换成代理地址即可测量代理路径。性能测试使用 Release 构建。

```bash
cmake -S . -B build-release -DCMAKE_BUILD_TYPE=Release -DREDIS_PROXY_USE_JEMALLOC=OFF
cmake --build build-release --target proxy-benchmark -j
./build-release/proxy-benchmark --server 127.0.0.1:7777 --cmd 'GET __rand__int__' \
  --rand_int_count 10000000 --rand_int_length 16 --qps 1000000 \
  --threads 4 --clients 50 --timeout-ms 1000 --seconds 30
```

必填项为 `--server IPv4:port`、`--cmd TEMPLATE` 和所有线程合计的 `--qps`（命令数/秒），选项同时支持 `--flag value` 和 `--flag=value` 写法。默认 1 个线程、50 条连接。客户端在全部 `--clients` 条 TCP 连接就绪后打印表头并开始计时。旧的 `--command` 选项已合并到 `--cmd`（传入 `--command` 会给出迁移提示并退出）。

`--cmd` 可压测任意 RESP2 命令（如 `PING`、`GET`、`SET`、`HGET`、`HSET`、`HMSET`、`HGETALL`、`SADD`、`SISMEMBER` 等），模板中每次出现的 `__rand__int__`（支持内联范围 `__rand__int:COUNT__` 或 `__rand__int:START:COUNT__`）和 `__rand_str__`（支持 `__rand_str:LEN__`，亦兼容 `__rand__str__`）都会在每条请求上独立替换，由 `--rand_int_count`（默认 10000）、`--rand_int_length`（默认 16）和 `--rand_str_length`（默认 16）控制。回复端以 O(1) 内存流式消费任意合法 RESP2 回复（含大数组与嵌套数组），任意非错误 RESP2 回复计成功，`-ERR`/`-WRONGTYPE` 等 `-` 错误回复计入 `reply_errors`。

```bash
# HMSET 多字段写入
./build-release/proxy-benchmark --server=127.0.0.1:7777 \
  --cmd='HMSET __rand__int__ __rand__int__ __rand_str__ __rand__int__ __rand_str__' \
  --rand_int_count=10000 --rand_int_length=16 --rand_str_length=16 \
  --qps=100000 --threads=2 --clients=50 --seconds=10

# HGETALL 读取（可内嵌前缀或范围）
./build-release/proxy-benchmark --server=127.0.0.1:7777 \
  --cmd='HGETALL h:__rand__int:100000__' --rand_int_length=16 \
  --qps=3000000 --threads=2 --clients=100 --seconds=10
```

`--pipeline-len` 默认为 **1**。工作线程选一条空闲连接发送一条命令，这条连接收到完整回复后可再次发送。显式指定 **`--pipeline-len 64`** 时，每条空闲连接一次可发最多 64 条命令，实际批量还受当前令牌数限制。每条回复单独计时，整批回复收齐后该连接才可接下一批。其他空闲连接可继续发送。旧命令中的 `--max-inflight` 会触发迁移提示，删除它即可按默认深度运行。

对于 `__rand__int__`，编号从 0（或内联 `START`）开始，能用 `--rand_int_length` 位十进制表示的编号左侧补零（例如 16 字节的编号 0 为 `0000000000000000`），更大范围自动切换同宽二进制编码。对于无占位符模板（如 `--cmd PING`），所有请求零拷贝复用同一预编码帧。

| 每秒输出 | 含义 |
| --- | --- |
| `sec`、`target_qps` | 从开始计时到窗口结束的秒数，以及配置的总速率。最后一个窗口按实际时长折算 QPS。 |
| `sent_qps`、`total_qps` | 本窗口写完的命令数/秒，以及成功和失败的终结数/秒。一次完整写入以本机 TCP 发送缓冲区接受整帧为准。 |
| `fail_qps`、`dropped_qps` | 前者是已开始写出后失败的请求；后者是因容量、连接可用性或令牌过期而未开始写出的份额。 |
| `inflight` | 截至窗口末已开始写出、尚未完成或失败的请求数，包含部分写出的命令。 |
| `avg_ms`、`p50_ms`、`p99_ms`、`p999_ms`、`max_ms` | 本窗口内终结的**所有已开始请求**的耗时，从首字节写出算到完整回包或判定失败。p999 即 99.9%；分位数按合并后的直方图估算，精度为 1 µs 或 1% 中较大者。无样本显示 `-`。 |

每条统计行换行后立即刷新标准输出，管道也能逐行读取。到达结束条件或收到 Ctrl+C 后，程序等待在途请求收到回复或超时，再输出并刷新 `summary`。

每条连接按 FIFO 匹配请求与 RESP2 回复。Redis 返回错误或可完整解析但不符合所测命令的回复时，只将当前请求计入 `reply_errors`。最老请求超时、协议出错或连接断开时，工具关闭连接，已到期项计入 `timeouts`，同连接上尚未到期的在途项计入 `disconnected`。重连后继续发送新请求。

所有工作线程共享一个令牌桶，桶容量为 5 ms 的目标请求量（向上取整，至少一条）。连接空闲时，所属线程按本批能发送的命令数领取额度。可用 `summary` 核对 `planned = success + failed + dropped` 和 `failed = timeouts + disconnected + reply_errors`。可在独占测试实例上用 `INFO commandstats` 的执行次数增量核对服务端实收。
