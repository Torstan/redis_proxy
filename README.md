# redis_proxy

`redis_proxy` 是一个用 C++17 编写的 RESP2 代理。它监听 IPv4 TCP 端口，把白名单内的 Redis 命令及流水线（pipeline）请求转发到同一个 Redis 实例，并按客户端的请求顺序返回结果。

代理使用明文 TCP。后端 Redis 需要允许代理连接后直接执行命令。客户端应使用 RESP2，并关闭发送 `AUTH`、`HELLO`、`SELECT` 或 `CLIENT` 等启动命令的选项。

## 构建

需要 Git、CMake 3.16 或更高版本，以及支持 C++17 的编译工具链。本地示例需要 `redis-server` 和 `redis-cli`。

在仓库根目录执行以下命令。子模块使用 SSH 地址，首次拉取需要能通过 SSH 访问对应的 GitHub 仓库。

```bash
git submodule update --init --recursive
cmake -S . -B build -DREDIS_PROXY_USE_JEMALLOC=OFF
cmake --build build -j
```

| CMake 选项 | 默认值 | 用途 |
| --- | --- | --- |
| `REDIS_PROXY_USE_JEMALLOC` | `ON` | 编译并链接仓库中的 jemalloc。构建脚本使用 `make` 和 `nproc`，缺少 `configure` 时还需要 Autoconf。上面的快速构建示例关闭了此选项。 |
| `REDIS_PROXY_BUILD_TESTS` | `ON` | 构建测试程序。 |
| `REDIS_PROXY_BUILD_BENCH` | `ON` | 构建压测工具 `proxy_bench`。 |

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

构建后，在仓库根目录运行测试。集成测试会自行启动临时 Redis 和代理。若 `PATH` 中没有 `redis-server`，集成测试会跳过。

```bash
(cd build && ctest --output-on-failure)
```

保持本地示例中的 Redis 和代理运行，分别测量直连和代理路径的 `PING` 吞吐量。两次测试使用相同的客户端数、流水线深度和运行时间，工具以 JSON 输出每秒请求数（QPS）。

```bash
./build/proxy_bench --port 6380 --clients 16 --pipeline 16 --seconds 10 --command PING
./build/proxy_bench --port 6379 --clients 16 --pipeline 16 --seconds 10 --command PING
```
