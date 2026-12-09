# LightMcpServer

LightMcpServer 是一个基于 Spring Boot 4.2、Spring AI 2.1 和 JDK 17 的 MCP Streamable HTTP 代理。它通过 Spring AI MCP WebFlux Starter 的路由扩展点接入请求，按入口路径选定上游 MCP Server。JSON-RPC 消息、会话、工具和资源均由上游处理。

代理转发 `POST`、`GET` 和 `DELETE`，保留原始请求体、查询串、上游状态码以及 MCP 会话、协议版本、认证和断线续传等端到端 HTTP 头。JSON 与 SSE 都以流式方式转发。连接级 HTTP 头由两侧分别处理。客户端使用代理 URL 作为 MCP 地址，协议版本和能力由客户端与上游协商。

## 打包

构建机需有 JDK 17、Maven 3.6.3 或更新版本，以及 Bash 和 tar。Windows 可在 Git Bash 或 Cygwin 中运行打包脚本。首次构建需要下载 Maven 依赖。

```bash
java -version
mvn -version
bash scripts/package.sh
```

打包脚本生成 `target/light-mcp-server.jar` 和 `dist/light-mcp-server.tar.gz`。发布包包含应用、部署脚本、启停脚本和路由示例。

## 部署和启停

目标机需有 Linux、Java 17、Bash、GNU tar/coreutils 和 `flock`。用服务运行账号执行以下命令，示例将应用安装到该账号的目录下。

```bash
tar -xzf light-mcp-server.tar.gz scripts/deploy.sh
install_dir="$HOME/light-mcp-server"
bash scripts/deploy.sh light-mcp-server.tar.gz "$install_dir"
```

第一次部署会创建 `config/routes.properties`。将示例地址替换为实际的 MCP Streamable HTTP 上游，每行是一条路由。

```properties
/mcp = http://127.0.0.1:9000/mcp
/search/mcp = https://upstream.example.com/api/mcp
```

入口路径精确匹配，`/mcp` 与 `/mcp/` 是不同路径。上游使用固定的绝对 HTTP(S) URL。上游 URL 自带查询参数时，客户端请求的查询串追加在其后。服务在启动时加载路由，修改后通过启停脚本重启。

可以在安装目录下的 `config/server.env` 持久配置环境变量，脚本会以 Bash 语法读取并导出其中的变量。以下示例可按实际安装环境调整。

```bash
MCP_LISTEN_HOST=127.0.0.1
MCP_LISTEN_PORT=8080
# JAVA_HOME=/opt/jdk-17
```

| 环境变量 | 默认值 | 用途 |
| --- | --- | --- |
| `JAVA_HOME` | 使用 `PATH` 中的 `java` | 指定 Java 17 安装目录 |
| `MCP_LISTEN_HOST` | `127.0.0.1` | 监听地址 |
| `MCP_LISTEN_PORT` | `8080` | 监听端口 |
| `MCP_ROUTES_FILE` | `<安装目录>/config/routes.properties` | UTF-8 路由配置文件。直接执行 JAR 时需设置 |
| `MCP_CONNECT_TIMEOUT_MS` | `5000` | 上游连接超时，单位毫秒 |
| `MCP_HEADER_TIMEOUT_MS` | `30000` | 等待上游响应头的时间，单位毫秒。建立后的 SSE 流可以持续传输 |
| `MCP_MAX_CONCURRENT_REQUESTS` | `64` | 同时转发的请求上限，SSE 流在结束前占用名额 |
| `MCP_ALLOWED_ORIGINS` | 空 | 接受的 `Origin` 值，以逗号分隔并按完整值匹配。无 `Origin` 的客户端可连接 |

```bash
"$install_dir/current/scripts/start.sh"
tail -f "$install_dir/logs/server.log"
"$install_dir/current/scripts/stop.sh"
```

升级时运行部署脚本以切换 `current`，然后执行停止和启动。部署保留配置、日志及旧版本，已启动的进程会继续使用其启动时的版本，直到重启。

服务默认在本机回环地址监听。对其他机器开放时，可通过带 TLS 的反向代理提供入口，认证由入口或上游 MCP 服务执行。直接访问代理时，客户端的 `Authorization` 会转发给上游。反向代理应关闭 SSE 响应缓冲。

## 验证

假设上游支持 MCP `2025-11-25`，可通过以下命令检查初始化响应。支持会话的上游会在响应头中返回 `Mcp-Session-Id`，客户端在后续请求中携带该值。

```bash
curl -i -N http://127.0.0.1:8080/mcp \
  -H 'Content-Type: application/json' \
  -H 'Accept: application/json, text/event-stream' \
  -d '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"smoke-test","version":"1.0"}}}'
```

入口未匹配时返回 `404`，方法未支持时返回 `405`，`Origin` 校验失败时返回 `403`，并发达到上限时返回 `503`，上游连接或协议错误返回 `502`，等待上游响应头超时返回 `504`。上游实际返回的错误状态及响应体会继续转发。应用日志记录路由、请求方法、状态和耗时，便于区分代理错误与上游响应。

参考 [Spring AI MCP Server Starter](https://docs.spring.io/spring-ai/reference/api/mcp/mcp-server-boot-starter-docs.html) 和 [MCP Streamable HTTP](https://modelcontextprotocol.io/specification/2026-07-28/basic/transports/streamable-http)。
