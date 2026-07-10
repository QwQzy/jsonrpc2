# jsonrpc2

[English](#english) | [中文](#中文)

一个 **100% 兼容 [JSON-RPC 2.0](https://www.jsonrpc.org/specification) 协议**的 Go 库，提供类似标准库 `net/rpc` 的开发体验。

A Go library that implements **JSON-RPC 2.0** with 100% spec compliance, offering an ergonomic API similar to the standard library's `net/rpc`.

---

## 中文

### 为什么写这个库？

Go 标准库自带 `net/rpc` 和 `net/rpc/jsonrpc`，但后者只是把 gob 换成了 JSON，**并没有实现真正的 JSON-RPC 2.0 协议**。它和 2.0 规范之间存在多处出入：

- 不支持 **Notification**（没有 `id` 字段的通知请求）
- 不支持 **Batch**（数组形式的批量请求）
- 不支持 **命名参数**（`params` 为对象）
- `id` 只能是数字，不支持字符串或 null
- 错误对象格式不符合规范

`jsonrpc2` 从零实现，严格贴合规范每一条细节。

### 特性

- ✅ 完整实现 JSON-RPC 2.0 规范
- ✅ 支持 Notification（服务端不回、客户端有独立 API）
- ✅ 支持 Batch（自动并发处理、id 匹配）
- ✅ 支持命名参数（对象）和位置参数（数组）
- ✅ 正确区分 `id` 缺失、`id: null`、`id: 0` 三种情况
- ✅ 成功响应的 `result: null` 不会被 `omitempty` 吞掉
- ✅ 五个标准错误码 + `-32000 ~ -32099` 服务端保留区间
- ✅ `context.Context` 贯穿服务端和客户端
- ✅ Handler panic 自动恢复并返回 `-32603`
- ✅ 客户端断连自动唤醒所有 pending 调用
- ✅ 反射式服务注册，接口贴近 `net/rpc`
- ✅ 通过 `-race` 并发测试

### 安装

```bash
go get github.com/qwqzy/jsonrpc2
```

### 快速开始

#### 服务端

```go
package main

import (
    "context"
    "net"

    "github.com/qwqzy/jsonrpc2"
)

type Arith struct{}

type AddArgs struct{ A, B int }

func (Arith) Add(ctx context.Context, args *AddArgs, reply *int) error {
    *reply = args.A + args.B
    return nil
}

func main() {
    srv := jsonrpc2.NewServer()
    srv.Register(Arith{})

    ln, _ := net.Listen("tcp", ":9000")
    srv.Accept(ln)
}
```

#### 客户端

```go
package main

import (
    "context"
    "fmt"

    "github.com/qwqzy/jsonrpc2"
)

func main() {
    client, _ := jsonrpc2.Dial("tcp", "127.0.0.1:9000")
    defer client.Close()

    var reply int

    // 位置参数
    client.Call(context.Background(), "Arith.Add", []int{1, 2}, &reply)
    fmt.Println(reply) // 3

    // 命名参数
    client.Call(context.Background(), "Arith.Add",
        map[string]int{"A": 10, "B": 20}, &reply)
    fmt.Println(reply) // 30
}
```

#### 通知（Notification）

通知没有 `id` 字段，服务端处理完后**不返回**任何响应。

```go
client.Notify(context.Background(), "Log.Say", []string{"hello"})
```

#### 批量请求（Batch）

```go
batch := client.NewBatch()

var r1, r2 int
batch.Call("Arith.Add", []int{1, 2}, &r1)
batch.Notify("Log.Say", []string{"hi"})
batch.Call("Arith.Add", []int{3, 4}, &r2)

batch.Do(context.Background())
// r1 = 3, r2 = 7
```

#### 业务错误

Handler 返回 `*jsonrpc2.Error` 可以透传自定义错误码（`-32000 ~ -32099` 是规范预留给用户的区间）：

```go
func (Arith) Div(ctx context.Context, args *AddArgs, reply *int) error {
    if args.B == 0 {
        return jsonrpc2.NewError(-32001, "division by zero", nil)
    }
    *reply = args.A / args.B
    return nil
}
```

客户端拿到的 `error` 可以直接类型断言：

```go
if err := client.Call(ctx, "Arith.Div", ..., &reply); err != nil {
    if jerr, ok := err.(*jsonrpc2.Error); ok {
        fmt.Println(jerr.Code, jerr.Message)
    }
}
```

### 方法签名规则

被注册的方法必须满足以下签名：

```go
func (r *Receiver) MethodName(
    ctx context.Context,
    args *ArgsType,   // 或 args ArgsType
    reply *ReplyType,
) error
```

- receiver 和方法必须导出
- 第一个参数必须是 `context.Context`
- 第二个参数是请求参数（结构体或指针）
- 第三个参数是响应结果的指针
- 返回值必须是 `error`
- 不满足签名的方法会被**静默跳过**

方法在客户端调用时用 `"ReceiverName.MethodName"` 格式。

### 参数解码规则

| `params` 类型 | `args` 类型 | 行为 |
|--------------|------------|------|
| object `{}`  | struct     | 按字段名解码 |
| array `[]`   | struct     | 按字段声明顺序位置解码 |
| array `[]`   | slice / 基础类型 | 直接 JSON 反序列化 |
| 无           | 任意       | 保持零值 |

### 传输（Transports）

从 v0.2 开始，本库提供三种开箱即用的传输：

| 传输 | 场景 | 分帧 |
|------|------|------|
| **TCP** | 后端服务、微服务 RPC | `json.Decoder` 流式（无边界，靠 JSON 语法本身） |
| **stdio** | 子进程 IPC（LSP/MCP 风格） | `Content-Length` 头（LSP 事实标准） |
| **HTTP** | 浏览器 / curl / 跨语言调用 | 一发一收，用户 mount 到自己的路由 |

其中 TCP 和 stdio 复用同一套 `*Server` / `*Client` API（因为都是长连接流），HTTP 有一套单独的 `HTTPClient`（一发一收，无 pending map）。

#### stdio（作为子进程被父进程 spawn）

服务端：

```go
srv := jsonrpc2.NewServer()
srv.Register(Arith{})
srv.ServeStdio() // 绑定 os.Stdin / os.Stdout,用 Content-Length 分帧
```

父进程调用子进程：

```go
client, cmd, err := jsonrpc2.DialStdio("./child-service", "--flag")
defer client.Close()
defer cmd.Wait()

var reply int
client.Call(context.Background(), "Arith.Add", []int{1, 2}, &reply)
```

#### HTTP

服务端返回 `http.Handler`，用户可以 mount 到 `http.ServeMux`、gin、echo 或其他任意 HTTP 路由：

```go
srv := jsonrpc2.NewServer()
srv.Register(Arith{})

http.Handle("/rpc", srv.HTTPHandler())
http.ListenAndServe(":8080", nil)
```

客户端：

```go
client := jsonrpc2.NewHTTPClient("http://127.0.0.1:8080/rpc")

var reply int
client.Call(context.Background(), "Arith.Add", []int{1, 2}, &reply)

// Batch 也支持,一次 POST 一个 JSON 数组
batch := client.NewBatch()
batch.Call("Arith.Add", []int{1, 2}, &reply)
batch.Notify("Log.Say", []string{"hi"})
batch.Do(context.Background())
```

HTTP 传输的行为：

- 只接受 `POST`，其他方法返回 `405 Method Not Allowed`
- `Content-Type` 必须是 `application/json`，否则返回 `415`
- Notification（或全通知的 batch）返回 `204 No Content`
- 其他情况返回 `200` + JSON body
- **HTTP 不支持双向通信 / 服务端主动推送**，如果需要请用 TCP 或 stdio

### 中间件（Middleware）

从 v0.3 开始，服务端支持中间件链——请求级别的拦截器，可以在 handler 前后运行代码、观察/修改请求响应，或者短路返回自定义响应。

**核心类型：**

```go
type Handler func(ctx context.Context, req *Request) (*Response, error)
type Middleware func(next Handler) Handler
```

**注册**（先注册的在外层，遵循 Express/Gin 惯例）：

```go
srv := jsonrpc2.NewServer()
srv.Use(jsonrpc2.Recover())           // 内置：捕获 middleware panic
srv.Use(jsonrpc2.Logger(os.Stdout))   // 内置：每个请求打一行 log
srv.Use(myAuthMiddleware())           // 自定义
srv.Register(Arith{})
```

调用顺序（A、B、C 按 Use 顺序注册）：

```
A:before → B:before → C:before → handler → C:after → B:after → A:after
```

**自定义 middleware 示例：**

```go
func timingMiddleware() jsonrpc2.Middleware {
    return func(next jsonrpc2.Handler) jsonrpc2.Handler {
        return func(ctx context.Context, req *jsonrpc2.Request) (*jsonrpc2.Response, error) {
            start := time.Now()
            resp, err := next(ctx, req)
            fmt.Printf("%s took %s\n", req.Method, time.Since(start))
            return resp, err
        }
    }
}
```

**能力清单：**

- 在 handler 前后执行代码
- 通过不调用 `next` 短路返回（比如认证失败时直接返回错误）
- 修改请求（例如重写 `req.Params`）
- 观察或包装响应
- 捕获下游 panic（`Recover()` 就是这么做的）

**Notification 也会流过 middleware**（虽然最终不产生响应），方便统一日志/监控。

**内置 helper：**

| Helper | 作用 |
|--------|------|
| `Recover()` | 捕获 middleware 里的 panic，转成 `-32603 Internal error`。**注意**：handler 自身的 panic 已经由 registry 层捕获，这个 helper 是保护额外的 middleware 表面。 |
| `Logger(w io.Writer)` | 每请求一行日志：`<method> <duration> [notification\|id=<id>] [err=<error>]`。传 `nil` 会自动用 `io.Discard`。 |

其他常见需求（Timeout / Retry / Auth / Rate limit）**不做**内置——每种都有多种写法，用户自己 3 行代码就能实现。文档里有例子就够。

### 项目结构

```
jsonrpc2/
├── protocol.go              // Request / Response / ID / Error 类型和序列化
├── errors.go                // 标准错误码常量
├── codec.go                 // StreamCodec（TCP、通用流）+ ContentLengthCodec（stdio、LSP 风格）
├── registry.go              // 服务注册和反射方法查找
├── server.go                // 服务端 dispatch 循环、Batch、Notification、HTTPHandler、ServeStdio
├── client.go                // 客户端多路复用、Batch、Notification、HTTPClient、DialStdio
├── middleware.go            // Handler / Middleware 类型 + Recover / Logger
├── conformance_test.go      // 协议一致性测试
├── transport_test.go        // HTTP + stdio 传输测试
└── middleware_test.go       // 中间件测试
```

### 关于协议合规的细节

这些是 `net/rpc/jsonrpc` 没有正确处理、本库特别保证的边界情况：

- 请求缺少 `id` 字段 → Notification，服务端**不回**响应
- 请求 `id: null` → **不是** Notification，是一个 id 为 null 的普通请求
- 请求 `id: 0` → 合法请求，不会被误认为通知
- 空 batch `[]` → 返回单个 `-32600` 响应（不是数组）
- 全是通知的 batch → 服务端**不返回任何内容**
- 成功响应必须有 `result` 字段，即使值是 `null`
- 错误响应**不能**包含 `result` 字段
- 解析失败时错误响应 `id: null`

### 版本历史

- **v0.1** – 完整 JSON-RPC 2.0 协议实现 + TCP 传输
- **v0.2** – HTTP 传输（`http.Handler` + `HTTPClient`）+ stdio 传输（Content-Length 分帧，兼容 LSP/MCP 风格）
- **v0.3** – 服务端中间件（`Handler` / `Middleware` / `Recover` / `Logger`）

**当前版本特性完整、API 稳定。** 后续版本仅会修 bug、修文档、跟进 Go 新版本。

### 许可

MIT

---

## English

### Why this library?

Go's standard library ships with `net/rpc` and `net/rpc/jsonrpc`, but the latter is really just `net/rpc` with a JSON codec swapped in — **it does not actually implement JSON-RPC 2.0**. It diverges from the spec in several ways:

- No support for **Notifications** (requests without an `id` field)
- No support for **Batch** (array-form requests)
- No support for **named parameters** (`params` as an object)
- `id` can only be a number, not a string or null
- The error object format is non-conforming

`jsonrpc2` is written from scratch, sticking rigorously to every corner of the spec.

### Features

- ✅ Full JSON-RPC 2.0 spec compliance
- ✅ Notifications (server sends no reply, client has a dedicated API)
- ✅ Batch requests (dispatched concurrently, matched by id)
- ✅ Named parameters (object) and positional parameters (array)
- ✅ Correctly distinguishes absent `id`, `id: null`, and `id: 0`
- ✅ `result: null` on success is not swallowed by `omitempty`
- ✅ Five standard error codes plus the `-32000 ~ -32099` reserved server range
- ✅ `context.Context` threaded through server and client
- ✅ Handler panics are recovered and returned as `-32603`
- ✅ Client disconnect wakes all pending calls
- ✅ Reflection-based service registration, API modeled after `net/rpc`
- ✅ Passes concurrent tests under `-race`

### Install

```bash
go get github.com/qwqzy/jsonrpc2
```

### Quick Start

#### Server

```go
package main

import (
    "context"
    "net"

    "github.com/qwqzy/jsonrpc2"
)

type Arith struct{}

type AddArgs struct{ A, B int }

func (Arith) Add(ctx context.Context, args *AddArgs, reply *int) error {
    *reply = args.A + args.B
    return nil
}

func main() {
    srv := jsonrpc2.NewServer()
    srv.Register(Arith{})

    ln, _ := net.Listen("tcp", ":9000")
    srv.Accept(ln)
}
```

#### Client

```go
package main

import (
    "context"
    "fmt"

    "github.com/qwqzy/jsonrpc2"
)

func main() {
    client, _ := jsonrpc2.Dial("tcp", "127.0.0.1:9000")
    defer client.Close()

    var reply int

    // Positional params
    client.Call(context.Background(), "Arith.Add", []int{1, 2}, &reply)
    fmt.Println(reply) // 3

    // Named params
    client.Call(context.Background(), "Arith.Add",
        map[string]int{"A": 10, "B": 20}, &reply)
    fmt.Println(reply) // 30
}
```

#### Notification

Notifications have no `id` field, and the server sends **no** response.

```go
client.Notify(context.Background(), "Log.Say", []string{"hello"})
```

#### Batch

```go
batch := client.NewBatch()

var r1, r2 int
batch.Call("Arith.Add", []int{1, 2}, &r1)
batch.Notify("Log.Say", []string{"hi"})
batch.Call("Arith.Add", []int{3, 4}, &r2)

batch.Do(context.Background())
// r1 = 3, r2 = 7
```

#### Application Errors

Return `*jsonrpc2.Error` from a handler to propagate a custom error code
(`-32000 ~ -32099` is reserved by the spec for application use):

```go
func (Arith) Div(ctx context.Context, args *AddArgs, reply *int) error {
    if args.B == 0 {
        return jsonrpc2.NewError(-32001, "division by zero", nil)
    }
    *reply = args.A / args.B
    return nil
}
```

The client receives an `error` that can be type-asserted:

```go
if err := client.Call(ctx, "Arith.Div", ..., &reply); err != nil {
    if jerr, ok := err.(*jsonrpc2.Error); ok {
        fmt.Println(jerr.Code, jerr.Message)
    }
}
```

### Method Signature Rules

Registered methods must match this signature:

```go
func (r *Receiver) MethodName(
    ctx context.Context,
    args *ArgsType,   // or args ArgsType
    reply *ReplyType,
) error
```

- Receiver and method must be exported
- First parameter must be `context.Context`
- Second parameter is the request argument (struct or pointer)
- Third parameter is a pointer to the response value
- Return type must be `error`
- Methods that don't match are **silently skipped**

Clients call methods as `"ReceiverName.MethodName"`.

### Parameter Decoding

| `params` shape | `args` type | Behavior |
|----------------|-------------|----------|
| object `{}`    | struct      | Decoded by field name |
| array `[]`     | struct      | Decoded positionally by field declaration order |
| array `[]`     | slice / primitive | Direct JSON unmarshal |
| absent         | any         | Left as zero value |

### Transports

Starting with v0.2, three out-of-the-box transports are provided:

| Transport | Use case | Framing |
|-----------|----------|---------|
| **TCP** | Backend services, microservice RPC | `json.Decoder` streaming (no delimiter, relies on JSON syntax) |
| **stdio** | Subprocess IPC (LSP/MCP-style) | `Content-Length` header (LSP de-facto standard) |
| **HTTP** | Browser / curl / cross-language callers | Request/response, mount into your own router |

TCP and stdio share the same `*Server` / `*Client` API (both are long-lived streams). HTTP has its own `HTTPClient` (one-shot request/response, no pending map).

#### stdio (child process spawned by a parent)

Server:

```go
srv := jsonrpc2.NewServer()
srv.Register(Arith{})
srv.ServeStdio() // binds os.Stdin / os.Stdout with Content-Length framing
```

Parent invoking the child:

```go
client, cmd, err := jsonrpc2.DialStdio("./child-service", "--flag")
defer client.Close()
defer cmd.Wait()

var reply int
client.Call(context.Background(), "Arith.Add", []int{1, 2}, &reply)
```

#### HTTP

The server returns an `http.Handler` that you can mount onto `http.ServeMux`, gin, echo, or any other HTTP router:

```go
srv := jsonrpc2.NewServer()
srv.Register(Arith{})

http.Handle("/rpc", srv.HTTPHandler())
http.ListenAndServe(":8080", nil)
```

Client:

```go
client := jsonrpc2.NewHTTPClient("http://127.0.0.1:8080/rpc")

var reply int
client.Call(context.Background(), "Arith.Add", []int{1, 2}, &reply)

// Batch is supported: one POST with a JSON array.
batch := client.NewBatch()
batch.Call("Arith.Add", []int{1, 2}, &reply)
batch.Notify("Log.Say", []string{"hi"})
batch.Do(context.Background())
```

HTTP transport semantics:

- Only `POST` is accepted; other methods return `405 Method Not Allowed`
- `Content-Type` must be `application/json`, otherwise `415`
- A Notification (or an all-Notification batch) returns `204 No Content`
- Anything else returns `200` with a JSON body
- **HTTP does not support bidirectional / server-initiated messages** — use TCP or stdio if you need them

### Middleware

Starting with v0.3, the server supports a middleware chain — request-level interceptors that can run code before/after handlers, observe or modify requests and responses, or short-circuit with a custom response.

**Core types:**

```go
type Handler func(ctx context.Context, req *Request) (*Response, error)
type Middleware func(next Handler) Handler
```

**Registration** (first-registered runs outermost, matching Express/Gin):

```go
srv := jsonrpc2.NewServer()
srv.Use(jsonrpc2.Recover())           // built-in: catch middleware panics
srv.Use(jsonrpc2.Logger(os.Stdout))   // built-in: one log line per request
srv.Use(myAuthMiddleware())           // custom
srv.Register(Arith{})
```

Execution order (A, B, C registered in that order):

```
A:before → B:before → C:before → handler → C:after → B:after → A:after
```

**Custom middleware example:**

```go
func timingMiddleware() jsonrpc2.Middleware {
    return func(next jsonrpc2.Handler) jsonrpc2.Handler {
        return func(ctx context.Context, req *jsonrpc2.Request) (*jsonrpc2.Response, error) {
            start := time.Now()
            resp, err := next(ctx, req)
            fmt.Printf("%s took %s\n", req.Method, time.Since(start))
            return resp, err
        }
    }
}
```

**Capabilities:**

- Run code before and after the handler
- Short-circuit by not calling `next` (e.g. reject on auth failure)
- Modify the request (e.g. rewrite `req.Params`)
- Observe or wrap the response
- Recover from downstream panics (that's what `Recover()` does)

**Notifications also flow through middleware** (even though no response is emitted), which is useful for unified logging/metrics.

**Built-in helpers:**

| Helper | Purpose |
|--------|---------|
| `Recover()` | Catches panics inside middleware and translates them to `-32603 Internal error`. **Note**: handler-body panics are already recovered by the registry layer; this helper protects the additional surface introduced by middlewares. |
| `Logger(w io.Writer)` | One line per request: `<method> <duration> [notification\|id=<id>] [err=<error>]`. Passing `nil` silently uses `io.Discard`. |

Other common concerns (Timeout / Retry / Auth / Rate limit) are **not** shipped as built-ins — each has multiple sensible shapes and users can write them in a few lines. Documentation examples are enough.

### Project Layout

```
jsonrpc2/
├── protocol.go              // Request / Response / ID / Error types and JSON encoding
├── errors.go                // Standard error code constants
├── codec.go                 // StreamCodec (TCP, generic streams) + ContentLengthCodec (stdio, LSP-style)
├── registry.go              // Service registration and reflection-based method lookup
├── server.go                // Server dispatch loop, Batch, Notification, HTTPHandler, ServeStdio
├── client.go                // Client multiplexing, Batch, Notification, HTTPClient, DialStdio
├── middleware.go            // Handler / Middleware types + Recover / Logger
├── conformance_test.go      // Protocol conformance tests
├── transport_test.go        // HTTP + stdio transport tests
└── middleware_test.go       // Middleware tests
```

### Spec Compliance Details

These are the edge cases that `net/rpc/jsonrpc` gets wrong and that this library
guarantees:

- Missing `id` field → Notification, server sends **no** reply
- `id: null` → **not** a Notification, it's a regular request with a null id
- `id: 0` → a valid request, not mistaken for a notification
- Empty batch `[]` → returns a single `-32600` response (not an array)
- Batch of all notifications → server returns **nothing at all**
- Successful responses must include `result` even when it's `null`
- Error responses must **not** include `result`
- Parse-failure responses use `id: null`

### Version History

- **v0.1** – Full JSON-RPC 2.0 protocol implementation + TCP transport
- **v0.2** – HTTP transport (`http.Handler` + `HTTPClient`) + stdio transport (Content-Length framing, LSP/MCP-compatible)
- **v0.3** – Server middleware (`Handler` / `Middleware` / `Recover` / `Logger`)

**The library is feature-complete and API-stable.** Future releases will only fix bugs, improve docs, and track Go language updates.

### License

MIT
