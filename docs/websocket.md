# WebSocket 传输与 SIWC 缓存对照

## 使用

适用 Pi 1.10.0、Node 24.11.1、`gxy-gpt/gpt-6.3-astra` 的 `openai-responses`。装好 [Astra 扩展](astra-native.md) 后 `/reload`。网关须启用 WS，客户端可用 `/astra-ws on` 或[个人默认值](astra-native.md#个人默认值)开启。预置 `"ws": true` 时无需每次执行开启命令，首次用户请求前检查网关能力，不在启动时联网。

```text
/capabilities
/astra-route siwc
/astra-ws on
/astra-ws status
/astra-ws off
/astra-route auto
```

先在新会话单独测试，别为测速反复切换已有长会话。`/astra-route siwc` 仅用于明确测试 SIWC，并非开启 WS 的必要条件。若网关未声明 `websocket_delta:true`，Pi 不开启。`WS?` 为待使用、`WS full` 为发送全量、`WS Δ` 为增量。状态统计为本会话本次开关期间累计的 WS 请求体字节（不含握手、帧开销和响应），与对应原 JSON 请求体的估算对照；未将 SSE 回退计入。缓存比例为成功响应中有 `cached_tokens` 及总输入计数的样本加权值。上游没有上报时不冒充 0%。统计字节数不是计费 token，连接复用也不保证命中 Prompt Cache。

`/astra-reset`、切换模型、切分支、重载或结束会话会卸载传输并清空连接状态。回到目标模型时会重新应用个人默认值，之前的手动开关不会跨复位保留。更换路由、压缩历史会释放连接。`/astra-ws off` 随时可在任务结束后恢复 HTTP，不修改全局 Pi 配置。不要将 API 改成 `openai-codex-responses`；它要求其他身份和路径。WS 模式复用 Pi 自带的 OpenAI Responses 适配器与认证，仅替换这条会话的底层传输。

## 网关安装与回滚（取得单独部署授权后）

Python 3.10+。在现有服务目录放置同一版本的 `siwc_gateway.py`、`siwc_ws.py` 和 `requirements-ws.txt`。可使用独立虚拟环境，或为服务私有的依赖目录：

```sh
python3 -m pip install --only-binary=:all: --require-hashes --no-deps --target ./ws-deps -r requirements-ws.txt
PYTHONPATH="$PWD/ws-deps" SIWC_WEBSOCKET=1 python3 -B -m unittest -q
```

实际运行的服务需设置 `SIWC_WEBSOCKET=1` 与指向 `ws-deps` 的绝对 `PYTHONPATH`，不要覆盖已有依赖路径。服务器只需现有端口，不另开监听。客户端至网关使用 WSS 或受信任的加密私网；普通 `ws://` 本身不提供传输加密。反向代理需允许 HTTP/1.1 Upgrade、Authorization 和长连接；不支持 URL 密钥或网页 Origin。上游仅使用固定的 HTTPS API 地址对应的 WSS 路径，校验证书，不跟随重定向。

先备份代码、保留旧服务配置。若不启用，保持 `SIWC_WEBSOCKET=0`，原 HTTP 接口不依赖额外模块。网关回滚先关客户端 WS，移除本次启用的环境配置，恢复旧脚本并重启，检查 `/health` 和 `/v1/capabilities`。服务端升级、重启会清空进程内账号绑定；无需迁移账号数据。

## 传输边界

- 单个 socket 绑定单个会话、路由和账号；不做 `stream_id` 多路复用。一条连接最多同时处理一次 `response.create`。WS 仅支持 Astra 的无状态、非后台生成，`store:false`，不覆盖 Chat、后台任务或独立压缩端点。服务端最多 12 个 WS 连接，空闲 240 秒，最长 40 分钟，单条消息上限取网关限制与 128 MiB 的较小者（网关不限时仍为 128 MiB）。
- Pi 本地保留可重放的完整上下文。对输入前缀做 SHA-256 摘要并校验上一轮模型输出和请求选项；只有完全兼容且有新增内容时才带 `previous_response_id`。正常工具回传和用户追问均支持。配置、工具、提示、凭据、会话或路由变化时使用全量或新连接。不把跨账号的响应 ID 当成可用引用。CPU 仍需构建 Pi 的完整请求，本次优化主要针对网络传输。
- 正常时保持会话绑定和增量传输。网关选择账号、复用连接前都检查冷却和缓存的 Codex 额度。旧连接因账号状态等变化在提交前被网关明确拒绝时，客户端先新建一次 WS，发送完整上下文。新连接不可用或增量引用明确过期且尚无输出时，可回退原始 SSE 全量请求。
- WS 握手或第一次响应事件明确限流、且还有同一路由允许的其他账号时，网关为下一次请求预留新绑定，不重放请求。扩展把这次拒绝交给 Pi 的原生重试（默认最多再试 3 次，间隔 2、4、8 秒，遵守个人设置和取消）。不会另弹限流警告，也没有 SDK 额外重试。新连接首轮发送全量，不携带旧的 `previous_response_id`，成功后可再用增量；不保证跨账号保留缓存。需同时更新网关和扩展；旧网关把生成失败和首帧拒绝合并，不提供 `retryable:true` 时不会触发 Pi 重试。视频文件、向量库或代码容器等账号专属资源不走这条自动重试路径。
- 已收到 `response.created`、输出或工具事件、执行结果不明的断线、明确的 `response.failed`，或当前路由没有其他可用账号时，新网关不会建议重试。不会把请求改投显式路由以外的通道。
- 仅改动客户端 HTTP `fetch` 的传输边界，不自己重复执行工具。WS 没有跨进程恢复，也不是“更高推理档”。

## 2026-12-14 受控实测（小样本）

使用随机前缀和合成文本，不发送用户项目。重复对照经认证的已部署 HTTP 网关，指定类型、单次尝试，核对相同账号；另做只读独立上游对照及服务器隔离 WS 实例测试。下表为上游 `usage.input_tokens_details.cached_tokens`，不是根据耗时推测。相邻试验使用不同随机前缀、输入约 2,000 token，不能将组间差值当成普遍速度提升。

| 链路 | 第 1 轮 | 第 2 轮 | 第 3 轮 |
|---|---:|---:|---:|
| SIWC HTTP 重复、只改尾部 | 0 | 0 | 0 |
| Codex HTTP 重复、只改尾部 | 0 | 1,920 | 1,920 |
| SIWC HTTP 全历史续问 | 0 | 0 | 0 |
| SIWC 同一 WS、全历史续问 | 0 | 0 | 1,920 |
| SIWC 隔离网关 WS、增量续问 | 0 | 1,920 | 1,920 |

在两名 SIWC 账号的较长 HTTP 重复测试（约 3,850 token）中，分别测过有/无额外 session_id，两组第二轮均为 0；不是严格单变量归因。WS 增量三轮请求体为 9,349、360、360 字节，输入计数 2,013、2,031、2,050，两次追问均准确返回只出现在首轮的标记。证明这次 SIWC 有缓存读取和会话续接，不能推出 SIWC HTTP 永不缓存或 WS 每轮必命中。Codex 的 WS 升级握手 101 成功，但实际创建时返回 429，未验证其增量效果。未做账号切换规避限流。

2026-12-19 后续严格单变量 A/B（固定 SIWC 账号与 1,615 token 前缀，仅切换 `session_id` 头）：无头 3 次 `cached_tokens` 全 0；同头第 2 次 `1,612`（99.8%）；换头第 1 次 0、第 2 次 `1,612`。因此本机 SIWC HTTP 也吃稳定 `session_id` 头；网关已对 SIWC 同样发送按账号稳定的该头。

## 生产入口复验（2026-12-14）

已按授权部署网关侧可选模块和独立依赖；客户端仍需主动开启。认证升级握手 101，未认证 401，默认 HTTP 健康检查 200。用安装副本的传输层及 Pi 内置 Responses 适配器通过生产网关、指定 SIWC 发送合成文本（low、最多 40 输出 token）。

| 请求 | 对应 HTTP 全量请求体 | 实际 WS 请求体 | 输入 | 缓存读取 | 检查 |
|---|---:|---:|---:|---:|---|
| 首轮 | 8408 B | 8419 B | 1677 | 0 | OK |
| 增量 1 | 8711 B | 419 B | 1695 | 1664 | 前文标记正确 |
| 增量 2 | 9016 B | 419 B | 1714 | 1664 | 前文标记正确 |

后两轮合计请求体减少约 95.3%，仅说明上传量，不能外推到计费、推理质量或生成吞吐。独立全量 WS 测试也观察到缓存读取，因此不能断言只有 previous_response_id 才能命中。当时 Codex 在生产 WS 的受控小请求回 429，旧版未重放；该样本不能说明整个通道不可用。时间、授权、并发和上游策略都可能影响结果。不要为了这些数字在正在进行的长任务中切换账号类型。

## 回归

```sh
python -B -m unittest -q
node --experimental-strip-types --test pi/test/astra.test.mjs pi/test/transport.test.mjs
# PI_TEST_CLI 指向 Pi 的 dist/bundle/cli.js 文件
node pi/test/rpc-smoke.mjs
python -B test_siwc_ws.py
```

WS 单元测试未安装可选依赖时跳过；最后一条需安装依赖。集成测试使用真实 Pi CLI、临时虚拟配置、回环 WS 网关和模拟上游，验证读取工具结果、用户追问、修改设置、切换路由、缓存统计、自动/手动退出。模拟 5 轮请求均带 `service_tier=priority`，首轮自动启用 WS，随后两轮增量，修改参数和路由时各发送一次全量。另用真实 Pi 和模拟上游验证工具回传遇到连续 3 次首次拒绝后恢复、工具只执行一次、下一轮恢复增量，以及重试用尽和生成开始后拒绝时停止。所有测试均不需要生产账号。

参考：[WebSocket mode](https://developers.openai.com/api/docs/guides/websocket-mode)、[Prompt caching](https://developers.openai.com/api/docs/guides/prompt-caching)。
