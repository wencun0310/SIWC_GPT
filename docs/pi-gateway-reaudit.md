# Pi → SIWC Gateway → GPT-6.3 Astra 复审（2026-12-14）

**优先保住长会话的账号和推理连续性，不要先改缓存键、拉长 TTL 或加大重试。** 本机 Responses 样本的输入 token 加权缓存读取率为 **97.87%**，但少数换号和前缀变化对应了大部分可疑的重复输入。缓存重新命中不代表此前被移除的推理重新生效。

这是一个固定时间窗的审计，不是运行状态页。只读检查线上服务、缓存目录及既有用量；新请求仅限健康和能力查询。回归使用本机假上游，未发起额外线上推理、修改账号、部署或重启。下文只保留聚合数据，不含账号标识、原始会话、运行日志或私有地址。

## 1. 运行版和工作区不是同一版

Pi 1.10.0、Node 24.11.1；目标为 `gxy-gpt/gpt-6.3-astra`、`openai-responses`。本次会话为 `max`。本机个人默认值开启 WS 和 Fast，路由默认 `auto`。这不等于所有历史请求都使用了 WS 或拿到了优先档。

| SHA-256 前 12 位 | 采样时服务端 / 本机已安装副本 | 11:07 UTC 隔离测试的工作区快照 |
|---|---|---|
| `siwc_gateway.py` | `60df8291c8ec` | `356ab172b0f0` |
| `siwc_ws.py` | `21f015a80484` | `12b4ff17de9f` |
| `pi/siwc-astra/index.ts` | `8deeecc46417` | `f4e859cc3d9e` |
| `pi/siwc-astra/transport.mjs` | `4a8daedea864` | `5b25d3b330ec` |

- 采样时 `/health`、鉴权后的 `/v1/capabilities` 均为 200。两类账号均有独立 Astra 目录，并非借用；`route_selection`、`compact`、`single_attempt`、`websocket_delta` 是**网关**能力。能力接口只读缓存，不是推理授权检查。
- 采样版的 `available()` 只看账号状态和冷却。Codex 已有窗口与模型级用量快照，却未用于选型。WS `record()` 对明确限流通常只冷却 60 秒，且忽略 `codex.rate_limits`；已安装扩展发出的 `siwc_ws_busy` 在 Pi 重试分类器里不是可重试错误。观察到部分窗口已满的账号仍满足旧选型条件。
- 工作区新增 `quota_until()`、`limit_delay()`、WS 额度事件处理、明确首帧拒绝时预留下一账号、旧连接提交前失效时重新建连。它们有针对性，**不应再重复开发**。这不解决跨组织重放问题。快照中的 `transport.mjs` 还会把旧网关没有 `retryable` 的首帧 429 视为可重试；旧端可能已把不同终止原因归并。建议只对明确的 `retryable:true` 授权重试，缺失值保守停止。即使允许重试，带账号私有资源的任务也不应静默换号。
- 隔离回归：采样版 Python 64、Node 20 项通过；变更后快照 Python 71、Node 23 项通过。真实 Pi CLI + 回环 HTTP、WS 场景通过，新快照还覆盖 Pi 的三次重试预算、工具只执行一次、增量恢复，以及 `response.created` 后限流不重发。这验证了客户端与模拟上游的行为，不验证生产限额、速度、计费或识别质量。

## 2. 命中和失缓存分别怎么算

时间统一为 UTC。取 2026-12-12 00:00 至 12-14 10:56（不含结束时刻），本机顶层 Pi 会话中目标 provider/model 的成功助手消息，`stop` 或 `toolUse` 且有正输入。按响应 ID 去重；排除错误、中止、独立摘要、没有有效用量的消息。历史 Chat 与 Responses 分开统计，不包含未落盘流量。统计截点固定，避免正在进行的审计改变分母。

| Pi 样本 | 成功轮数 | 读到缓存的轮数 | 读取 / 总输入 token | 加权读取率 |
|---|---:|---:|---:|---:|
| Responses，29 个会话 | 1,879 | 1,844 | 294,262,753 / 300,675,319 | **97.87%** |
| 其中 12-14，14 个会话 | 773 | 753 | 152,863,329 / 156,005,365 | **97.99%** |
| 其中本项目 12-14，3 个有成功响应的会话 | 70 | 65 | 3,566,386 / 3,944,614 | **90.41%** |
| 旧 Chat，4 个会话，非受控对照 | 698 | 532 | 66,003,712 / 89,755,389 | 73.54% |

Pi Responses 将上游 `input_tokens` 拆成 `input + cacheRead + cacheWrite`。这里用 `ΣcacheRead / Σ三者之和`，不是各轮百分比的平均，也不是 `cacheRead / input`。上游未给缓存计数时，Pi 的历史归一化可能记为 0；`cacheWrite=0` 不能证明服务端从未写缓存。Pi 页脚 `CH` 是最近一轮，`R/W` 是累计量，`/astra-ws status` 只累计该传输实例中有有效计数的 WS 成功响应。三者分母不同。WS Δ 是少上传内容，不是按增量 token 计费。

同一会话文件内，排除该会话第一条成功记录后，距上一条成功响应不超过 60 秒的 1,774 轮加权读取率为 98.36%；超过 5 分钟的 37 轮为 80.81%。后者样本很少，混有换号、改写历史等因素，不能据此断定 TTL 为 5 分钟。

### 大额损失集中在哪里

在上述 Responses 序列上调用 Pi 1.10.0 自带 `dist/core/cache-stats.js:collectCacheMisses`。对相邻轮次用 `min(上次总输入, 本次总输入) - 本次 cacheRead` 估计未复用量；遵循 Pi 的缓存活动、1,024 token 噪声线和压缩/分支重置规则。它估的是潜在重复输入，非实际可节省账单；用户真正新增的内容不应全算 miss。

| 本轮首次出现此前未见的被移除推理项（按原因和条目 ID 去重） | 有新增移除的轮次 | 其中显著 miss | 估计未复用 token | 占估计总量 |
|---|---:|---:|---:|---:|
| `organization_mismatch` | 10 | 9 | 1,999,724 | **69.89%** |
| `prefix_mismatch` | 7 | 4 | 506,532 | **17.70%** |
| 本轮没有新增移除 | — | 10 | 355,179 | 12.41% |
| 合计 | — | 23 | 2,861,435 | 100% |

- `input_transformations` 会反复报告同一项。253 轮出现过组织不匹配，324 轮出现过前缀不匹配；不是 577 次独立换号或改写。两类诊断出现过的 577 轮合计仍有 **97.24%** 的读取率。12-14 截点前没有观察到新增 `prefix_mismatch`，不应把早期问题全归到现版扩展。
- 仅对 12-14 以完成时间在 ±1.1 秒内、两侧互为唯一候选的流式记录做关联。726 对相邻请求均可匹配，其中 6 对网关账号变化，5 对同时出现显著 miss 和新增组织不匹配，合计约占当天估计未复用量的 **84.5%**。没有端到端请求 ID，时间匹配是旁证，不是逐条因果证明。更早时段存在时钟偏差，不作同样推断。
- 本项目一段长任务中，前一轮缓存读取为 137,216 / 137,469。其间出现两次 WS 限流，下一成功轮改用另一账号、全量发送，读取 **0 / 131,184**，同时报告移除 40 条跨组织推理。再下一轮已恢复到 **131,712 / 133,365**，同批移除仍在。这次落空约占项目当日估计未复用量的 **94%**。不能从这些字段推导回答质量损失的精确幅度。

## 3. 分通道证据

网关没有把 `cached_tokens` 记录成按通道的长期指标。不能把本机 97.87% 写成整个网关或每种认证的命中率。

| 链路 | 能确认的事实 | 不能推出的结论 |
|---|---|---|
| Codex HTTP/SSE | 采样窗口内网关 Astra Responses 流式 HTTP 记录均为 Codex。12-14 WS 部署前，同日 Pi 的 695 个成功 Responses 样本加权 98.16%。 | 不是与 WS 同负载的速度对比，也不是账号级保证。 |
| Codex WS | 从该次部署至统计截点有 70 个 `response.completed`，其中 65 个增量；另有 8 个限流错误终态，集中在两个账号。双向唯一匹配到的 60 个增量成功样本中 59 个读到缓存，加权 93.89%。 | 早期一次 429 不等于 Codex 不支持 WS。65/70 是完成请求中的增量占比，不是缓存率。 |
| SIWC WS | 同窗口有 6 个完成终态，其中 2 个增量。[既有生产合成对照](websocket.md)的两次增量分别读取 1,664 / 1,695 和 1,664 / 1,714，合计 97.62%。 | 不是 6 轮都验证了 usage，也不是日常 SIWC 长任务的命中率。 |
| SIWC HTTP | [既有小样本](websocket.md)重复前缀多次读 0。12-12 00:00–08:00 的 Astra Chat 网关记录仅见 SIWC，同窗 Pi 旧 Chat 样本为 9.34%（209 轮，1 个会话）；09:00–17:00 仅见 Codex，同窗为 96.02%（471 轮）。 | 旧版、不同请求结构、账号和时段，有时钟差；只说明值得复测。没有足够近期 SIWC Responses/SSE 样本，不支持“SIWC 永远没缓存”或“全价”这种断言。 |

**路由的三个不同概念：** Pi 发 `prompt_cache_key` 和 `session-id`；`SessionRoutes` 用会话键摘要做本进程内的账号绑定；上游 `session_id` 按账号生成，非每个 Pi 会话一个（2026-12-19 起 Codex 与 SIWC 均发送）。显式 `/astra-route` 只限定类型，不锁具体账号；两个 Codex 账号也可能属于不同组织。重启、失效、冷却和强制切路由都可能改变绑定。不要为缓存改 `store:false`。

**协议差异（已回环复现）：** `handle_responses()` 保留 JSON 缓存字段；`handle_chat()` 用原请求做本地路由，却没有把 `prompt_cache_key`、`prompt_cache_options`、`prompt_cache_retention` 放进新建的上游请求。这是 Chat 兼容缺口，不能解释当前 Pi Responses 的全部 miss。上游 HTTP URL 和头由网关重建，`?beta=true` 与任意客户端 `OpenAI-Beta` 不会原样上送；WS 也只有固定的握手选项。若接入需要 beta 协商的功能，须按功能白名单实现，不能把此前 Persistent 的 400 直接归因于此。

## 4. 原生能力与接入程度

两路缓存目录都声明 5 个普通推理档（low 至 max）、ultra、persistent、并行工具、原图、音频、verbosity、搜索、推理强度更新、Fast、部分实验工具。目录另有 `tool_mode=code_mode_only`、`multi_agent_version=v2` 等客户端提示，不等于对应接口已开放。网关列出 13 项，本机该 provider 配置 11 项；目录额外两项不应仅因可见就加入普通模型选择器。WS 和 Astra 命令只针对 6.3 Astra。

| 能力 | 现状 | 值得做的下一步 |
|---|---|---|
| 常规推理、工具、加密推理 | 已走 Responses；默认 `max`、`summary:auto`、`reasoning.encrypted_content`。`minimal` 映射 low，不是独立档。 | 保持。区分回放了密文与上游实际接受了密文。 |
| 中途切 effort、追加指令/工具 | Pi 已有 `supportsMidConvoEffort`、`supportsMidConvoSystemMessages`、`supportsAdditionalTools`、`supportsToolSearch`，当前未开。扩展的 developer/strict 不是这些能力。 | 当前直接更改顶层 effort、Fast、verbosity 或工具会使 WS 重新发全量，未必造成缓存清零。优先测单代理 `configuration_update`。离线见 Pi 开启后顶层固定 `medium`，另附 `effort:max` 更新项；若上游忽略会悄悄降档。先验证生效、工具续轮和缓存，再按通道启用。不要与 Persistent 混测。 |
| 原生缓存诊断、断点及预热 | 默认隐式缓存；未接 `prompt_cache_diagnostics` 展示。模型没声明 Pi `promptCache` 寿命，价格为零，未观察到此 provider 的 `cache_warm` 记录。 | 小范围试 `prompt_cache_options.comparison_response_id`，只用同一身份的上一响应。当前每轮改这个字段会改变两端 WS 配置摘要、打断增量；先用隔离 HTTP 测。不要盲开 explicit、长 TTL 或周期发请求。 |
| 长上下文与压缩 | 目录常规 272k、最大 872k；Pi 配 872k / 128k 输出上限。316 个成功输入超过 272k，峰值 483,472，未证实 872k 极限。`/astra-compact` 注入阈值、回放额外项；网关另有 `/responses/compact`。 | Pi `/compact` 仍是独立摘要，不是原生压缩。补压缩前后任务一致性、实际出站字节、Pi 上下文估计、断线恢复和避免双重压缩的验证。不能直接丢掉原历史。 |
| Fast | 已请求 `priority`；[早期两路 HTTP 抽检](astra-audit.md)都回 `default`。没有足够 WS 实际档位数据。 | 新会话默认先关闭；要比较就同通道、同负载，记录请求/回报档位、首 token 与完成时间。不要在长会话中来回开关。 |
| Persistent、Goal | 已有 `clock` + deadline 请求、事件回放和校验；早期双路均 400。`/goal`、`/persistent agent` 是本地有界续跑，非后台常驻。 | 保留实验开关。分离字段、路由与身份，看到真正的 `reasoning_deadline` 并完成一次工具续接才升级结论。 |
| Ultra / 多代理 / 异步 | `/ultra` 只是 Pi subagent 委派提示。没有原生多代理协商、子任务事件分发、异步问答和客户端结果回传。Pi `codemode` 不等于上游托管运行时。 | 先把本地委派数量、预算、取消做成硬约束。原生多代理需单独验证 beta、并发工具归属与审批，不要只发 `effort:ultra`。 |
| 严格输出、图像、音频、视频 | 早期严格 JSON 样例两路通过，不等于严格函数调用；Pi 默认只声明文本和图片。原图与 verbosity 曾获两路 200；音频 Codex 200、SIWC 400；视频只引用已有服务端文件 ID。 | 用合成可评分任务验证内容。若视频是常用需求，优先研究客户端 `video_read` 分段读取；文件上传、容器、向量库先做账号绑定与生命周期。 |
| 其他托管工具 | 已能声明 web、image、code、files，部分输出仅内存回放；没有足够生产执行证据。原生文献检索、Computer Use、程序化工具、WS 多路复用/原生 steering、后台查询取消均非当前完整路径。 | 按需求单项验证返回事件、真实产物、引用与跨轮恢复。不要以 HTTP 200 或本地同名工具作为成功标准。 |

## 5. 建议实施顺序与验收

1. **先保证连续性。** 核验新额度选型及拒绝分类。增加“保持账号/允许迁移”的显式策略：普通文本可按策略恢复；长任务、加密推理、文件和容器遇身份变化时优先等待或提示，绝不跨身份复用 `previous_response_id`。保留健康绑定；重启恢复只需要有时限的匿名映射，不保存前缀、令牌或推理密文。明确拒绝、开始后失败、未知断线分别测试。避免 HTTP、WS、SDK、Agent 叠加重试；HTTP 的超时和网络错误也要检查是否可能已被执行。
2. **补统一统计。** SSE 与 WS 终态都统计模型、认证类型、全量/增量、是否换号及原因、真实档位、输入与缓存读取、缺失计数、首次推理移除、完成/截断/失败、TTFT。用短期匿名关联 ID；不记提示、原始头、账号标识和密文。Pi 端用 `provider_stream_event` 补 SSE，按成功响应去重，失败发送和成功响应分开。验收：两端同窗同口径可核对，不再靠时间猜测。Pi 已开启 `notices.reasoningDrops`，可另开 `notices.cacheMisses`，但其空闲提示不是上游真实 TTL。
3. **补安全的验证工具。** 现有 `tools/siwc_cache_probe.py` 会批量切换其他账号，且恢复不等同恢复全部原状态，勿在生产直接使用。`tools/siwc_native_probe.py` 的单次模式不固定多轮账号，也不覆盖 WS。先做隔离环境，必要时经授权再测：同一身份、稳定工具和前缀、独立随机组，分别走两种认证 × HTTP 全量 / WS 全量 / WS 增量。只改尾部，校验前文标记、缓存计数、档位与移除原因。遇到限流或换号停止该组。
4. **再做协议增量。** 先测中途 effort、原生缓存诊断，再测压缩、动态工具与媒体。对 Chat 缓存字段做按通道兼容；模型目录从逐账号同步刷新改为后台合并刷新，保留最近有效值并显示新鲜度。不要把目录 TTL 当作提示缓存 TTL。

代码入口：[网关](../siwc_gateway.py) · [WS](../siwc_ws.py) · [Pi 入口](../pi/siwc-astra/index.ts) · [传输](../pi/siwc-astra/transport.mjs) · [回放及转换](../pi/siwc-astra/protocol.mjs)。

协议参考（公开 API，不是订阅权益证明）：[保持前缀](https://developers.openai.com/api/docs/guides/keep-prefix-unchanged) · [缓存诊断](https://developers.openai.com/api/docs/guides/prompt-caching/diagnostics) · [WS](https://developers.openai.com/api/docs/guides/websocket-mode) · [压缩](https://developers.openai.com/api/docs/guides/compaction) · [Persistent](https://developers.openai.com/api/docs/guides/persistent-reasoning) · [多代理](https://developers.openai.com/api/docs/guides/responses-multi-agent) · [视频](https://developers.openai.com/api/docs/guides/tools-video-understanding)。

Pi 安装包 Responses 适配器选定文件的静态分析证据：`ev_0c8848b4386f5b0176e80b86f773f7478af6227d3690713c4a32033e711b4e5a`（仅分析选定 JS 和映射，语义覆盖不完整；运行结论另据回环测试和用量数据）。
