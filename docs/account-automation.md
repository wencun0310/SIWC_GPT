# 批量接账号自动化与上游提示词缓存结论

## 批量添加账号（SIWC / Codex）

工具：`tools/siwc_add_accounts.py`。每账号流程：`GET /login/new?type=…` 取 PKCE 授权链接 →
全新浏览器上下文登录（邮箱 → 密码 → 验证码 → 授权同意）→ 抓 `1455` 回调 URL →
`POST /login/submit` 换 token 入池。

账号文件（放仓库外：服务器 `~/siwc-automation/*.txt` 权限 600；本机
`C:\Users\yyp\.siwc-gateway\`）：每行 `email----密码----TOTP密钥[----邮箱取码URL]`。

- TOTP 用密钥本地按 RFC 6238 计算（与 2fa.fun 同算法，不需要开网站）；提交前避开 30s 窗口末尾。
- 第 4 段是 getcode 类取码 API：轮询直到 `code` 非空（`status:"waiting"` 表示邮件未到）。
  页面提示"验证码已发邮箱"或 TOTP 被拒时自动改走邮箱码。
- **设备数上限**：auth.openai.com 按浏览器设备标识限制可登录账号数；每账号一个全新
  context（独立 cookie/存储）即可绕过，实测连续 10 账号无触发。Docker 只用于补浏览器
  运行依赖（服务器无 sudo、缺系统库），**不是**绕限制手段——同机 Docker 出口 IP 不变。
- 运行环境：官方 Playwright 镜像 `--network host`；镜像自带浏览器但**不带 pip 包**，
  挂载宿主机 python3.10 的 site-packages 并设 `PYTHONPATH=/pylibs`；网关凭证目录挂
  `/data:ro` 供脚本读 `api_key`。

```sh
ssh gxy
docker run --rm --network host \
  -v ~/.local/lib/python3.10/site-packages:/pylibs:ro \
  -v ~/siwc-automation:/work -v ~/siwc-gateway:/data:ro \
  -e HOME=/tmp -e PYTHONPATH=/pylibs --user 1000:1000 \
  mcr.microsoft.com/playwright/python:v1.66.0-jammy \
  python3 /work/siwc_add_accounts.py --accounts /work/accounts.txt [--type codex]
```

`--only 邮箱片段` 单跑、`--attempts` 重试次数、失败截图在 `~/siwc-automation/shots/`。

改脚本时别重踩的坑（均已修复）：

- `/login/new` 是 **GET** `?type=`，不是 POST。
- 1455 默认无监听，Chrome 错误页 `chrome-error://chromewebdata/` 会吞掉回调 URL；
  脚本在 1455 起临时接收服务，并监听 request 事件双保险。
- 回调页的 `favicon.ico` 也请求 1455，会覆盖真回调；只接受含 `code=` 且 `state=` 的 URL。
- SIWC 回调 host 是 `127.0.0.1:1455`，Codex 是 `localhost:1455`；`login_submit` 只解析 query。

## 上游提示词缓存结论（实测）

| 通道 | body `prompt_cache_key` | `session_id` 请求头 | 结论 |
| --- | --- | --- | --- |
| SIWC（api.openai.com/v1，订阅共享） | 0 写入 | 同 session 第二次 `cached_tokens=1612`（1,615 前缀，99.8%） | 有缓存，**只认 session_id 头** |
| Codex（chatgpt.com/backend-api/codex） | 0 写入 | 同 session 第二次 `cached_tokens=4096`（4k 前缀） | 有缓存，**只认 session_id 头** |

- 两通道 `store:true` 均被 400 拒绝（"Store must be set to false"）；网关强制
  `store:false` 是上游要求，不是缓存失效原因。
- 前缀需 ≥1024 tokens 才够缓存门槛；测量时用 ≥2k 前缀避免贴线误判。
- **网关修复**：`upstream_headers()` 给 codex 和 siwc 账号都加稳定 `session_id`
  （`uuid5(NAMESPACE_URL, "siwc-gateway:" + 账号id)`，重启不变），使跨请求相同前缀命中。
  2026-12-19 直连 A/B（同账号同 1,615 token 前缀）：无头 3 次全 0；固定头第 2 次
  `cached_tokens=1612`；换头第 1 次 0、第 2 次 1612。离线测试：
  `test_headers_carry_stable_session_id_for_prompt_cache`。
- 额度含义：缓存命中的 token 仍计入 `input_tokens`，不要把它当成免费额度；具体计费口径以上游账单为准。
  [会话路由](../README.md#pi-与会话路由)在网关本地用 `prompt_cache_key` 等标识绑定账号，
  与上游缓存使用的 `session_id` 头相互独立。新会话优先 Codex，已回退 SIWC 的会话不主动切回。
  跨组织换号时，上游可能在 `input_transformations` 中以 `organization_mismatch` 移除加密推理项，
  即使新旧账号都是 Codex 或都是 SIWC。请求仍可能成功；不要把 HTTP 200 当作推理已被保留的证据。

复测工具：

- `tools/siwc_cache_probe.py`：网关层测量；用 `/accounts/toggle` 临时隔离目标账号
  （finally 恢复原状态），responses/chat 各连发两次同前缀，打印 usage 原文。
- 上游直连 A/B（store / session_id 变量）：服务器 `~/siwc-automation/store_ab_probe.py`
  （仓库外一次性诊断脚本），参数 `账号id [model] [前缀重复次数]`。

## 会话失效自动修复（relogin）

- 触发：续期收到 401 且正文含 `session has ended` / `please log in again`（上游撤销会话）
  → 账号标记 `relogin`（选型跳过）→ 事件 `relogin_queued` → 后台 worker 自动修复。
- worker 流程：按 email 在 `SIWC_RELOGIN_FILES`（默认
  `~/siwc-automation/accounts.txt:~/siwc-automation/codex_accounts.txt`）找凭证 →
  docker 跑 `siwc_add_accounts.py --print-callback` 拿回调 →
  `login_submit(callback, replace_id=账号id)` **原地换 token**（保留 id、计数、额度）→
  事件 `relogin_ok`。失败指数退避 300s→3600s 重试（`relogin_retry`）；
  找不到凭证记 `relogin_nosecrets` 每小时重试。
- 手动：管理页“重新登录”按钮或 `POST /accounts/relogin {"id"}`（强制入队）。
  worker 不可用时的手动兜底：移除旧条目 → 脚本 `--only 邮箱` 重登 → 强制续期验证。
- **审计留存**：`STATE["events"]` 环形 200 条持久化在 credentials.json，同步写
  gateway.log，管理页“事件”面板展示最近 20 条。
- 临时凭证文件 `.relogin-<uuid>.txt`（0600）用完即删。
- 环境变量：`SIWC_RELOGIN_FILES`、`SIWC_RELOGIN_WORKDIR`（默认 `~/siwc-automation`，
  需含脚本）、`SIWC_RELOGIN_IMAGE`（默认 playwright python:v1.66.0-jammy）。

## Codex 额度与档案信息

- `GET chatgpt.com/backend-api/wham/usage`：`rate_limit.primary_window`（5h）/
  `secondary_window`（7d）的 `used_percent`、`reset_at`、`limit_window_seconds`；
  `limit_reached`/`allowed`；`plan_type`；`credits.balance`；`model_usage` 逐模型可用性。
- `GET chatgpt.com/backend-api/me`：name、country、region、created、phone_number
  （页面脱敏显示）。
- `probe_quota()` 存原始 sources + 结构化 `summary`；后台每 `SIWC_QUOTA_INTERVAL`
  （默认 600s）自动探测 codex 账号；页面“刷新额度”手动触发。
- 页面展示：5h/7d 已用% · 5h 重置时间 · 地区/注册/脱敏手机 · credits 余额 ·
  不可用模型。SIWC 上游仍不提供额度；缓存需依赖网关发送的稳定 `session_id` 头（见上表）。
