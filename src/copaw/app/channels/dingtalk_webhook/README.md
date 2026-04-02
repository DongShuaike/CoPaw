# DingTalk Webhook 渠道（`dingtalk_webhook`）

本目录实现 CoPaw 的 **钉钉企业内部机器人 HTTP 回调** 接入方式：钉钉向你的服务 **POST** 入站消息，CoPaw 通过 **sessionWebhook**（带 HMAC 签名）回发回复。无需 `dingtalk_stream` SDK，也无需维护与钉钉之间的长连接。

---

## 与内置 `dingtalk` 渠道的区别

| 维度 | `dingtalk`（Stream） | `dingtalk_webhook`（本实现） |
|------|----------------------|------------------------------|
| 接入 | `DingTalkStreamClient` WebSocket 长连接 | 钉钉 **HTTP 回调** 推送到你的 URL |
| 凭证 | `client_id` + `client_secret` | `secret_key`（加签密钥 / 出站 token） |
| 依赖 | `dingtalk_stream` | `aiohttp` + FastAPI 路由 |
| 回复 | Stream `reply_text` + sessionWebhook 等 | 仅通过 **sessionWebhook**（及可选 `access_token` 兜底） |
| 典型场景 | 开放平台应用、Stream 模式 | 企业内部机器人 **HTTP 接收消息** 模式 |

两个渠道的 `channel` 标识不同，可在不同智能体中分别启用，但**不要**对同一会话同时启用两套钉钉接入，以免重复处理。

---

## 架构

```text
┌─────────────────────────────────────────────────────────────────┐
│                        CoPaw 进程                                  │
│  ┌──────────────┐    set_shared_app(app)     ┌─────────────────┐ │
│  │   _app.py    │ ─────────────────────────► │  _shared_app.py │ │
│  └──────────────┘                             │  (全局 app 引用)  │ │
│                                               └────────┬────────┘ │
│                                                        │          │
│  DingTalkWebhookChannel.start()                      │          │
│         │                                              │          │
│         ▼                                              ▼          │
│  add_api_route(webhook_path, POST) ◄────────── get_shared_app()   │
│         │                                                         │
│         ▼                                                         │
│  ┌──────────────────┐      _enqueue(native)    ┌──────────────┐ │
│  │ FastAPI POST     │ ────────────────────────► │ ChannelManager│ │
│  │ /api/.../message │                             │ UnifiedQueue  │ │
│  └──────────────────┘                             └──────┬───────┘ │
│         │ 立即返回 {errcode:0}                           │          │
│         │                                                ▼          │
│         │                                        BaseChannel        │
│         │                                        _consume_one_request│
│         │                                                │          │
│         │                                                ▼          │
│         │                                        Agent (stream)     │
│         │                                                │          │
│         │                                                ▼          │
│         │                              send_content_parts / send    │
│         │                                                │          │
│         └────────────────────────────────────────────────┘          │
│                              POST sessionWebhook + HMAC              │
└─────────────────────────────────────────────────────────────────────┘
                                        │
                                        ▼
                               ┌────────────────┐
                               │ 钉钉会话 Webhook │
                               └────────────────┘
```

---

## 数据传递链路

1. **入站（钉钉 → CoPaw）**  
   - 钉钉将用户消息 **POST** 到配置的 `webhook_path`（默认 `/api/dingtalk-webhook/message`）。  
   - 请求头需携带 **`token`**：与你在钉钉侧配置的出站 token 一致；服务端用 `secret_key.startswith(token)` 校验（与常见 openclaw 钉钉 bot 插件行为对齐）。  
   - `DingTalkWebhookChannel._handle_request` 解析 JSON，得到 `msgtype`、`text` / `richText` / `picture` / `file` 等，组装为 **native dict**：`channel_id`、`sender_id`、`content_parts`、`meta`（含 `conversation_id`、`session_webhook`、`session_webhook_expired_time` 等）。  
   - 调用 **`_enqueue(native)`** 进入 `ChannelManager` 的统一队列；HTTP 响应 **立即** 返回 `{"errcode": 0}`，不等待模型推理。

2. **队列与智能体**  
   - `UnifiedQueueManager` 按会话消费，`merge_native_items`（如需要）合并后 `_consume_one_request`。  
   - `build_agent_request_from_native` 转为 `AgentRequest`；`_before_consume_process` 将 **sessionWebhook** 持久化到 `dingtalk_webhook_session_webhooks.json`（便于重启后 cron / 主动投递仍能找到 webhook）。

3. **出站（CoPaw → 钉钉）**  
   - 模型输出经 `send_message_content` → `send_content_parts` → `send`。  
   - 优先使用 **当前消息或 meta 中的 sessionWebhook URL**，在 URL 上追加 `timestamp`、`sign`（HMAC-SHA256：`timestamp + "\n" + secret_key`）。  
   - 正文为 `markdown` 或 `text`（由 `message_type` 决定）；群聊可附带 `@` 信息（若入站 body 提供 `atUsers` 等）。  
   - 若 sessionWebhook 不可用且配置了 **`access_token`**，可降级调用 `https://oapi.dingtalk.com/robot/send`（主动推送场景）。

---

## 优势

- **无 Stream SDK**：部署简单，依赖面小。  
- **符合 HTTP 回调模式**：与钉钉「企业内部机器人 → HTTP 接收消息」文档一致，公网可达 URL + 正确路径即可。  
- **快速 ACK**：先应答钉钉再异步跑智能体，降低钉钉侧超时与重试压力。  
- **与 CoPaw 统一管线一致**：仍走 `BaseChannel`、队列、`AgentRequest`，可复用 `dm_policy` / `group_policy` / `allow_from` / `require_mention` 等基类能力。  
- **会话 webhook 落盘**：定时任务、心跳等可通过 `dingtalk_webhook:sw:<session_id>` 找到历史 webhook（在有效期内）。

---

## 本目录与其它相关文件

| 路径 | 含义 |
|------|------|
| `dingtalk_webhook/__init__.py` | 导出 `DingTalkWebhookChannel`。 |
| `dingtalk_webhook/constants.py` | 默认 webhook 路径、session 后缀长度、类型映射、webhook 过期安全边距等常量。 |
| `dingtalk_webhook/channel.py` | 渠道主实现：路由注册、鉴权、解析、入队、HMAC 签名、sessionWebhook / access_token 发送、`send_content_parts` 等。 |
| `dingtalk_webhook/README.md` | 本文档。 |
| `channels/_shared_app.py` | 保存全局 `FastAPI` 实例，`DingTalkWebhookChannel.start()` 通过其 `add_api_route` 注册 POST。 |
| `app/_app.py` | 创建 `app` 后调用 `set_shared_app(app)`。 |
| `config/config.py` | `DingTalkWebhookConfig`、`ChannelConfig.dingtalk_webhook`。 |
| `channels/registry.py` | 注册内置渠道键 `dingtalk_webhook`。 |
| `channels/schema.py` | `BUILTIN_CHANNEL_TYPES` 包含 `dingtalk_webhook`。 |
| `routers/config.py` | 控制台/配置 API 中该渠道的 schema 映射。 |
| `cli/channels_cmd.py` | `copaw channels add dingtalk_webhook` 交互式向导。 |
| `dingtalk/content_utils.py` | 复用 `short_session_id_from_conversation_id`（session_id 与 Stream 渠道策略一致）。 |
| `dingtalk/markdown.py` | 复用 `normalize_dingtalk_markdown` 优化钉钉 Markdown 展示。 |

持久化文件（按工作区或全局配置目录）：**`dingtalk_webhook_session_webhooks.json`**。

---

## 用法

### 1. 在 `agent.json`（或工作区配置）中启用

```json
"channels": {
  "dingtalk_webhook": {
    "enabled": true,
    "secret_key": "SECxxxxxxxx 或你在钉钉配置的出站 token",
    "webhook_path": "/api/dingtalk-webhook/message",
    "message_type": "markdown",
    "bot_prefix": "",
    "access_token": "",
    "dm_policy": "open",
    "group_policy": "open",
    "allow_from": [],
    "deny_message": "",
    "require_mention": false
  }
}
```

- **`secret_key`**：与钉钉机器人安全设置中的密钥 / 出站 token 一致；同时用于 **校验入站 `token` 头** 与 **出站 HMAC 签名**。  
- **`webhook_path`**：须以 **`/api/`** 开头，否则可能被控制台 SPA 兜底路由吞掉。  
- **`access_token`**：可选；用于 `oapi.dingtalk.com/robot/send` 主动发消息（无 sessionWebhook 时兜底）。  
- 其它字段继承 `BaseChannelConfig`（`enabled`、`bot_prefix`、访问控制等）。

### 2. CLI 配置

```bash
copaw channels add dingtalk_webhook
```

按提示填写 `secret_key`、`webhook_path`、`message_type` 等。

### 3. 钉钉开放平台侧

- 创建 / 配置 **企业内部机器人**，消息接收方式选择 **HTTP 模式**（或等价「回调到自建服务」能力，以钉钉当前控制台为准）。  
- **回调 URL**：`https://<你的域名或公网 IP><webhook_path>`，例如：  
  `https://copaw.example.com/api/dingtalk-webhook/message`  
- 将 **出站 Token** 配入钉钉，并在 CoPaw 的 **`secret_key`** 中使用同一值；钉钉 POST 时会在 **`token`** 请求头中携带该值。

### 4. 网络与安全

- 入站地址必须对钉钉服务器 **可达**（HTTPS 推荐）。  
- 若置于反向代理后，需保留 **`token`** 头转发到上游。  
- 私钥、token 仅保存在配置与工作区文件中，勿提交到公开仓库。

### 5. 主动投递 / Cron

- 用户与机器人对话后，webhook 会写入 `dingtalk_webhook_session_webhooks.json`。  
- `to_handle` 形式：**`dingtalk_webhook:sw:<session_id>`**，其中 `session_id` 为 `conversation_id` 的短后缀（与 `dingtalk` 渠道相同算法），便于与现有 cron / 分发逻辑对齐。

---

## 参考

- 思路与 OpenClaw 生态中「Webhook + sessionWebhook」类插件（例如本仓库 `thirdparty/openclaw-channel-dingtalk-bot`）一致，已按 CoPaw 的 `BaseChannel` 与队列模型重写。  
- 官方钉钉文档请以 **企业内部机器人 HTTP 接收消息**、**sessionWebhook 发送**、**加签** 等最新说明为准。
