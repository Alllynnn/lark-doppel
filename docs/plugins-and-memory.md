# 可插拔记忆引擎（`MemoryProvider`）与外部渠道规范（`ChannelAdapter`）

为了保持主仓库轻量、跨平台且合规可控，`lark-doppel` 将**记忆引擎**与**外部 IM 渠道**彻底解耦为两套标准可插拔接口（均仅依赖 Python 3.10+ 标准库，严格 Fail-Open）。

---

## 一、统一记忆接口：`MemoryProvider`

`scripts/memory_provider.py` 抽象了 `search()` / `retain()` / `health_check()` 三个核心方法，并在 `router_state.py pull`（L1 记忆预注入）和 `fast_l0_responder.py`（L0 `查记忆` 与 Fast-LLM Q&A）中自动生效。

### 四种开箱即用模式（`config.json -> memory.mode`）

| 模式 | 说明 | 适用场景 |
| --- | --- | --- |
| `none` | 完全关闭外部记忆查询（零 I/O） | 极简部署、纯实时路由 |
| `local-wiki`（默认兼容） | 本地 `ai-memory` CLI FTS5（~85ms）+ 可选 `MEMORY.md` 兜底检索 | 本机文档/决策/踩坑沉淀，零云端依赖 |
| `semantic` | 对接 Hindsight 兼容 HTTP REST API（`/v1/default/banks/{bank_id}/memories/recall`） | 跨时间、跨会话长期语义召回 |
| `hybrid` | **并发执行** `local-wiki` + `semantic`，通过 Reciprocal Rank Fusion（RRF）融合排序，单边故障互不影响 | 本地精确文档 + 长期语义记忆双引擎协同 |
| `custom` | 通过 `module.path:ClassName` 动态加载自定义 `MemoryProvider` 子类 | 对接 Mem0 / Zep / 自建向量库 |

### 配置示例

```json
{
  "memory": {
    "mode": "hybrid",
    "local_wiki": {
      "bin": "ai-memory",
      "data_dir": "~/.ai-memory/data",
      "memory_md_file": "~/.config/feishu-ai-avatar/MEMORY.md",
      "timeout_secs": 1.5,
      "include_memory_md_fallback": true
    },
    "semantic": {
      "provider": "hindsight",
      "base_url": "http://127.0.0.1:8888",
      "bank_id": "personal",
      "api_token_env": "HINDSIGHT_API_TOKEN",
      "budget": "low",
      "max_tokens": 1024,
      "timeout_secs": 2.5
    },
    "hybrid": {
      "local_weight": 1.0,
      "semantic_weight": 1.0,
      "rrf_k": 30
    }
  }
}
```

> **安全与健壮性**：鉴权 Token 仅通过环境变量 / `.env`（如 `HINDSIGHT_API_TOKEN`）读取，严禁明文写入仓库；任何后端超时、未安装或网络不可达时均自动降级返回空列表，绝不阻塞消息路由。

### 诊断命令

```bash
python3 scripts/memory_provider.py health
python3 scripts/memory_provider.py search "发布流程" --limit 5
```

---

## 二、标准渠道接入规范：`ChannelAdapter`

`scripts/channel_adapter.py` 定义了统一的消息渠道契约：
- **飞书（`feishu`）为内置一等公民**（原生支持话题、表情回复、Schema 2.0 交互卡片、三道 `live_chat_guard`）。
- **外部 IM 渠道（如独立开源的微信插件仓、Telegram、Slack、钉钉等）以完全解耦的外部插件方式挂载**，主仓库不包含任何第三方 IM 逆向协议、平台私有二进制或 OS 绑定代码。

### 两种外部接入方式

#### 1. `jsonl_queue` 标准文件队列桥（推荐，零代码接入）

任意外部渠道守护进程只需：
1. 将归一化事件追加写入 `<state_dir>/inbox-queue.jsonl`（每行一条事件 JSON，包含单调递增整数 `id`、`chat_id`、`chat_name`、`message_type`、`message_id`、`user_id`、`sender_nickname`、`is_self`、`content`、`auto_reply_allowed` 等标准字段）；
2. （可选）将 AI 自身发出的消息指纹写入 `<state_dir>/ai_sent.jsonl`，并提供只读 SQLite 表供 `recent_chat_context` 与 `live_chat_guard` 查询；
3. 在 `config.json -> channels.external[]` 中声明 1 段配置（默认 `enabled: false`）：

```json
{
  "channels": {
    "builtin": ["feishu"],
    "external": [
      {
        "name": "wechat",
        "enabled": true,
        "kind": "jsonl_queue",
        "merge_into_lane": "main_inbox",
        "state_dir": "~/.config/wechat-inbox-daemon",
        "queue_file": "inbox-queue.jsonl",
        "cursor_file": "processed_cursor.json",
        "ai_sent_file": "ai_sent.jsonl",
        "context_db_file": "",
        "context_table": "inbox_events",
        "reply_identity": "wechat",
        "default_auto_reply_allowed": false,
        "reply_cmd_template": "wx send \"{chat_id}\" \"<reply>\"",
        "reply_quote_cmd_template": "wx reply \"{chat_id}\" \"{msg_id}\" \"<reply>\"",
        "media_cmd_template": "wx fetch-file --message-id \"{msg_id}\" --chat \"{chat_id}\" --out-dir /tmp/wx-media"
      }
    ]
  }
}
```

启用后：
- `router_state.py pull --lane main_inbox` 会自动合流外部渠道未处理事件、注入 `recent_chat_context` / `owner_live_chat` / `memory_hints` / `reply_cmd_hint` / `auto_reply_allowed` / `reply_confirmation_required`（外部渠道默认 `default_auto_reply_allowed: false`，需先经主人确认后再执行 `reply_cmd_hint`），并在输出 JSON 的 `external_channels` 中返回各渠道游标；
- 混合批次使用 `router_state.py ack --lane main_inbox --last-id <id> --channel-cursor wechat=<wid>`。其中 `<id>` 是已处理的飞书消息编号，`<wid>` 取自本批 `external_channels.wechat.max_event_id`。每个已处理的外部渠道都要单独传入 `--channel-cursor`。只传 `--last-id` 时，旧客户端仅在单一外部渠道、无重叠拉取的情况下兼容自动确认。检查 `remaining_events`，处理后再确认相应编号。

#### 2. `python_plugin` 自定义 Python 适配器

实现 `channel_adapter.ChannelAdapter` 子类后，在 `channels.external[]` 中配置 `"kind": "python_plugin"` 与 `"entrypoint": "my_pkg.adapter:MyAdapter"` 即可加载。

### 诊断命令

```bash
python3 scripts/channel_adapter.py list
python3 scripts/channel_adapter.py health
```
