# 系统架构深度拆解（Architecture）

> 本架构旨在把人从「飞书收消息 → 复制 → 贴给本地 Agent → 等结果 → 再复制回飞书」的低效搬运循环中彻底解放出来：**以飞书为统一入口，前台轻路由 15 秒分诊，后台多专职 Agent 独立代码仓并发闭环，人只在黄灯关键节点点一下“同意”。**

---

## 一、三层闭环总览

```mermaid
flowchart LR
    subgraph L1["1. 统一入口层（双引擎）"]
        FS["飞书工作群 / 私聊 / 话题 / 表情回复 / 机器人私聊"]
        LX["LarkAgentX\n(只收不回 WebSocket -> SQLite)"]
        LC["官方 lark-cli\n(Bot 卡片 / 群回复 / OpenAPI)"]
        FS --> LX
    end

    subgraph L2["2. 常驻守护 + 门控分流层（feishu_inbox_daemon.py）"]
        DM["多通道守护进程\n(LaunchAgent / systemd)"]
        DG["双层门控 decision_gate.py\nLayer1 0ms规则 + Layer2 LLM/多模态"]
        C3["3-Cursor 零丢漏合并状态机\n(queued / pushed / processed)"]
        LCG["三道 live_chat_guard\n真人开口零秒静音"]
        LX --> DM --> DG --> LCG --> C3
    end

    subgraph L3["3. 消息路由 + 多项目常驻总控 + 子任务执行层"]
        WH["Webhook 唤醒\n(主通道 main_inbox / 独立专线 direct_webhook_routes)"]
        MR["消息总控（统一前台）\n(10-20s 分诊派发 · router_state.py)"]
        DL["独立专线直投网关\n(高频核心群/VIP 直通，免主控排队)"]
        PM1["项目常驻总控 A\n后端服务仓（常驻不 settle）"]
        PM2["项目常驻总控 B\n桌面端/客户端仓（常驻不 settle）"]
        PM3["PMO 统筹总控\n跨项目排期与巡检（常驻不 settle）"]
        W1["临时执行子线程\n一次性排障/查证（用完即 settle）"]
        C3 --> WH
        WH --> MR
        WH --> DL
        MR --> PM1
        MR --> PM3
        MR --> W1
        DL --> PM2
        PM1 -.拆分并发子任务.-> W1
        PM2 -.拆分并发子任务.-> W1
    end

    subgraph L4["4. 受保护发送层（feishu_reply.py）"]
        RP["feishu_reply.py\n默认先确认后发 / 话题防502 / 富文本&卡片 / 零秒live_chat_guard / 审计落账"]
        PM1 --> RP
        PM2 --> RP
        PM3 --> RP
        W1 --> RP
        RP --> LX
        RP --> LC
        LC --> FS
    end
```

### 多级编排选型对照（什么时候用「项目常驻总控」 vs 「临时子线程」）

| 编排形态 | 对应配置项 | 适用场景 | 生命周期 |
| --- | --- | --- | --- |
| **消息总控（单主路由）** | `master_thread_id` | 统一承接普通私聊/群聊、L0/L1 快答与通用分诊 | 按轮次阈值自动无感轮换（如 90 轮） |
| **独立专线（直投通道）** | `direct_webhook_routes` / `bot_group_routes` | 高频核心研发群或 VIP 私聊，绕过主总控排队实现并发直达 | 极简无状态通道 |
| **各项目常驻总控** | `chat_thread_bindings` / `pmo_collaboration` | 长期迭代的核心业务仓或 PMO 中枢，需要持续沉淀项目上下文与排期记忆 | **常驻不 settle**，可向下拆分临时子线程 |
| **临时执行子线程** | `project_routes` + `router_state.py launch` | 一次性 Bug 排查、单次资料查证或独立小需求 | **完成回复后自动 settle 归档** |

---

## 二、核心机制拆解

### 1. 三层分层响应（L0 本地秒答 → L1 主控直答 → L2 重任务派发）与防膨胀三件套

- **单窗口反模式**：把所有飞书消息都塞进一个 Agent 对话里，10 轮之后上下文就会被无关截图、日志和不同项目的代码彻底污染，响应越来越慢、串台频发。
- **本框架解法（三级响应）**：
  - **L0 守护进程本地秒答（`fast_l0_responder.py`，1～8 秒，免唤醒总控）**：守护进程内置非阻塞 L0 工作线程与自动回落队列；主人私聊探活（「还在吗 / 在不在 / 正常吗 / ping」，实时探测接收监听心跳与总控负载，异常时 Fail-Closed 不误报在线）或查询「在途任务/任务卡/查进度/待办」「近 48 小时活跃线程」「总控状态/专线状态」「今日进展」「近期拍板」「查记忆 <关键词>」时，直接由本地脚本秒级出结果，未命中无缝回落 `main_inbox`。
  - **L1 主控记忆直答（15～35 秒，免新线程冷启动）**：`router_state.py` 通过 `classify_intent_tier` 自动将事件划分为 `bound_direct` / `l1_master_direct` / `l2_readonly_light` / `l2_heavy_exec` 并附带 `recommended_thought_level` 与 `auto_reply_allowed`（默认外部会话为 `false`，主人私密机器人通道始终为 `true`）；命中 `l1_master_direct` 时，前台总控直接利用预注入的 `memory_summary` / `memory_hints` / `open_task_cards` / `recent_active_threads` 组织回复（主人通道直发，外部会话默认先推草稿确认卡）。
  - **L2 轻重分流专职执行线程（Worker Threads）**：纯只读外部查询（`l2_readonly_light`）以低思考档位快查快起草；凡涉及读改代码、SSH/部署、媒体下载或复杂排障（`l2_heavy_exec`），前台总控 10～20 秒精准派发至对应真实代码仓的独立执行线程，由其独立查证并通过 `feishu_reply.py` 交付（默认收紧模式下先发回复草稿确认卡至主人私密机器人通道，确认后再带 `--confirmed --execute` 发回原会话；白名单会话或显式开启 `auto_reply_feishu=true` 后可直接发送；支持 `--progress-stage` 进度条、`--actions` / `--decision-id` 交互按钮卡片与 `--update-message-id` 原地刷新）。
  - **控制面零中转直投（Zero-Hop Direct Dispatch）与卡片回调闭环**：配置 `fast_path.zero_hop_direct_dispatch` 后，已绑定群话题、主人私聊引用/多轮话题追问（五层回溯：Layer 0 `owner-dm-event-topics.json` O(1) 事件话题账本 → `sent_msg_id` → `om-id-cache.json` → SQLite `±20s` 自动回填数字根 ID + 旧卡时间标题回退 → `topic_root_dispatch`，自动优先查 `parent_id` 再回退 `root_id`）与唯一活跃卡片短确认词（含冲突窗口与人工插话保护）均由守护进程直接调用 `t3 thread send`（<1 秒零 LLM 中转，内置 5 分钟持久去重与 `thread_aliases` 轮换别名追踪）投送目标线程，遇瞬时异常自动回落 Webhook；搭配 `card_action_handler.py` / `card_callback_daemon.py` 与 `review_workbench.py` 支持审阅模式常驻 3-Tab 工作台卡（切 Tab 零唤醒、`bump_on_new` / `in_place_only` 策略与单卡按线程去重）、Fail-Closed 授权校验（兼容 `operator_id` 顶层及嵌套结构）、跨重启持久化卡片防重放幂等（投递成功才提交状态，失败则在卡片原地提示重试）、已决策卡片半篇安全预览 + 飞书 Schema 2.0 原生 `collapsible_panel` 全文折叠回看（含分块逆向日志检索）与带 `stderr` 异步排空/优雅退出的长连接守护。
  - **主人私聊事件级话题归集（`owner_dm_topics.py`）**：默认开启 `owner_bot_dm.event_threading`，将同一任务/事件的请示卡片、进展汇报、卡片按钮回调与主人追问自动归集到同一个飞书私聊话题根（`--reply-in-thread`），避免多轮交互刷屏主会话流；临时一次性执行线程在 `thread_ttl_secs`（默认 72h）内按 `source_thread` 自动续接同一事件话题，而常驻总控/项目协调线程（master / PMO / 绑定专线）永不按 `source_thread` 误合并，通过显式 `--topic-key`（`--event-id`）、`--reply-to` 或卡片回调自动透传的 `--root <event_root_om_id>` 按事件隔离归集；支持 `--new-topic` 开启新事件根、`--no-topic` 退出话题、日报 `digest` 卡片隔离、坏根自动回落主会话并替换索引，以及原地 `patch` 失败时在同事件话题内补发确认回执。
  - **统一 SQLite WAL 控制面账本（`state_ledger.py`）与无损专线轮换（`lane_rotation.py`）**：与传统 JSON/JSONL 双写并轨，以事务化 SQLite WAL（`feishu-state.db`，5 张表 `events / deliveries / decisions / bindings / receipts`）支撑零中转投递防重、卡片审批持久化幂等、话题绑定活跃续期（`touch_bindings` + `router_state.py prune-bindings`）与健康报告账本观测；`feishu_inbox_daemon.py` 队列截断自动保护未消费批次、写盘失败回滚内存不推进游标，并发门控批次按主人私聊优先调度并施加单条超时隔离；`lane_rotation.py` 支持对长期高轮次业务专线总控做空闲窗口无损交接轮换（定时任务 Fail-Closed 校验与失败回滚、`thread_aliases` 自动迁移、旧线程归档）。
  - **账号故障转移感知、多 Provider 自适应拉起与子代理防卡审批红线**：`router_state.py launch` 默认 `--provider auto` 与 `--runtime-mode full-access`，动态调用 `resolve_active_provider` 并自动感知可选的 `T3_FAILOVER_ACTIVE_POOL_FILE`（`active-pool.json`）健康快照，自动跳过已耗尽/冷却的 Provider 并兼容不同 Provider 的模型命名与思考档位参数；同时 `launch`（支持 `--no-delegation-guard` 关闭）与零中转直投模板均幂等注入「子 session 权限防卡审批红线」，约束执行线程在派发子代理或跨机委派时保持 `full-access` 继承、严禁静默降级至易卡审批弹窗的窄权限模式；`pull`/`ack` 同时维护系统告警时间戳游标（`last_processed_alert_ts`）防止陈旧告警重复弹出，并提供 `router_state.py radar` 独立查询 48h 活跃线程雷达。
  - **长效防膨胀、硬上限轮换与深度周检雷达**：① `pull` 自动注入 48 小时活跃线程雷达与增强型上下文窗口（默认 16 条 × 400 字）；② 守护进程内置事件驱动零 Token 轮换监控（`auto_rotation`，含探测失败指数退避与可选 `hard_min_idle_secs` 缓冲）+ `master_rotation.py` 空闲保护（`min_idle_secs`）与防饿死硬上限（`hard_threshold`）；③ `router_health_report.py` 支持 5 阶段 Span 链路埋点分析（`ingest / wake / startup / routing / execution`）、秒回回执与业务回复延迟分离（`excludes_instant_ack` + `instant_ack_latency`）、SQLite 账本健康快照（`ledger_health`）及 `--deep` 全窗深度巡检（逐日趋势、支持连发合并与 `--reply-to-extra`/`--origin-chat-id` 跨会话扣除的漏回核对、决策门控指标、审批卡片闭环率、同事 Bot 私聊权限隔离审计与绑定陈旧度）。
  - **同事私聊机器人隔离通道与新同事审批门控（`bot_p2p_watcher.py`）**：可选开启 `bot_p2p_dm.enabled` 后，守护进程通过 `lark-cli event consume im.message.receive_v1 --as bot` 接收同事直连机器人的私聊（`oc_*`），严格排除主人私聊与机器人自回环，使用独立单调游标 `bot_p2p_id` 接入 3-Cursor 调度，并在 `router_state.py` 与 `feishu_reply.py` 强制执行非主人权限隔离（`is_owner=False`、跳过 L0 主人指令、自动剥离审批 `--actions` 按钮，且禁止 `--as user` 越权发送）；默认开启 `require_approval_for_new_users`，未在白名单（`bot-p2p-allowlist.json` / `allow_open_ids`）的新同事发信会被暂存到 `bot-p2p-pending.json` 并向主人私密机器人通道推送单张防刷屏合并审批卡（同一待审同事后续追问原地 `patch` 刷新原卡），主人点击 `card_action_handler.py` 按钮可一键「同意并永久放行加白 / 仅放行本次 / 静默拒绝」（含防连点幂等校验与跨进程 `bot-p2p-replay-queue.jsonl` 原子重投，即使跨超时窗口仍按时间顺序完整投递，同时提供 `bot_p2p_watcher.py allowlist|pending` CLI 管理命令）。
  - **群话题自动绑定（`topic:*`），私聊绝不死绑**：群话题通过 `auto-bindings.json` 自动复用原执行线程；P2P 私聊结合 `recent_chat_context` 与 `dispatch-log.jsonl` 动态判断是旧事延续还是开启新话题，避免私聊串味。

### 2. 双层决策门控（`decision_gate.py`）

- **Layer 1（0ms 确定性规则）**：
  - 机器人自身消息 → `IGNORE`（严格防自循环）
  - 系统通知（假勤/审批/账号安全中心/飞书团队等）→ `IGNORE`
  - 历史回填 >1 小时 → 默认 `IGNORE`；但针对已绑定核心专线（`chat_thread_bindings` / 启用的 `direct_webhook_routes`），在 `listener.offline_direct_catchup` 窗口（默认 1～24 小时）内且后续无我方/机器人回复时自动以 `offline_direct_catchup` 保护放行，并在守护进程刷盘前按会话聚合为单条补录提醒（配套 `incremental_backfill.priority_max_age_secs` 延长优先会话回补窗口）
  - 已绑定 VIP 专线 → `WAKE`
  - 飞书「当前版本不支持查看此消息」降级占位 → 先自动补拉原文，失败仍 `WAKE` 防误杀
  - 纯表情 / 活跃话题内纯致谢（「谢谢」「收到」「OK」）→ `IGNORE`
  - 明确 `@BotName`、配置机器人名句首触发词（如 `AvatarBot，帮我查下`，带标点边界避免正文误触发）、`@主人 ai ...`、`ai ...`、AI/机器人活跃话题内追问 → `WAKE`
  - 表情回复（`reaction_watch`）：
    - 主人对机器人卡片贴 `owner_approval_emojis`（`OK`/`DONE`/`THUMBSUP` 等）→ 快捷审批 0ms `WAKE`；
    - 主人在高信噪比范围（监控专线、活跃 AI 话题、`@主人` 群消息、或有 AI 协作的 P2P 私聊）对同事消息贴 `owner_colleague_emojis` 表态表情 → `owner_colleague_reaction` 0ms `WAKE`（免先导确认、免 `live_chat_guard` 误拦，提醒执行线程勿重复向主人请示），同时 `larkx_watch.py recent` 与 `recent_chat_context` 自动附带 `[表情: ...]` 活跃表情标签，轮询兜底采用双层候选预算（Tier 1 100% 保留我方/机器人/私密通道消息，Tier 2 覆盖监控群与 `@主人` 同事消息）；
    - 同事对我方消息/活跃话题贴强异常/疑问信号表情（`QUESTION`/`CROSS`/`URGENT` 等）→ 0ms `WAKE`；同事贴确认类表情（`OK`/`DONE`/`THUMBSUP` 等）默认静默留库，开启可选 Layer-2 `reaction_watch.llm_confirm_gate` 后由快速决策模型结合原消息与上下文区分「确认推进下一步」（`WAKE`）与「礼貌已阅/致谢」（`IGNORE`）。
- **Layer 2（可选 LLM / 多模态门控 + 多模型熔断故障转移）**：
  - 支持任意 OpenAI 兼容 `/chat/completions` 接口（如 `gpt-4o-mini`、`gemini-2.5-flash` 等），或支持原生多模态图片/语音/视频/PDF 文档的 `/decisions` 端点，并区分需跟进工作请求与单向知会公告（`fyi_notice`）。
  - 支持 `fallback_models` 多模型主备切换与每模型独立熔断器（`circuit_breaker_secs`，遇 `429/5xx`/超时立刻熔断切备且避免原地重试风暴）；当全部模型异常时，对非 `@`、无故障关键词的普通群闲聊自动降级静默（`degraded_group_noise_filter`），其余工作/私聊消息严格 Fail-Open 安全放行，绝不漏掉工作求助。

### 3. 默认收紧外发确认门控 + 三道 `live_chat_guard`（先确认再外发，真人开口零秒闭嘴）

- **代码层默认收紧确认门控（`permissions.auto_reply_feishu=false`）**：开源模板默认 `permissions.auto_reply_feishu = false`、`permissions.reply_flow = "confirm_before_send"`、`persona.autonomy_mode = "strict"`。
  - 发往主人本人私密机器人通道（`owner_bot_dm`）的回报/草稿确认卡始终放行；
  - 发往外部同事私聊、同事 Bot 私聊（`oc_*`）或飞书群的 `--execute` 发送，若目标不在 `permissions.auto_reply_allowlist_chat_ids` 且未显式开启 `auto_reply_feishu: true`，且未携带 `--confirmed`，`feishu_reply.py` 会在发前直接返回退出码 `3`（`{"ok": false, "aborted": "confirmation_required", ...}`）中止外发；
  - `router_state.py pull` 同时向总控与执行线程暴露顶层 `reply_policy` 与逐条事件的 `auto_reply_allowed` / `reply_confirmation_required`，保证代码门控与提示词指引完全一致。

自动化同样怕「主人本人正在群里或私聊里打字沟通，AI 却在几秒后突然插嘴」。本框架在 3 个时间点做硬拦截：
1. **入队拦截（`feishu_inbox_daemon.py`）**：准备入队唤醒前检查 `messages.db` 与 `message_reactions`，若主人刚在当前私聊/同话题发出人工消息，或已对该同事消息贴出确认/表态表情，直接静默不唤醒。
2. **分诊拦截（`router_state.py pull`）**：每条事件附带 `owner_live_chat.blocked` 字段，总控看到 `true` 直接跳过不派发。
3. **发前零秒拦截（`feishu_reply.py` / `larkx_watch.py send`）**：即使执行线程已经查了 2 分钟正准备发出回复，发送前最后一毫秒再次只读扫描 `messages.db` 与活跃 `message_reactions`；若主人已人工介入或已对目标消息贴表态表情（不含机器人审批卡，且已撤回或更早话题表情不误拦新提问），**直接返回退出码 `2` 静默中止发送**（绝不覆写或打断真人对话）。

> **如何区分 AI 自己发的消息与主人人工发的消息？**
> 每次通过 `larkx_watch.py send` 发出的消息 `msg_id` 都会原子登记到 `ai_sent_msg_ids.txt`；同时识别机器人身份（`bot_identity`）与主人主动点名（`owner_ai_summon`），保证多轮 AI 话题不被误伤，真人接管立刻生效。

### 4. 3-Cursor 零丢漏合并状态机

突发消息（例如同事 5 秒内连续发 4 条消息 + 2 张截图）如果每条都打一次 Webhook，会导致 Agent 重复排队处理。
本守护进程对每条通道（`main_inbox` 及每个 `direct_webhook_routes`）维护 3 个游标：
- `latest_queued_id`：队列 JSONL 中最新已落盘的事件 ID
- `last_pushed_id`：上次发出 Webhook 唤醒时对应的最新事件 ID
- `last_processed_id`：Agent 完成路由调用 `router_state.py ack` 后确认的已处理游标

规则：
- 新消息先经过短防抖窗口（默认 4 秒，主人私聊 / 绑定话题可配置极速防抖 `owner_bot_dm.debounce_secs`）合并落盘到 JSONL；
- 当且仅当 `latest_queued_id > last_pushed_id` 且（上一批已处理完 `last_processed_id >= last_pushed_id` 或超过冷却兜底 `fallback_cooldown_secs`）时，才触发一次 Webhook 唤醒；未拉取重试支持先快重试（`unpulled_fast_retries`）后指数退避（上限 `unpulled_max_backoff_secs`），遇 `409 hook_disabled` 自动延长退避避免刷屏；
- Agent 处理完调用 `ack` 后，如果队列里又有新尾巴（`remaining_count > 0`），当场尾巡消化，彻底杜绝丢消息与重复唤醒。

### 5. 双引擎协作：`LarkAgentX` + 官方 `lark-cli`

| 能力维度 | `LarkAgentX`（个人号 WebSocket） | 官方 `lark-cli`（机器人 / OpenAPI） |
| --- | --- | --- |
| 实时收消息（全私聊 + 全群 + 话题 + 表情） | ✅ 个人号可见即收，跨租户可用 | ❌ 仅限机器人已入群且需企业审批事件订阅 |
| 个人号自然回复 + 原生 Markdown 富文本 | ✅ `richtext_md.py` 原生 POST 富文本 | ⚠️ 仅支持机器人身份或受限用户态 |
| 给主人发带**未读红点**的请示卡片与私聊话题自动跟进 | ❌ 个人号自发自收无红点提醒（普通同事 P2P 话题走 `larkx --root` 自动跟进） | ✅ `lark-cli --as bot`（普通消息 `+messages-send`，P2P 话题内优先调用轻量原生 `/open-apis/im/v1/messages` 接口解析 `om_*` 并带时间戳交叉校验批量预热 `om-id-cache.json`，失败自动降级 `+chat-messages-list`，随后走 `+messages-reply --reply-in-thread` 并支持二级降级） |
| 群内 `@Bot` Schema 2.0 彩色交互卡片 / Digest 分组卡片 | ❌ | ✅ `feishu_reply.py --as auto` 自动切换卡片（支持 `--card-style digest`、失败自动降级 Markdown） |

> **安全铁律**：`LarkAgentX` 必须永远运行在**纯接收模式**（`LARKX_AGENT_BACKEND=none`、`LARKX_MARK_READ=false`，绝不加 `--agent`），只负责把消息同步到本地只读 SQLite `messages.db` 与下载媒体附件；一切决策与发送完全由本框架受控执行。

---

## 三、多 Agent 运行时接入方式

本框架通过**标准 JSON + HMAC-SHA256 签名 Webhook** 与本地 CLI 解耦，可无缝对接任意编码 Agent 生态：

### 方式 1：T3 Code（原生最佳实践）
1. 在 T3 Code 中为你的主总控线程创建一个 Webhook 触发的 Scheduled Task，将 Webhook URL 与 Secret 填入 `~/.config/feishu-ai-avatar/webhook.json`。
2. 在工作区放置 `AGENTS.md`（参考 `templates/AGENTS.template.md`）。
3. 守护进程收到飞书消息后触发 Webhook 唤醒总控；总控通过 `router_state.py pull` 拉取上下文，用 `router_state.py launch` 在对应代码仓拉起独立线程，或用 `t3_thread_send` 续投已有线程。

### 方式 2：Claude Code
- **单会话即时盯群**：直接安装 `skills/larkagentx-watch/SKILL.md`，用 Claude Code 的 `Monitor` 工具运行 `python3 scripts/larkx_watch.py watch --chat-id <id>` 实时监听特定会话。
- **全自动多通道守护**：起一个轻量本地 HTTP Webhook 接收器（监听 `127.0.0.1:8787`），收到 `feishu_inbox_daemon.py` 的 HMAC 签名推送后，调用 `claude -p "运行 router_state.py pull --lane main_inbox 并按 AGENTS.md 路由处理"`。

### 方式 3：Codex CLI / 任意自定义 Webhook Agent
- **无 `Monitor` 轮询模式**：在定时任务或循环中使用 `python3 scripts/larkx_watch.py watch --chat-id <id> --state-file /tmp/cursor.json --wait 60`（收到消息返回 0，超时返回 124）。
- **自定义 Webhook 桥接**：`feishu_inbox_daemon.py` 发送的标准 POST Payload 格式如下：
  ```json
  {
    "kind": "feishu_inbox_events",
    "lane": "main_inbox",
    "ts": "2026-12-08T10:00:00",
    "latest_queued_id": 1024,
    "latest_queued_reaction_id": 12,
    "pending_count": 2,
    "queue_file": "/Users/you/.config/feishu-ai-avatar/inbox-queue.jsonl",
    "processed_cursor_file": "/Users/you/.config/feishu-ai-avatar/processed_cursor.json"
  }
  ```
  HTTP Header 携带 `X-Webhook-Signature: sha256=<hmac_hex>`（使用 `webhook.json` 中的 `secret` 校验），你的任意 Agent 桥接服务验签后即可调用 `router_state.py pull` 和 `router_state.py ack` 完成闭环！
