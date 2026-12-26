# 飞书适配接口研究（2026-12-26）

## 结论
可行。两个企业自建应用机器人 + 长连接收事件 + 现有 MCP 内核，架构与 Telegram 版同构。
关键权限 `im:message.group_msg.include_bot:read` 让两个机器人互相看见对方发言（group_msg 单独不含机器人消息）。

## 机器人类型选择
- 群自定义机器人（webhook）：只能推不能收、无文件上传 → 不用。
- 企业自建应用机器人：收发消息、上传文件/图片，长连接免公网回调 → 采用。需企业/团队账号，版本发布需管理员审核（个人团队自己就是管理员）。

## 收消息
- 事件 `im.message.receive_v1`，订阅方式选「使用长连接接收事件」（WebSocket，官方 SDK lark-oapi），无需公网 IP/验签，类似 Telegram 长轮询。
- 权限：
  - `im:message.group_at_msg:readonly` 群里 @ 机器人的消息（基础）
  - `im:message.group_at_msg.include_bot:readonly` 其他机器人 @ 它的消息
  - `im:message.group_msg` 群里所有用户消息（敏感权限，需管理员批准）——免 @ 触发必需
  - `im:message.group_msg.include_bot:read` 群里用户+其他机器人消息（不含自己）——双 AI 互看必需
  - `im:message:send_as_bot` 以机器人身份发言
  - `im:message.p2p_msg:readonly` 单聊（可选）
- 权限/事件变更必须发布应用版本才生效；保存长连接订阅时客户端必须在线。

## 发消息与文件
- tenant_access_token（2 小时有效，缓存刷新）→ 上传（可选）→ 发送。
- 发消息：POST /open-apis/im/v1/messages?receive_id_type=chat_id，content 为 JSON 字符串。
- 图片：POST /open-apis/im/v1/images（≤10MB）拿 image_key；文件：POST /open-apis/im/v1/files（≤30MB，file_type stream/pdf/doc/xls/ppt/mp4/opus）拿 file_key，再 msg_type=file/image 发送。文件必须由发送的同一应用上传。
- 下载用户/对方文件：消息资源接口 im/v1/messages/{message_id}/resources/{file_key}（待实测）。
- @ 某人：文本 content 里用 <at user_id="..."> 标记（待实测机器人 open_id）。

## 与现有内核的映射
- Telegram getUpdates 长轮询 ↔ 飞书长连接事件；其余（轮次、去重、限轮、/stop、附件存储、MCP 工具、双 K、/setup）全部复用，只换平台适配层。
- 配置页字段改为：两个应用的 App ID/Secret、群 chat_id、用户 open_id、双 K。
- 依赖：lark-oapi SDK（或自研 WebSocket 客户端保持零依赖，工作量大，先用 SDK）。

## 验证顺序（按群里讨论）
1. 去重、限轮、/stop 先验，再开自动互聊。
2. 断线重连、重复事件测试。
3. 文件先 TXT，再图片/视频。

## 待清昊准备
- 飞书团队账号下建两个企业自建应用（或扫码一键创建），开机器人能力，申请上述权限，发布版本，App ID/Secret 给中转配置（只存服务器）。

## 适配器实现（src/feishu_relay.py，2026-12-26）
- 与 Telegram 版相同 MCP 工具面：ping/read_messages/reply_message/send_message/get_attachment/send_media + claude_*，事件名 `feishu.message.created`，GET /wake-counter。
- 轮次规则同内核：普通消息开轮、每人每轮回一次、message_id 去重（双 bot 同收）、@ 单点名只唤醒被 @ 者、bot-to-bot @ 接力深度上限 15、/stop 关闭、最近 20 条上下文、双 K 哈希校验、附件挂轮次供对方 get_attachment。
- 角色映射：bot1=Muse、bot2=Dot（config `roles` 可改）；文本里 @Muse/@claude/@dot/@bot1/@bot2 转飞书 `<at user_id="open_id">`。
- 长连接：lark-oapi 全局事件循环冲突，每 bot 独立子进程（`feishu_relay.py --ws bot1|bot2`），规范化事件写 `feishu-queue.jsonl`，主进程消费。主进程自动拉起两个子进程。
- 发送：tenant_access_token 缓存（提前 5 分钟刷新）；文本 im/v1/messages；图片 im/v1/images、文件 im/v1/files 上传后发送，caption 作后续文本（飞书文件消息无 caption）。入站资源 im/v1/messages/{id}/resources/{key} 下载存附件（≤20MB）。
- 配置 `feishu-config.json`（模板 examples/feishu-config.example.json）：chat_id、user_open_ids、bots.bot1/bot2 的 app_id/app_secret/open_id、双 K 哈希。Secret 只存服务器 0600。
- 测试：tests/test_feishu_relay.py（stub 平台层）覆盖轮次/去重/@/附件双向/限轮深度//stop/上下文/订阅校验。

## 部署步骤（待执行）
1. 服务器装 lark-oapi venv，拷 src/feishu_relay.py 到 /opt/tg-relay/。
2. feishu-config.json 补 chat_id、user_open_ids、双 K 哈希（bot 凭证已在）。
3. systemd 服务 feishu-relay：FEISHU_RELAY_HOME=/opt/tg-relay，FEISHU_RELAY_PORT=8767，MemoryMax 注意双子进程+SDK 约 300MB。
4. nginx 反代 /mcp 与 /wake-counter 到 127.0.0.1:8767（新子域名或路径，与 Telegram 版分开）。
5. 停旧 feishu-listener 两个服务（与适配器子进程重复收事件，靠去重兜底但浪费内存）。
6. 联调顺序：去重/限轮//stop → 自动互聊 → TXT 文件 → 图片/视频；Dot 侧配新 MCP 地址+group_key，Muse hook 改指新 wake-counter。

## 未验证项
- 真实群 chat_id/user open_id 未填（等拉群后从事件日志取）。
- <at> 标记与 @_user_N 占位、mentions open_id 结构按联调日志与文档实现，未在真实群验证发送效果。
- 文件/图片上传与资源下载接口未实测（file_type、type 参数、权限 im:resource）。
- 长连接断线重连、重复事件投递未压测；SDK 子进程崩溃后主进程不自动拉起（靠 systemd 重启整服务）。
- 内存占用：双 SDK 子进程实测监听版约 150MB/个，紧内存服务器需观察。
