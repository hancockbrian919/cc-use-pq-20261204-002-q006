# 冷链遥测 MQTT 权限审计

县级运维可以用这个离线命令行工具复核冷链库点导出的 MQTT 观察。它对连续的代理事件重建所见会话、逐条核验发布主题和订阅整个范围、保存留存消息的摘要，并比较实际被观察到的收件端与当前策略下的预期。所有运行与演示由本地合成数据驱动。项目不含联网 MQTT 代理，也不生成网络报文或存储消息正文。生产使用时收录端和经办人身份来自受控的导出流程及本机访问权限。

## 启动和验收

使用 Node.js 22.23.4 和内置 SQLite，没有第三方应用包。执行 `node --disable-warning=ExperimentalWarning bin/coldmq.mjs --help` 查看命令。命令前的 `--db` 指定数据库，`--at` 提供受控的办理时间，省略则用系统时间。每个命令接收标准输入中的一个 UTF-8 JSON 对象，时间用带毫秒的 UTC。标准输出为结果，标准错误为错误信息。运行 `npm test`、`npm run build` 和 `npm run acceptance`。验收通过真实 CLI 办理乱序补齐、实际交付偏差、事件恢复、留存权限调整和历史重放，使用独立的临时库。

## 登记与收录

- `initialize` 的请求含 `id`、`effectiveFrom`、`brokers`、`principals`。代理登记 `id`、`collectors`、`maxSessions`、`maxRetained`。主体登记 `id`、允许接入的 `brokers`、`maxFilters`、`publish` 和 `subscribe`。两类权限分别声明 `allow`、`deny`、`maxQos` 和 `retained`。
- 主题支持不超过十级的非空 ASCII 层。合法的订阅通配符为整层 `+` 或末层 `#`，首层通配符不覆盖 `$` 系统主题。判定订阅时检查整个请求范围能否被允许集合覆盖，以及是否与禁止集合相交。拒绝时可以核对一个具体主题。共享订阅超出本工具当前的支持范围。
- `capture` 包含 `id`、`broker`、`collector`、`events`。每项包含代理内从 1 开始的 `offset`、采集时间 `at`、`kind`、`data`。采集人按各事件的采集时间选择策略并核对权限。七日内可补交。序号有缺口时保留高位待处理项，等补齐后按实际顺序使用。完全相同的批次和同序号内容可重报；同序号内容冲突拒收整个批次。
- connect 记录 `session` 和 `principal`，会话编号在同一个代理内不得复用。disconnect 记录 `session` 和 `cause`（normal 或 lost）。subscribe 记录 `session`、`entries`，每个条目给出 `filter`、`qos` 和 `receiveRetained`。unsubscribe 提交 `session` 和 `filters`。当前模型只跟踪在线会话。
- publish 记录 `session`、`topic`、`qos`、`retain`、`bytes`，非空内容还需小写 SHA-256 `digest`。可另附 `observed`，每个实际收件记录为 `session` 和 `qos`。省略 observed 表示没有采集到结果，空数组表示明确观察到无人收到。多个符合条件的订阅命中同一会话时，预期只收一份，并按该会话的最高匹配级别与发布级别取较低值。留存写入后由同一发布主体持有，空消息可在保有留存权限时清除。订阅能否读留存、原发布者是否仍获准与现行策略分别核验。

## 管理和复核

- `status` 用 `broker` 查询会话、留存与待补序号，`brokers` 汇总现行代理。`frame` 接受 `broker` 和 `offset`，`frames` 分页列出 `broker` 的证据并可按 `kind` 筛选。采集来源由 source 标明，补齐后正式裁决由 appliedBy 指向实际操作。
- `check-subscription` 接收 `broker`、`principal`、`filter`、`qos` 和 `receiveRetained`，可在不修改证据的情况下验证整条筛选。`grant-map` 接受 `broker`、`topics` 和可选 `qos`，列出有权操作的主体。结果不取代据实际会话查交付情况。`retained-usage` 接受 `broker`、可选 `filter`、`after`、`limit`，分别给出留存发布资格以及现有会话再次订阅时所需的资格。
- `coverage` 使用 `broker`、`start`、`end` 查序号窗口及其完整性，可按 `filter` 筛选发布主题。`deviations` 使用 `broker`、`from`、`through`，可按 `subscriber` 或 `filter` 细查多投、漏投及 QoS 差异。`delivery-plan` 只预检已收录状态，cases 各自给出 id、broker、publisher 会话、topic、qos、retain、bytes、mustReach、mustExclude；有序号缺口时保持待确认。
- `propose` 接收 `id`、`operator`、`expected` 现行策略和 `next` 候选策略。另一人使用 `review` 提供 `id`、`operator`、`digest`、`decision` 审核。候选不可追溯，新增采集使实际影响改变时需重新预览。新策略生效后，旧订阅及留存按现行授权检查，已处理的观察用原决策复查。
- `open-case` 使用 `id`、`broker`、异常 `offset`、`operator` 和 `owner` 登记交付偏差。`resolve-case` 提供 `id`、`operator`、`decision`、`note`，recovered 另需指定登记以后对原主题实际送达的合格 `offset`。`case-record` 用 id 查原依据和结果。
- `audit` 支持 `after`、`limit`、`action` 和 `anchor`。独立保存的锚点由 sequence 和 digest 组成。`broker-history` 按 `broker` 与 `asOf` 从当时已录入的动作重建早期状态。`verify` 运行完整重放并比对会话、策略和观察的物化状态。
