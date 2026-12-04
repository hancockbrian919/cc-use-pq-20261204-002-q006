# 冷链遥测 MQTT 权限审计

县级运维可以用这个离线命令行工具复核冷链库点导出的 MQTT 观察。它对连续的代理事件重建所见会话、逐条核验发布主题和订阅整个范围、保存留存消息的摘要，并比较实际被观察到的收件端与当前策略下的预期。所有运行与演示由本地合成数据驱动。项目不含联网 MQTT 代理，也不生成网络报文或存储消息正文。生产使用时收录端和经办人身份来自受控的导出流程及本机访问权限。

## 启动和验收

使用 Node.js 22.23.4 和内置 SQLite，没有第三方应用包。执行 `node --disable-warning=ExperimentalWarning bin/coldmq.mjs --help` 查看命令。命令前的 `--db` 指定数据库，`--at` 提供受控的办理时间，省略则用系统时间。每个命令接收标准输入中的一个 UTF-8 JSON 对象，时间用带毫秒的 UTC。标准输出为结果，标准错误为错误信息。运行 `npm test`、`npm run build`、`npm run acceptance` 和 `npm run duty`。验收通过真实 CLI 办理乱序补齐、实际交付偏差、事件恢复、留存权限调整和历史重放，使用独立的临时库；`npm run duty` 用同一值班人兼有长期订阅与临时值班订阅的合成记录，核验登记、提前交班、迟到旧记录与实际收件复查。

## 登记与收录

- `initialize` 的请求含 `id`、`effectiveFrom`、`brokers`、`principals`。代理登记 `id`、`collectors`、`maxSessions`、`maxRetained`。主体登记 `id`、允许接入的 `brokers`、`maxFilters`、`publish` 和 `subscribe`。两类权限分别声明 `allow`、`deny`、`maxQos` 和 `retained`。
- 主题支持不超过十级的非空 ASCII 层。合法的订阅通配符为整层 `+` 或末层 `#`，首层通配符不覆盖 `$` 系统主题。判定订阅时检查整个请求范围能否被允许集合覆盖，以及是否与禁止集合相交。拒绝时可以核对一个具体主题。共享订阅超出本工具当前的支持范围。
- `capture` 包含 `id`、`broker`、`collector`、`events`。每项包含代理内从 1 开始的 `offset`、采集时间 `at`、`kind`、`data`。采集人按各事件的采集时间选择策略并核对权限。七日内可补交。序号有缺口时保留高位待处理项，等补齐后按实际顺序使用。完全相同的批次和同序号内容可重报；同序号内容冲突拒收整个批次。
- connect 记录 `session` 和 `principal`，会话编号在同一个代理内不得复用。disconnect 记录 `session` 和 `cause`（normal 或 lost）。subscribe 记录 `session`、`entries`，每个条目给出 `filter`、`qos` 和 `receiveRetained`。unsubscribe 提交 `session` 和 `filters`。当前模型只跟踪在线会话。
- publish 记录 `session`、`topic`、`qos`、`retain`、`bytes`，非空内容还需小写 SHA-256 `digest`。可另附 `observed`，每个实际收件记录为 `session` 和 `qos`。省略 observed 表示没有采集到结果，空数组表示明确观察到无人收到。多个符合条件的订阅命中同一会话时，预期只收一份，并按该会话的最高匹配级别与发布级别取较低值。留存写入后由同一发布主体持有，空消息可在保有留存权限时清除。订阅能否读留存、原发布者是否仍获准与现行策略分别核验。

## 临时值班订阅

借调技术员只在某个冷库当班期间接收交代用途的告警时，不必为此改动整版 ACL，也不必在交班后留下长期权限。临时值班批准是独立于政策版本的限时、窄域授权层，同样写入哈希链并参与重放；它只增补授权，不修改任何既有策略，同一主体原有的长期订阅和其他主体的许可继续按各自规则生效。

- `duty-grant` 办理登记，请求含 `id`、`operator`（经办）、`principal`（临时值班人，须已在现行政策登记且可接入该代理）、`broker`（唯一交代库点）、`purpose`（主题用途标签，如 `a-depot-temperature-alarm`）、`filters`（1–8 个合法订阅筛选，整个请求范围须被批准筛选覆盖）、`maxQos`（0–2）、可选 `retained`（默认 false）、`validFrom` 与 `validTo`（带毫秒 UTC，`validFrom < validTo` 的当班时段）以及 `approval`（批准依据：`id` 批准编号、`operator` 批准人、可选 `note`）。同一 `id` 不可重复登记；办理时刻可以早于班次开始（预先批准）。
- 交付重建对每条订阅筛选按**发布事件的采集时刻**联合判定：先查该时刻适用的整版政策；政策允许时来源记为 `authority: "policy"`。政策不覆盖时，才查同时满足以下条件的临时批准：代理与值班人一致、采集时刻落在 `[validFrom, closesAt)` 内、`closesAt` 为计划 `validTo` 与提前交班时刻的较小值、筛选范围覆盖请求且 QoS/留存不越界；命中后记 `authority: "duty"` 并附 `grant`、`purpose`、`approval`。政策中的显式 `deny` 相交或主体在该代理无接入资格时，临时批准不能扩权。发布结果新增并列的 `authorities` 诊断（不改变 `deliveries` 的既有形状），subscribe 逐条结果也带相同来源字段。
- `duty-end` 办理提前交班或确认终止，请求含批准 `id`、`operator`、可选 `endedAt`（实际交班时刻，缺省取本次办理时刻；不得早于 `validFrom`、不得晚于办理时刻）、`note` 和可选 `handoverTo`（下一班值班人）。一项批准只能终止一次。班次自然到 `validTo` 或提前终止后，已存在的临时筛选在之后的发布中不再获得告警；会话即使仍在线也不受影响（长期筛选照旧）。终止是链上不可变动作：交班之后才补到的旧班次记录按其自身采集时刻裁决，仍体现前一班当时的收件资格与 `authorities` 记录，却不能使终止失效；`verify` 全量重放包含 `duty-grant`/`duty-end`，`broker-history` 按 `asOf` 重建时同样恢复这些状态。
- `duty-record` 接收 `id`，返回批准全文（时间为 UTC）、`status`（`scheduled`/`active`/`ended_early`/`ended`/`expired`）、有效窗口 `closesAt`、终止记录、经该批准授权的 subscribe 与 publish 收件清单（偏移、时刻、主题、会话、筛选、是否构成偏差），以及与该库点和用途主题相关的偏差案件（含 `owner`、办理状态与 `pendingCases`），用于看出一件待复核偏差应交由谁办理，同时保留前一班的资格证据。`duty-list` 接受可选 `broker`、`principal`、`state` 过滤。
- 联动视图：`status`/`brokers` 的会话筛选带 `authority`/`grant`，代理视图新增 `duties` 摘要；`frame` 的 `outcome.authorities` 保存当时依据；`check-subscription` 保持政策裁决不变并附加当前时刻各有效值班批准的 `wouldAllow` 说明；`grant-map` 每个主题新增 `dutyReaders`；`delivery-plan`、`retained-usage`、`deviations`、`coverage`、`audit`（`action` 可取 `duty-grant`/`duty-end`）均按同一套时间语义工作。另提供别名 `grant-duty`、`register-duty`、`duty-subscription`、`duty-assign`、`temp-grant`、`temporary-duty`（→ `duty-grant`），`duty-handover`、`handover`、`shift-handover`、`shift-end`、`end-duty`、`close-duty`、`duty-stop`、`revoke-duty`（→ `duty-end`），`duty-records`（→ `duty-record`）与 `duty-grants`、`duty-status`、`duties`（→ `duty-list`）；审计链上始终保存规范动作名。
- `npm run duty`（`examples/duty-handover.mjs`，真实 CLI 与独立临时库）以同一名值班人保有一项长期订阅 `shed/+/temp` 和一项临时订阅 `shed/a/alarm` 的合成记录，依次完成登记、乱序补齐迟到旧班记录、提前交班、下一班在原组收件、偏差案件指向原值班人，并复查实际收件，确认被交班影响的只是临时批准的库点用途。

## 管理和复核

- `status` 用 `broker` 查询会话、留存与待补序号，`brokers` 汇总现行代理。`frame` 接受 `broker` 和 `offset`，`frames` 分页列出 `broker` 的证据并可按 `kind` 筛选。采集来源由 source 标明，补齐后正式裁决由 appliedBy 指向实际操作。
- `check-subscription` 接收 `broker`、`principal`、`filter`、`qos` 和 `receiveRetained`，可在不修改证据的情况下验证整条筛选。`grant-map` 接受 `broker`、`topics` 和可选 `qos`，列出有权操作的主体。结果不取代据实际会话查交付情况。`retained-usage` 接受 `broker`、可选 `filter`、`after`、`limit`，分别给出留存发布资格以及现有会话再次订阅时所需的资格。
- `coverage` 使用 `broker`、`start`、`end` 查序号窗口及其完整性，可按 `filter` 筛选发布主题。`deviations` 使用 `broker`、`from`、`through`，可按 `subscriber` 或 `filter` 细查多投、漏投及 QoS 差异。`delivery-plan` 只预检已收录状态，cases 各自给出 id、broker、publisher 会话、topic、qos、retain、bytes、mustReach、mustExclude；有序号缺口时保持待确认。
- `propose` 接收 `id`、`operator`、`expected` 现行策略和 `next` 候选策略。另一人使用 `review` 提供 `id`、`operator`、`digest`、`decision` 审核。候选不可追溯，新增采集使实际影响改变时需重新预览。新策略生效后，旧订阅及留存按现行授权检查，已处理的观察用原决策复查。
- `open-case` 使用 `id`、`broker`、异常 `offset`、`operator` 和 `owner` 登记交付偏差。`resolve-case` 提供 `id`、`operator`、`decision`、`note`，recovered 另需指定登记以后对原主题实际送达的合格 `offset`。`case-record` 用 id 查原依据和结果。
- `audit` 支持 `after`、`limit`、`action` 和 `anchor`。独立保存的锚点由 sequence 和 digest 组成。`broker-history` 按 `broker` 与 `asOf` 从当时已录入的动作重建早期状态。`verify` 运行完整重放并比对会话、策略和观察的物化状态。
