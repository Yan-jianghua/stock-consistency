# 多平台库存一致性与自动对账系统：设计文档

代号：`stock-consistency`（可自行改名）

版本：v2（2026-12-16）。相对 v1 的改动和理由见第 14 节，v1 原文保存在 `docs/archive/DESIGN-v1.md`。

## 1. 要解决的问题

一个卖家在多个电商平台开店，共用一批库存。平台推来的订单消息会重复、乱序、丢失，调用平台接口会超时，本系统也可能中途崩溃。

**目标：在这些故障下，库存最终仍然正确，并且能用可重复运行的测试证明。**

### 做什么

- 接收多个店铺的下单、取消消息，正确锁定和释放库存
- 把可用库存推送回各平台，并遵守平台接口的调用频率限制
- 自动发现并修复差异，修不了的转人工
- 支持多实例部署：任一 server 实例、Kafka 或 Redis 停止时，数据仍然正确
- 提供可注入故障的模拟平台，以及自动检查结果的程序
- 提供监控面板，用于观察消息积压、推送延迟、限流和对账结果
- 提供 Web 页面查看库存、订单、差异和实验结果

### 不做什么

- 不做商城、购物车、支付、优惠券、退货退款
- 不拆微服务。业务只有一个 server 程序，可以部署多个实例（理由见 14.3）
- 不用 Elasticsearch、Kubernetes
- Redis 只用于 14.2 列出的三处用途，不保存库存或订单的任何真实数据，不做库存预扣（理由见 14.3）
- Kafka 只负责分发入站消息。`inbound_event` 表仍是唯一可靠的记录，Kafka 丢失的消息由扫表线程补偿（见 8.2）。库存推送和发货通知不经过 Kafka（理由见 14.3）
- 不承诺“绝不超卖”。平台展示的库存有延迟，仍可能收到超额订单。系统保证的是**不把同一件货分配两次**，超额订单标为缺货待处理

## 2. 技术栈

| 部分 | 选型 |
|---|---|
| 后端 | JDK 21、Spring Boot（与主项目同一大版本）、MyBatis-Plus、Flyway、Maven |
| 数据库 | MySQL 8.4，隔离级别 REPEATABLE READ |
| 消息队列 | Apache Kafka（KRaft 模式，单节点）、Spring for Apache Kafka |
| Redis | Redis 单节点 + Redisson，只用于分布式限流、分布式锁和登录会话 |
| 接入层 | Nginx，反向代理到两个 server 实例 |
| 监控 | Micrometer、Prometheus、Grafana |
| 并发 | 出站 HTTP 调用使用 JDK 21 虚拟线程（见 8.3） |
| 前端 | React、TypeScript、Vite、Ant Design |
| 测试 | JUnit、AssertJ、Testcontainers（MySQL、Kafka、Redis 都使用真实容器，不用 H2 或内嵌替代品） |
| 部署 | Docker Compose、GitHub Actions |

开始前先确认 MyBatis-Plus、Flyway、Spring for Apache Kafka、Redisson、Spring Session 与所选 Spring Boot 版本兼容，把包括 Kafka、Redis 在内的最终版本号写进 `docs/adr/0001-versions.md`。

Compose 中的服务随里程碑逐步加入（见第 12 节），不在 M0 一次性加入。

## 3. 仓库结构

```text
stock-consistency/
├── AGENTS.md
├── compose.yaml
├── deploy/             # nginx、prometheus、grafana 配置
├── scripts/            # crash-demo.sh 等演示脚本
├── docs/
│   ├── DESIGN.md
│   ├── adr/            # 技术决策记录
│   ├── archive/        # 旧版设计
│   ├── notes/          # 每个里程碑的讲解笔记
│   └── reports/        # 实验报告（由程序生成）
├── server/             # 核心业务服务
├── simulator/          # 模拟电商平台，独立进程
├── experiment/         # 压测、不变量检查、对照组
└── web/                # React 前端
```

`server` 内按业务分包：`order`、`inventory`、`inbound`、`outbound`、`recon`、`common`。Kafka 的发送和消费放在 `inbound`，限流放在 `outbound`，对账锁放在 `recon`，不为中间件新建业务包。

## 4. 整体流程

```text
模拟平台 ──消息──> Nginx ──> 入站接口（任一 server 实例）
                              │ ① 写 inbound_event，提交
                              │ ② 提交后把消息 id 发到 Kafka（失败不影响返回）
                              ▼
            Kafka 消费者（首次处理）──┐
            扫表线程（重试、Kafka 漏发）┴──> 处理消息，同一个事务：
                                               ├─ 订单状态变化
                                               ├─ 库存变化 + 流水
                                               └─ 标记需要同步的店铺
模拟平台 <──推送可用库存 / 通知发货── 出站线程（虚拟线程，经过 Redis 全局限流）

对账任务（Redisson 锁让通常只有一个实例在跑）：
    定时拉取平台数据 ──比对──> 补发消息，或生成人工工单
```

## 5. 核心概念

- `on_hand`：仓库里的实际数量
- `reserved`：已被订单锁定、尚未发货的数量
- `available = on_hand - reserved`：可卖数量，只计算，不存储

| 动作 | on_hand | reserved |
|---|---|---|
| 锁定 RESERVE | 不变 | +n |
| 释放 RELEASE | 不变 | -n |
| 发货 SHIP | -n | -n |
| 人工调整 ADJUST | ±n | 不变 |
| 初始化 INIT | +n | 不变 |

人工调整后如果 `on_hand < reserved`，拒绝执行。

## 6. 数据表

```sql
CREATE TABLE sku (
  id          BIGINT PRIMARY KEY AUTO_INCREMENT,
  code        VARCHAR(64)  NOT NULL,
  name        VARCHAR(128) NOT NULL,
  created_at  DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  UNIQUE KEY uk_sku_code (code)
);

CREATE TABLE shop (
  id       BIGINT PRIMARY KEY AUTO_INCREMENT,
  code     VARCHAR(64)  NOT NULL,
  name     VARCHAR(128) NOT NULL,
  enabled  TINYINT(1)   NOT NULL DEFAULT 1,
  UNIQUE KEY uk_shop_code (code)
);

CREATE TABLE inventory (
  sku_id    BIGINT PRIMARY KEY,
  on_hand   INT    NOT NULL,
  reserved  INT    NOT NULL DEFAULT 0,
  version   BIGINT NOT NULL DEFAULT 1,
  CONSTRAINT fk_inventory_sku FOREIGN KEY (sku_id) REFERENCES sku (id),
  CONSTRAINT ck_inventory CHECK (reserved >= 0 AND on_hand >= reserved)
);

CREATE TABLE sales_order (
  id                 BIGINT PRIMARY KEY AUTO_INCREMENT,
  shop_id            BIGINT      NOT NULL,
  external_order_no  VARCHAR(64) NOT NULL,
  status             VARCHAR(32) NOT NULL,
  placed_at          DATETIME(3) NULL,
  created_at         DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  updated_at         DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3)
                     ON UPDATE CURRENT_TIMESTAMP(3),
  UNIQUE KEY uk_order (shop_id, external_order_no),
  KEY idx_order_status (status)
);

CREATE TABLE order_item (
  order_id  BIGINT NOT NULL,
  sku_id    BIGINT NOT NULL,
  quantity  INT    NOT NULL,
  PRIMARY KEY (order_id, sku_id),
  CONSTRAINT ck_item_quantity CHECK (quantity > 0)
);

-- 库存流水：只插入，不修改，不删除
CREATE TABLE stock_movement (
  id              BIGINT PRIMARY KEY AUTO_INCREMENT,
  sku_id          BIGINT      NOT NULL,
  type            VARCHAR(16) NOT NULL,
  delta_on_hand   INT         NOT NULL,
  delta_reserved  INT         NOT NULL,
  order_id        BIGINT      NULL,
  remark          VARCHAR(255) NULL,
  created_at      DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  UNIQUE KEY uk_movement (order_id, sku_id, type),
  KEY idx_movement_sku (sku_id, id)
);

-- 入站消息
CREATE TABLE inbound_event (
  id                 BIGINT PRIMARY KEY AUTO_INCREMENT,
  shop_id            BIGINT       NOT NULL,
  event_id           VARCHAR(128) NOT NULL,
  type               VARCHAR(32)  NOT NULL,
  external_order_no  VARCHAR(64)  NOT NULL,
  source             VARCHAR(16)  NOT NULL,
  payload            JSON         NOT NULL,
  status             VARCHAR(16)  NOT NULL DEFAULT 'PENDING',
  attempts           INT          NOT NULL DEFAULT 0,
  next_retry_at      DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  last_error         VARCHAR(500) NULL,
  received_at        DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  processed_at       DATETIME(3)  NULL,
  UNIQUE KEY uk_event (shop_id, event_id),
  KEY idx_event_pick (status, next_retry_at)
);

-- 库存推送：每个“店铺 + SKU”只有一行，只关心最新版本
CREATE TABLE stock_sync (
  shop_id         BIGINT NOT NULL,
  sku_id          BIGINT NOT NULL,
  target_version  BIGINT NOT NULL,
  acked_version   BIGINT NOT NULL DEFAULT 0,
  attempts        INT    NOT NULL DEFAULT 0,
  next_retry_at   DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  lease_until     DATETIME(3) NULL,
  last_error      VARCHAR(500) NULL,
  PRIMARY KEY (shop_id, sku_id),
  KEY idx_sync_pick (next_retry_at)
);

-- 发货通知
CREATE TABLE shipment_task (
  order_id       BIGINT PRIMARY KEY,
  status         VARCHAR(16) NOT NULL DEFAULT 'PENDING',
  attempts       INT         NOT NULL DEFAULT 0,
  next_retry_at  DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  lease_until    DATETIME(3) NULL,
  last_error     VARCHAR(500) NULL,
  KEY idx_shipment_pick (status, next_retry_at)
);

CREATE TABLE recon_run (
  id           BIGINT PRIMARY KEY AUTO_INCREMENT,
  started_at   DATETIME(3) NOT NULL,
  finished_at  DATETIME(3) NULL,
  status       VARCHAR(16) NOT NULL
);

CREATE TABLE recon_issue (
  id              BIGINT PRIMARY KEY AUTO_INCREMENT,
  type            VARCHAR(40)  NOT NULL,
  ref_key         VARCHAR(160) NOT NULL,
  status          VARCHAR(16)  NOT NULL,
  detail          JSON         NOT NULL,
  last_seen_run   BIGINT       NULL,
  created_at      DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  resolved_at     DATETIME(3)  NULL,
  resolve_remark  VARCHAR(500) NULL,
  UNIQUE KEY uk_issue (type, ref_key),
  KEY idx_issue_status (status)
);
```

说明：

- `uk_movement` 是最后一道防线：即使代码有错，同一订单也不能对同一 SKU 锁定两次。`order_id` 为空的人工调整不受此约束影响。
- `recon_issue.status` 取值：`SUSPECT`（首次发现）、`AUTO_FIXED`、`OPEN`（等待人工）、`RESOLVED`。同一问题再次出现时复用原记录。
- v2 没有新增或修改任何表。Kafka 和 Redis 都不保存需要持久化的业务数据。

## 7. 订单状态机

状态：

- `NEW`：仅在事务内部短暂存在，提交后不允许出现
- `RESERVED`：已锁定库存
- `OUT_OF_STOCK`：缺货待处理
- `CANCELLED_EARLY`：取消消息先到，下单消息还没到
- `CANCELLED`：已取消
- `SHIPPED`：已发货

| 当前状态 | 收到下单 | 收到取消 | 内部操作：发货 |
|---|---|---|---|
| NEW | 库存足够 → RESERVED；不足 → OUT_OF_STOCK | → CANCELLED_EARLY | 拒绝 |
| CANCELLED_EARLY | 补全明细 → CANCELLED，**不动库存** | 忽略 | 拒绝 |
| RESERVED | 忽略 | 释放库存 → CANCELLED | 扣减库存 → SHIPPED |
| OUT_OF_STOCK | 忽略 | → CANCELLED，不动库存 | 拒绝 |
| CANCELLED | 忽略 | 忽略 | 拒绝 |
| SHIPPED | 忽略 | 保持 SHIPPED，生成人工工单 | 忽略 |

补充规则：

- 补货后，操作员可对 `OUT_OF_STOCK` 订单执行“重新分配”，库存足够则变为 `RESERVED`。
- 重复的下单消息如果内容与已有明细不同，不修改订单，生成人工工单。
- 状态变化只能经过 `OrderStateMachine`，其他代码不得直接修改 `status`。

## 8. 关键流程

### 8.1 接收消息

1. 校验请求，写入 `inbound_event`，`attempts = 0`，`next_retry_at = 当前时间 + 5 秒`（给 Kafka 路径留出处理时间）。
2. `(shop_id, event_id)` 已存在时，不重复写入，也不发 Kafka，同样返回 202。
3. 事务提交**之后**，异步把 `inbound_event.id` 发到 Kafka topic `inbound-events`，key 为 `{shop_id}:{external_order_no}`。Kafka 消息只带 id，不带业务数据，处理时一律从数据库读取，避免出现两份不一致的数据。
4. Kafka 发送失败只记日志和指标，不影响返回。这条消息 5 秒后会被扫表线程处理。
5. 立即返回，不在 HTTP 请求里处理业务。

配置项 `inbound.dispatch` 可取 `kafka`（默认）或 `polling`。`polling` 模式不发 Kafka，写入时 `next_retry_at = 当前时间`，全部由扫表线程处理，用于第 13 节的对比实验。

### 8.2 处理消息（一个事务内完成）

取消息有两个入口，取到之后的步骤完全相同：

- **Kafka 消费者**：只负责首次处理。按 id 加锁读取：`SELECT ... WHERE id = ? AND status = 'PENDING' AND attempts = 0 FOR UPDATE SKIP LOCKED`。取不到（已处理、正被处理或已进入重试）就直接确认这条 Kafka 消息。
- **扫表线程**：用 `SELECT ... WHERE status = 'PENDING' AND next_retry_at <= NOW(3) ... FOR UPDATE SKIP LOCKED` 取一条到期消息。它负责重试，也负责 Kafka 漏发或 Kafka 不可用的情况。Kafka 积压超过 5 秒时两条路径会同时处理，靠 `SKIP LOCKED` 和状态判断互不干扰。

之后：

1. 用 `INSERT ... ON DUPLICATE KEY UPDATE id = id` 确保订单行存在，新行状态为 `NEW`，再用 `SELECT ... FOR UPDATE` 锁住它。
2. 按状态机处理。
3. 需要锁定库存时：合并同一订单内重复的 SKU；**按 sku_id 升序**锁住库存行；全部足够才更新，任何一个不足则整单为 `OUT_OF_STOCK`，不做部分锁定。
4. 写流水，`inventory.version + 1`，把所有启用店铺在 `stock_sync` 中的 `target_version` 更新为新版本。
5. 消息标为 `DONE`，提交。
6. Kafka 消费者在数据库事务提交**之后**才提交 offset。如果在两者之间崩溃，消息会重新投递，此时状态已是 `DONE`，按上面的条件取不到，直接确认。

中途崩溃时整个事务回滚，消息仍是 `PENDING`，重启后会再次处理。

处理失败时先回滚，再用**另一个事务**增加 `attempts` 并设置指数退避时间，之后只由扫表线程重试。超过 8 次，或属于不可重试的错误（如 SKU 不存在），标为 `DEAD` 并生成人工工单。

**锁顺序统一为：消息 → 订单 → 库存（sku_id 升序）**。发生死锁时由 MySQL 回滚其中一方，按普通失败重试。

**关于 Kafka 分区**：同一订单的消息进入同一分区，由同一个消费者按顺序处理，可以减少同一订单行上的锁等待。这只是性能优化，**不是正确性依据**：扫表线程、重复消息以及平台本身的乱序，都会让同一订单的消息并发或乱序到达，正确性仍然依靠消息锁、订单锁和状态机。

注意：在 REPEATABLE READ 下，事务里的第一条普通 `SELECT` 会固定快照。拿到订单锁之前不要执行普通 `SELECT`，店铺、SKU 编码等信息在事务外先查好；读取库存一律用 `FOR UPDATE`，否则可能读到旧数据。

Kafka 发送、Redis 调用和平台接口一样都是外部调用，不得放在数据库事务中。

### 8.3 推送库存

推送的是**可用库存总数 + 版本号**，不是增减量，因此重复推送是安全的。

1. 短事务：领取 `acked_version < target_version` 且到期的行，写入 `lease_until`，提交。
2. 在同一次查询中读取最新的 `available` 和 `version`。
3. **限流**：调用前向 Redis 申请该店铺的令牌（Redisson `RRateLimiter`，所有实例共用一个额度，额度 = 平台限制 × 0.8）。拿不到令牌时清除租约，把 `next_retry_at` 设为稍后，不计入 `attempts`。
4. 在事务外调用平台接口，不能拿着数据库锁等网络。HTTP 调用在虚拟线程中执行；同时进行的调用数用信号量限制，因为调用结束后写回结果需要数据库连接，而连接池大小是固定的。
5. 成功：`acked_version = GREATEST(acked_version, 已推送版本)`，并清除租约。
6. 失败、超时或平台返回 429：退避后重试。
7. 进程崩溃：租约到期后由其他线程（可能在另一个实例上）重新领取。

平台只接受版本号大于等于当前版本的推送，旧数据不能覆盖新数据。

### 8.4 通知发货：处理“超时但其实成功了”

发货接口模拟为**不幂等**，重复调用会被模拟平台记为一次错误。

1. 本地发货与创建 `shipment_task` 在同一事务。
2. 同样使用租约和 8.3 的限流，在事务外调用平台。
3. 超时：状态改为 `UNKNOWN`，**不能直接重发**。
4. 平台返回 429：模拟平台在执行前就拒绝了请求，可以确定没有发货，直接改回 `PENDING` 重试，不进入 `UNKNOWN`。
5. 崩溃导致租约过期的任务，也按 `UNKNOWN` 处理，因为无法判断请求是否已发出。
6. 等待时间超过平台最大延迟后，先查询平台订单：已发货 → `CONFIRMED`；未发货 → 改回 `PENDING` 重试。

已知限制：如果请求延迟超过等待时间，仍有极小概率重复。把这个限制写进文档，不要声称完全避免。

### 8.5 自动对账

默认每 30 秒一次，实验时可手动触发。差异**连续两轮出现**才处理，避免把仍在处理中的数据当成错误。

每轮开始前用 Redisson 锁 `lock:recon` 尝试加锁（不等待，由看门狗续期）。拿不到说明其他实例正在对账，本轮跳过。**这把锁只是为了节省资源，不是正确性依据**：锁过期、Redis 故障都可能让两个实例同时对账，这时补发消息的 `event_id` 固定、工单有 `uk_issue` 唯一键，重复执行不会产生重复效果。Redis 不可用时，各实例照常对账。

对账拉取平台数据同样经过 8.3 的限流。

| 编号 | 发现的差异 | 处理 |
|---|---|---|
| R1 | 平台有订单，本地没有或只有 CANCELLED_EARLY | 自动补一条下单消息 |
| R2 | 平台已取消，本地是 RESERVED / OUT_OF_STOCK | 自动补一条取消消息 |
| R3 | 平台已取消，本地已发货 | 人工工单 |
| R4 | 平台库存与本地可用库存不同，且没有待推送任务 | 将 `acked_version` 置 0，重新推送 |
| R5 | 库存与流水累计不一致 | **只报警，绝不自动修改** |
| R6 | 本地已确认发货，平台显示未发货 | 人工工单 |

- 补消息必须走 8.1 的入口，`event_id` 为 `recon:{订单号}:{类型}`，不允许对账代码直接改订单或库存。
- 平台有、本地没有，且平台状态已取消时，依次补下单和取消两条消息，顺序错乱也没关系。
- 补发消息处理完后差异仍存在，转人工工单。
- R5 在一个一致性快照事务中查询，避免误报。

### 8.6 多实例与组件故障

两个 server 实例运行相同的代码，都运行 Kafka 消费者、扫表线程、出站线程和对账任务。

| 停掉的组件 | 会发生什么 | 为什么数据仍然正确 |
|---|---|---|
| 一个 server 实例 | Nginx 把请求转给另一个实例；Kafka 分区重新分配；该实例持有的租约到期后被另一个实例领取 | 未提交的事务回滚，消息仍是 `PENDING`；发货租约过期按 `UNKNOWN` 处理 |
| 全部 server 实例 | 入站请求失败 | 已写入的消息不丢；这段时间平台发出的消息如何处理见 14.4 第 2 条 |
| Kafka | 入站接口照常写库并返回 202，发送失败；扫表线程 5 秒后处理 | `inbound_event` 是唯一可靠记录 |
| Redis | 限流降级为每个实例的本地令牌桶（总额度 ÷ 实例数）；对账锁失效，各实例都对账；已登录用户需要重新登录，期间页面不能操作 | 三处用途都不影响库存和订单数据 |

Nginx 默认不会把失败的 POST 请求重试到另一个实例，因为 POST 可能不幂等。入站接口按 `(shop_id, event_id)` 幂等，所以只对这个路径开启 `proxy_next_upstream ... non_idempotent`；发货、库存调整等其他 POST 不开启。

Nginx 是单点，实验中不停止它，这个限制写进文档。

## 9. 模拟平台

独立的 Spring Boot 进程，数据放内存。实验中会停掉 server 实例、Kafka 和 Redis，不会停掉模拟平台、MySQL 和 Nginx。

```text
POST /sim/scenarios                                  启动实验
PUT  /sim/faults                                     调整故障率
GET  /sim/stats                                      发送、丢弃、重复发货、超限请求等计数
GET  /platform/shops/{shop}/orders?updatedAfter=&cursor=   分页查询订单
GET  /platform/shops/{shop}/orders/{orderNo}
POST /platform/shops/{shop}/orders/{orderNo}/ship    不幂等
PUT  /platform/shops/{shop}/stocks/{sku}             {available, version}
GET  /platform/shops/{shop}/stocks
```

故障参数：

| 参数 | 含义 |
|---|---|
| duplicateRate | 同一消息重复发送；其中一部分使用新的 event_id |
| reorderRate | 打乱顺序，包括取消先于下单 |
| dropRate | 消息永远不发送 |
| timeoutBeforeRate | 没有执行，直接超时 |
| timeoutAfterRate | 已执行成功，但响应超时 |
| maxDelayMs | 最大延迟 |
| rateLimitQps | 每个店铺每秒允许的 `/platform` 请求数，超过返回 429，且**不执行**请求 |

平台订单数据始终完整保存，只有**消息**会丢，因此对账能以平台订单为准。模拟平台接单时不自行扣减展示库存，只等待本系统推送。

固定 `seed` 能复现相同的订单和故障安排，但不能固定线程的执行先后。因此“哪个订单抢到库存”可能每次不同，而第 10 节的不变量必须每次都成立。

## 10. 不变量：项目是否正确的唯一标准

任何时刻（在一致性快照中检查）：

- **I1** 每个“店铺 + 平台订单号”最多一条订单，每个“订单 + SKU”最多一条 RESERVE 流水
- **I2** 每个 SKU：流水 `delta_on_hand` 之和等于 `on_hand`，`delta_reserved` 之和等于 `reserved`
- **I3** `0 <= reserved <= on_hand`
- **I4** 每个 SKU 的 `reserved` 等于所有 RESERVED 订单中该 SKU 的数量之和
- **I5** 已提交的数据中没有 NEW 状态的订单

故障停止、待处理任务清空、并完成至少三轮对账后：

- **I6** 平台的每一个订单在本地都有对应记录
- **I7** 平台已取消的订单，在本地为 CANCELLED，或为 SHIPPED 且有人工工单
- **I8** 每个启用店铺展示的库存等于本地 `available`
- **I9** 没有长期卡在 PENDING 或 UNKNOWN 的任务；DEAD 消息都有人工工单

不变量检查器放在 `experiment`，直接用 SQL 和平台接口验证，**不得复用 server 的业务代码**，否则同一个错误会同时骗过两边。

Kafka 和 Redis 中的数据不在不变量检查范围内，检查器不读取它们。

## 11. 后端接口与页面

```text
POST /api/inbound/shops/{shopCode}/events
GET  /api/inventory
GET  /api/inventory/{sku}/movements
POST /api/inventory/{sku}/adjust
GET  /api/orders
POST /api/orders/{id}/ship
POST /api/orders/{id}/allocate
GET  /api/issues
POST /api/issues/{id}/resolve
POST /api/recon/runs
GET  /api/recon/runs
```

入站消息示例：

```json
{
  "eventId": "evt-10001",
  "type": "ORDER_CREATED",
  "externalOrderNo": "A-20001",
  "occurredAt": "2026-12-16T10:00:00.000Z",
  "items": [{ "sku": "SKU-001", "quantity": 2 }]
}
```

`type` 为 `ORDER_CREATED` 或 `ORDER_CANCELLED`，取消消息不含 `items`。

页面：

1. **库存**：实际、锁定、可用数量，各店铺同步状态；点开 SKU 查看时间线
2. **订单**：筛选、详情、发货、重新分配
3. **差异处理**：自动修复记录与人工工单
4. **故障实验台**：调故障率、启动实验、实时查看不变量结果

登录使用 Spring Security，会话通过 Spring Session 存在 Redis 中，因为同一个用户的请求会被 Nginx 分到不同实例。

停止服务的演示使用脚本 `scripts/crash-demo.sh`（执行 `docker compose kill` 停掉指定的 server 实例、Kafka 或 Redis，再重启）。不要让网页获得控制 Docker 的权限。

### 11.1 监控

每个实例通过 `/actuator/prometheus` 暴露指标，这个路径不经过 Nginx 对外开放。Grafana 面板配置以文件形式放在 `deploy/`，随 Compose 一起启动。监控只在 Grafana 中查看，不在本系统前端重做。

需要的指标：

- 入站：接收数、Kafka 发送失败数、从接收到 `DONE` 的耗时、`PENDING` 积压、`DEAD` 数、死锁重试数、Kafka 消费延迟（lag）
- 出站：待推送行数、推送耗时、429 次数、因限流推迟的次数、`UNKNOWN` 发货任务数
- 对账：每轮耗时、各规则发现的差异数、因没拿到锁而跳过的轮数

## 12. 里程碑

每个里程碑完成后停下，由我验收再继续。（2026-12-19 双项目同步排期约定：为紧跟主项目 `recruit-rag-platform` 实现「昨日新学技术栈 → 今日实战复习」，M0/M1/M2 与 M4/M7 按波次穿插推进，但每个里程碑的验收标准、笔记和 5 个面试追问保持完全不变。）

总工期 **47 天**：41 个工作日 + 6 个复盘日（每周一：第 10、17、24、31、38、45 天，严格比主项目复盘日晚 1 天），另留春节前 2 天可选缓冲（2027-02-04 ～ 02-05）。原 68 天排期为独立零基础估算（多计约 60 小时零基础学 Spring 和前端时间）；双项目同步后共享技术栈已在前一天于主项目学完，本项目每天投入约 3.5～4.5 小时（两项目合计 10～12 小时）。每一天的具体内容见 `DAILY-PLAN.md`（不进 Git）及上级目录 `SYNC-SCHEDULE.md`。

| 里程碑 | 内容 | 验收标准 | 排期（双项目同步 47 天版） |
|---|---|---|---|
| M0 | 仓库、Compose（MySQL）、Flyway、CI、版本 ADR | 一条命令启动，CI 通过 | 第 1、4～5 天（第 5 天验收） |
| M1 | 库存、流水、状态机、行锁与并发 | 状态表每一格都有测试；10 件库存并发 100 单，正好 10 单 RESERVED | 第 2～3、6、8、11、13 天（第 13 天验收） |
| M2 | 入站消息（扫表方式与失败退避）、模拟平台的重复与乱序、不变量 I1～I5 | 1000 条消息，I1～I5 全部通过 | 第 7、9、12、14～15 天（第 15 天验收） |
| M3 | Kafka 分发、两个 server 实例 + Nginx | 1000 条消息，运行中停掉 Kafka 30 秒、停掉一个实例，I1～I5 全部通过；给出同一 seed 下扫表与 Kafka 两种方式的延迟实测值 | 第 15～16、18 天（第 18 天验收） |
| M4 | 推送库存、发货通知、超时、崩溃恢复、Redis 全局限流、虚拟线程 | 运行中多次强制停止 server 实例，恢复后 I1～I5 通过，且所有发货任务得到确认；给出 Redis 共享限流与各实例独立限流两种情况下的 429 次数实测值；停掉 Redis 30 秒期间降级为本地限流，I1～I5 仍通过 | 第 19～20、22～23、27 天（第 27 天验收） |
| M5 | 消息丢失与自动对账、Redisson 对账锁、不变量 I6～I9 | 丢失率 5%，两个实例同时运行，运行中停掉 Redis 30 秒，最终 I1～I9 通过 | 第 28～30、32～34 天（第 34 天验收） |
| M6 | 监控：Micrometer、Prometheus、Grafana | 一条命令启动后，Grafana 中能看到 11.1 列出的全部指标；停掉 Kafka 时能在面板上看到积压上升和恢复 | 第 35～36 天（第 36 天验收） |
| M7 | 前端与登录：Spring Security + Redis Session、库存、时间线、订单、差异页面、故障实验台 | 能在页面上看懂一笔订单的全过程；查看者只能看，操作员才能操作；登录后请求落到任一实例都有效 | 前半段第 21、24～26 天；后半段第 37、39 天（第 39 天验收） |
| M8 | 对照实验、性能对比、5-seed 报告、部署、README | 见第 13 节 | 第 40～45 天（第 45 天验收） |
| 演示与最终验收 | 演示彩排、模拟面试、正式录屏与完成标准逐条核对 | 7 条完成标准全部有证据 | 第 46～47 天（第 47 天验收） |
| 可选缓冲 | 吸收小幅延期（春节前） | — | 2027-02-04 ～ 02-05（2 天） |

排期规则：

- M1 包含你自己写 `OrderStateMachine`（第 2 天）、`ReservationService`（第 11 天）和我审查的时间。
- 后端在第 34 天（M5 验收）全部完成。从这时起可以先写简历的后端部分，数字只用 M3～M5 验收时的实测结果。
- 复盘日（每周一，严格比主项目晚 1 天）先补落下的内容，再做 ADR 或少量新内容，也要有提交。
- 若主项目某个共享技术栈日延期，本项目对应次日复现日同步顺延；延期超 2 天启用缓冲，不从计划里删核心功能。
- 2026-12-19 调整将 M7 拆为前半段（Security+Session、骨架、库存/登录/时间线/订单页，紧跟主项目前端次日复现）与后半段（差异页、故障实验台，紧接 M5/M6 完工），设计、数据表、不变量与功能均**零删减**。

可选扩展，M8 完成后再考虑：

- 接入一个真实电商平台的测试店铺

## 13. 最终实验

固定参数：至少 5 个不同 seed；每次 10000 条消息；3 个店铺、50 个 SKU；重复率 10%、乱序率 10%、丢失率 2%、两类超时各 3%；两个 server 实例；平台限流值在 M4 实测后确定，写进报告。

运行中的故障：每次停掉一个 server 实例，共 3 次；同时停掉两个实例 1 次；停掉 Kafka 30 秒 1 次；停掉 Redis 30 秒 1 次。

对照组是**新手常见的正常写法**：先查库存再更新、只按 event_id 去重、超时直接重试、没有对账。不能故意写错来制造差距。对照组放在 `experiment`，不进入 `server`。

另做两组性能对比（同一 seed、同一台机器、不注入停机故障）：

- **入站分发**：`polling` 与 `kafka` 两种模式，比较消息从接收到 `DONE` 的 p50/p99 耗时、吞吐量、MySQL 每秒查询数。
- **限流**：Redis 共享限流与各实例独立限流，比较 429 次数和全部库存推送完成所需时间。

报告由程序生成到 `docs/reports/`，包含参数、seed、机器配置、每条不变量的结果、两组的错误数、恢复到一致所用的时间，以及上面两组性能对比。**所有数字必须来自实际运行，失败的结果也要保留。**

## 14. 设计取舍与变更记录

### 14.1 v2 相对 v1 的变更

1. 入站消息增加 Kafka 分发，保留数据库表作为唯一可靠记录，扫表线程改为负责重试和补偿（8.1、8.2）。
2. 部署两个 server 实例，前面加 Nginx（8.6）。
3. 引入 Redis，只用于三处：平台接口全局限流、对账锁、登录会话（14.2）。
4. 模拟平台增加 `rateLimitQps` 故障参数和 429 响应（第 9 节）。
5. 出站 HTTP 调用使用虚拟线程（8.3）。
6. 增加 Prometheus + Grafana 监控（11.1）。
7. 最终实验增加停掉 Kafka、Redis 和多实例的故障，以及两组性能对比（第 13 节）。
8. 工期改为 60 天；前端里程碑合并后移；里程碑重新编号为 M0～M8（第 12 节）。
9. 数据表、状态机、不变量、对账规则、对照组均**没有改动**。
10. 学员决定复盘日另加：总工期改为 68 天（59 个工作日 + 9 个复盘日），每天约 5 小时（第 12 节）。
11. **2026-12-19 双项目同步排期更新（仅调第 12 节日程，核心设计/数据表/状态机/不变量/实验均未改动）**：为配合主项目 `recruit-rag-platform` 实现「前一天主项目新学技术栈 → 次日本项目实战复习」，总工期压至 **47 天**（41 工作日 + 6 个错开 1 天的复盘日，另留 2 天春节前可选缓冲），M0/M1/M2 与 M4/M7 按共享技术栈波次穿插推进，全部验收标准一项不减。

### 14.2 Redis 的三处用途

| 用途 | 为什么需要 Redis | Redis 不可用时 |
|---|---|---|
| 平台接口全局限流 | 平台按店铺限制调用频率，两个实例各自用本地限流器会加倍超限 | 每个实例用本地令牌桶，额度为总额度 ÷ 实例数 |
| 对账锁 | 两个实例都有定时任务，同时对账会浪费平台调用额度 | 各实例都对账，靠幂等保证结果正确 |
| 登录会话 | 同一个用户的请求会落到不同实例 | 需要重新登录，后台任务不受影响 |

### 14.3 故意不做的事及理由

- **Redis 预扣库存**：本系统的超额订单只在平台展示延迟时出现，数量少。预扣节省的只是“注定失败的订单”等待库存行锁的时间，而一条普通读就能做到同样的预检；多一份库存副本还要额外处理 Redis 与 MySQL 不一致。成本大于收益。
- **拆微服务 / Spring Cloud**：一条消息要在同一事务里修改订单、库存、流水和同步标记。拆成服务后要引入分布式事务（如 Seata、TCC），复杂度大幅上升；而单服务多实例已经可以水平扩展处理线程。
- **库存推送走 Kafka**：推送只关心最新版本，`stock_sync` 每个“店铺 + SKU”一行，新版本覆盖旧版本，天然合并。放进 Kafka 会排队推送大量过期版本，还要额外处理乱序。
- **发货通知走 Kafka**：发货接口不幂等，关键是“超时后先查询再决定是否重试”。Kafka 的重新投递反而增加重复发货的风险；租约和 `UNKNOWN` 状态用数据库表更容易表达。
- **Elasticsearch**：订单查询量小，MySQL 索引足够。

### 14.4 仍待确认的问题（v2 未改动）

1. 8.2 第 4 步先锁库存、再更新 `stock_sync`；8.3 先领取 `stock_sync`、再读库存。如果 8.3 读库存时加了 `FOR UPDATE`，两条路径的加锁顺序相反，与“锁顺序统一”冲突。需要明确 8.3 读库存是否使用不加锁的一致性读。
2. 全部 server 实例都停止时，模拟平台推送消息失败后是重试还是丢弃，v1 没有规定。如果丢弃，就等同于消息丢失，由对账补回。
3. `AGENTS.md` 写的设计文档路径是 `docs/DESIGN.md`，实际文件在仓库根目录。计划在第 1 天移到 `docs/`。
4. 故障实验台要“实时查看不变量结果”，但不变量检查器在 `experiment` 模块，第 11 节没有给前端取结果的接口。需要明确结果由谁提供、经过哪个接口。
