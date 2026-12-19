# 多平台库存一致性与自动对账系统：设计文档

代号：`stock-consistency`（可自行改名）

## 1. 要解决的问题

一个卖家在多个电商平台开店，共用一批库存。平台推来的订单消息会重复、乱序、丢失，调用平台接口会超时，本系统也可能中途崩溃。

**目标：在这些故障下，库存最终仍然正确，并且能用可重复运行的测试证明。**

### 做什么

- 接收多个店铺的下单、取消消息，正确锁定和释放库存
- 把可用库存推送回各平台
- 自动发现并修复差异，修不了的转人工
- 提供可注入故障的模拟平台，以及自动检查结果的程序
- 提供 Web 页面查看库存、订单、差异和实验结果

### 不做什么

- 不做商城、购物车、支付、优惠券、退货退款
- 不拆微服务，业务只有一个 server
- 不用 Redis、Elasticsearch、Kubernetes
- 初期不用 RabbitMQ，数据库任务表已能满足可靠性要求（见第 12 节）
- 不承诺“绝不超卖”。平台展示的库存有延迟，仍可能收到超额订单。系统保证的是**不把同一件货分配两次**，超额订单标为缺货待处理

## 2. 技术栈

| 部分 | 选型 |
|---|---|
| 后端 | JDK 21、Spring Boot（与主项目同一大版本）、MyBatis-Plus、Flyway、Maven |
| 数据库 | MySQL 8.4，隔离级别 REPEATABLE READ |
| 前端 | React、TypeScript、Vite、Ant Design |
| 测试 | JUnit、AssertJ、Testcontainers（使用真实 MySQL，不用 H2 代替） |
| 部署 | Docker Compose、GitHub Actions |

开始前先确认 MyBatis-Plus、Flyway 与所选 Spring Boot 版本兼容，把最终版本号写进 `docs/adr/0001-versions.md`。

## 3. 仓库结构

```text
stock-consistency/
├── CLAUDE.md
├── compose.yaml
├── docs/
│   ├── DESIGN.md
│   ├── adr/            # 技术决策记录
│   ├── notes/          # 每个里程碑的讲解笔记
│   └── reports/        # 实验报告（由程序生成）
├── server/             # 核心业务服务
├── simulator/          # 模拟电商平台，独立进程
├── experiment/         # 压测、不变量检查、对照组
└── web/                # React 前端
```

`server` 内按业务分包：`order`、`inventory`、`inbound`、`outbound`、`recon`、`common`。

## 4. 整体流程

```text
模拟平台 ──消息──> 入站接口 ──> inbound_event 表 ──> 处理线程
                                                      │ 同一个事务
                                                      ├─ 订单状态变化
                                                      ├─ 库存变化 + 流水
                                                      └─ 标记需要同步的店铺
模拟平台 <──推送可用库存 / 通知发货── 出站线程 <────────┘

对账任务：定时拉取平台数据 ──比对──> 自动修复，或生成人工工单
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

1. 校验请求，写入 `inbound_event`。
2. `(shop_id, event_id)` 已存在时，不重复写入，同样返回 202。
3. 立即返回，不在 HTTP 请求里处理业务。

### 8.2 处理消息（一个事务内完成）

1. 用 `SELECT ... FOR UPDATE SKIP LOCKED` 取一条到期的 `PENDING` 消息。
2. 用 `INSERT ... ON DUPLICATE KEY UPDATE id = id` 确保订单行存在，新行状态为 `NEW`，再用 `SELECT ... FOR UPDATE` 锁住它。
3. 按状态机处理。
4. 需要锁定库存时：合并同一订单内重复的 SKU；**按 sku_id 升序**锁住库存行；全部足够才更新，任何一个不足则整单为 `OUT_OF_STOCK`，不做部分锁定。
5. 写流水，`inventory.version + 1`，把所有启用店铺在 `stock_sync` 中的 `target_version` 更新为新版本。
6. 消息标为 `DONE`，提交。

中途崩溃时整个事务回滚，消息仍是 `PENDING`，重启后会再次处理。

处理失败时先回滚，再用**另一个事务**增加 `attempts` 并设置指数退避时间。超过 8 次，或属于不可重试的错误（如 SKU 不存在），标为 `DEAD` 并生成人工工单。

**锁顺序统一为：消息 → 订单 → 库存（sku_id 升序）**。发生死锁时由 MySQL 回滚其中一方，按普通失败重试。

注意：在 REPEATABLE READ 下，事务里的第一条普通 `SELECT` 会固定快照。拿到订单锁之前不要执行普通 `SELECT`，店铺、SKU 编码等信息在事务外先查好；读取库存一律用 `FOR UPDATE`，否则可能读到旧数据。

### 8.3 推送库存

推送的是**可用库存总数 + 版本号**，不是增减量，因此重复推送是安全的。

1. 短事务：领取 `acked_version < target_version` 且到期的行，写入 `lease_until`，提交。
2. 在同一次查询中读取最新的 `available` 和 `version`。
3. 在事务外调用平台接口，不能拿着数据库锁等网络。
4. 成功：`acked_version = GREATEST(acked_version, 已推送版本)`，并清除租约。
5. 失败或超时：退避后重试。
6. 进程崩溃：租约到期后由其他线程重新领取。

平台只接受版本号大于等于当前版本的推送，旧数据不能覆盖新数据。

### 8.4 通知发货：处理“超时但其实成功了”

发货接口模拟为**不幂等**，重复调用会被模拟平台记为一次错误。

1. 本地发货与创建 `shipment_task` 在同一事务。
2. 同样使用租约，在事务外调用平台。
3. 超时：状态改为 `UNKNOWN`，**不能直接重发**。
4. 崩溃导致租约过期的任务，也按 `UNKNOWN` 处理，因为无法判断请求是否已发出。
5. 等待时间超过平台最大延迟后，先查询平台订单：已发货 → `CONFIRMED`；未发货 → 改回 `PENDING` 重试。

已知限制：如果请求延迟超过等待时间，仍有极小概率重复。把这个限制写进文档，不要声称完全避免。

### 8.5 自动对账

默认每 30 秒一次，实验时可手动触发。差异**连续两轮出现**才处理，避免把仍在处理中的数据当成错误。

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

## 9. 模拟平台

独立的 Spring Boot 进程，数据放内存。实验中只会停掉 `server`，不会停掉模拟平台。

```text
POST /sim/scenarios                                  启动实验
PUT  /sim/faults                                     调整故障率
GET  /sim/stats                                      发送、丢弃、重复发货等计数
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

停止服务的演示使用脚本 `scripts/crash-demo.sh`（执行 `docker compose kill server`，再重启）。不要让网页获得控制 Docker 的权限。

## 12. 里程碑

每个里程碑完成后停下，由我验收再继续。时间按每天约 2 小时估算。

| 里程碑 | 内容 | 验收标准 | 估计 |
|---|---|---|---|
| M0 | 仓库、Compose、Flyway、CI | 一条命令启动，CI 通过 | 2 天 |
| M1 | 库存、流水、状态机 | 状态表每一格都有测试；10 件库存并发 100 单，正好 10 单 RESERVED | 1 周 |
| M2 | 入站消息、模拟平台的重复与乱序 | 1000 条消息，I1～I5 全部通过 | 1 周 |
| M3 | 前端：库存、时间线、订单 | 能在页面上看懂一笔订单的全过程 | 1 周 |
| M4 | 推送库存、发货通知、超时、崩溃恢复 | 运行中多次强制停止 server，恢复后 I1～I5 通过，且所有发货任务得到确认 | 1 周 |
| M5 | 消息丢失与自动对账 | 丢失率 5%，最终 I1～I9 通过 | 1 周 |
| M6 | 差异页面、故障实验台、登录 | 查看者只能看，操作员才能操作 | 1 周 |
| M7 | 对照实验、报告、部署 | 见第 13 节 | 1 周 |

可选扩展，M7 完成后再考虑：

- 将任务分发改为 RabbitMQ，保留数据库任务表，并写 ADR 比较两种方案
- 接入一个真实电商平台的测试店铺

## 13. 最终实验

固定参数：至少 5 个不同 seed；每次 10000 条消息；3 个店铺、50 个 SKU；重复率 10%、乱序率 10%、丢失率 2%、两类超时各 3%；运行中强制停止 server 3 次。

对照组是**新手常见的正常写法**：先查库存再更新、只按 event_id 去重、超时直接重试、没有对账。不能故意写错来制造差距。对照组放在 `experiment`，不进入 `server`。

报告由程序生成到 `docs/reports/`，包含参数、seed、机器配置、每条不变量的结果、两组的错误数、恢复到一致所用的时间。**所有数字必须来自实际运行，失败的结果也要保留。**
