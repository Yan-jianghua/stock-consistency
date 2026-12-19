# ADR 0001：技术版本选定

- 状态：已接受（标“待实测”的几项，到对应那天用 Testcontainers 实测后改为“已实测”）
- 日期：2026-12-19

## 背景

DESIGN.md 第 2 节要求：Spring Boot 与主项目同一大版本；开工前确认 MyBatis-Plus、Flyway、Spring for Apache Kafka、Redisson、Spring Session 与所选 Spring Boot 版本兼容，并记录包括 Kafka、Redis 在内的最终版本号。

## 决定

| 部分 | 版本 | 来源 |
|---|---|---|
| JDK | 21 | 本机已装，DESIGN.md 指定 |
| Spring Boot | 4.1.3 | 与主项目完全一致 |
| Spring Framework | 7.0.11 | Spring Boot 4.1.3 管理 |
| MyBatis-Plus | 3.5.19（`mybatis-plus-spring-boot4-starter`） | 自己指定 |
| Flyway | 12.4.0（`spring-boot-starter-flyway` + `flyway-mysql`） | Spring Boot 4.1.3 管理 |
| MySQL 驱动 | 26.10.0（`mysql-connector-j`） | Spring Boot 4.1.3 管理 |
| Spring for Apache Kafka | 4.1.3 | Spring Boot 4.1.3 管理 |
| Kafka 客户端 | 4.2.2 | Spring Boot 4.1.3 管理 |
| Spring Session | 4.1.2 | Spring Boot 4.1.3 管理 |
| Spring Data Redis | 4.1.3 | Spring Boot 4.1.3 管理 |
| Redisson | 4.9.0（`redisson-spring-boot-starter`，换用 `redisson-spring-data-41`） | 自己指定 |
| Testcontainers | 2.0.5 | Spring Boot 4.1.3 管理 |
| JUnit Jupiter / AssertJ | 6.0.3 / 3.27.7 | Spring Boot 4.1.3 管理 |
| MySQL 镜像 | `mysql:8.4.13` | 8.4 是长期支持版，DESIGN.md 指定 8.4 |
| Kafka 镜像 | `apache/kafka:4.2.2` | 与 Kafka 客户端版本一致，KRaft 模式 |
| Redis 镜像 | `redis:8.12.2` | 写 ADR 时的最新稳定版 |

原则：Spring Boot 管理了版本的依赖，一律不自己写版本号；只有 Boot 不管理的（MyBatis-Plus、Redisson）才在父 pom 里指定。

## 核对过程

1. 主项目的 `pom.xml` 里 `spring-boot-starter-parent` 是 4.1.3。Maven Central 上 4.x 最新是 4.2.0，选 4.1.3：和主项目一致，第三方库适配它的时间也更长。
2. 读 `spring-boot-dependencies-4.1.3.pom` 的 `<properties>`，得到上表中“Spring Boot 4.1.3 管理”的各个版本。
3. MyBatis-Plus：Maven Central 上有专门的 `mybatis-plus-spring-boot4-starter` 3.5.19，它的 pom 基于 Spring Boot 4.1.0 构建，与 4.1.3 同属 4.1 系列。
4. Redisson：`redisson-spring-boot-starter` 4.9.0 基于 Spring Boot 4.2.0 构建，默认带 `redisson-spring-data-42`（对应 Spring Data Redis 4.2）。我们的 Spring Boot 4.1.3 管理的是 Spring Data Redis 4.1.3，所以按 Redisson 的说明排除 `redisson-spring-data-42`、换成 `redisson-spring-data-41`（4.9.0，基于 Spring Data Redis 4.1.0）。
5. 镜像版本来自 Docker Hub 的标签列表。

## 待实测

| 项目 | 哪天实测 |
|---|---|
| Flyway 12.4 + MySQL 8.4.13 建表 | 第 5 天 |
| MyBatis-Plus 3.5.19 在 Boot 4.1.3 下启动和查询 | 第 6 天 |
| Spring Kafka 4.1.3 + `apache/kafka:4.2.2` | 第 15 天 |
| Redisson 4.9.0（spring-data-41）+ `redis:8.12.2` | 第 20 天 |
| Spring Session + Redis | 第 21 天 |

实测不通过时，在这份 ADR 里补一条“变更”记录，写明换成哪个版本、为什么，不直接改上表。

## 后果

- 好处：版本集中由 Spring Boot 管理，升级时只改父 pom 的一个版本号。
- 代价：Spring Boot 4 比较新，网上的教程大多基于 Boot 3（例如 Boot 4 里 Web 起步依赖叫 `spring-boot-starter-webmvc`，Flyway 要用 `spring-boot-starter-flyway`），遇到问题要以官方文档为准。