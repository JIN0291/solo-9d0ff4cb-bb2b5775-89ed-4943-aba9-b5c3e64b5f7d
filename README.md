# 配送日报报表 API（按件数 → 按重量，口径可切换）

FastAPI + PostgreSQL 实现的配送日报服务。口径（metric）可在 **按件数** 与
**按重量(kg)** 之间发布新版本；查询在**受理时即锁定口径**，排队等连接期间
即使发布新版，也按受理时的旧口径执行。

## 本次优化：每条物理连接只准备一次报表语句

早班调度员来回切换件数/重量口径时，旧实现每切一次口径就要
`DEALLOCATE ALL` + 按版本名重新 `PREPARE`。优化后：

| 约束 | 实现 |
| --- | --- |
| 每条 PostgreSQL 物理连接只 `PREPARE` 一次报表语句 | 语句使用稳定名 `report_daily(text, text)`（`$1`=站点，`$2`=指标），与口径版本号无关；`PooledConnection.report_statement` 记录是否已准备，`prepares` 只在首次准备时 +1 |
| 切换口径/版本后继续复用同一条语句 | 切口径只改变 `EXECUTE report_daily('<站点>', '<metric>')` 的 `$2` 字面量；健康连接上不再 DEALLOCATE / REPREPARE，响应 `prepared_statement_reused=true`、`prepares_on_connection` 恒为 1 |
| 换了物理连接才重新准备 | 池固定 2 条连接；首次打开、或报错后用同一 `conn_no` 重开的新后端，簿记清零，首次报表再 PREPARE 一次（响应里 `backend_pid` 变化可辨） |
| 每次只做所选指标的聚合 | 语句为 `CASE $2 WHEN 'piece_count' THEN count(*)::numeric WHEN 'total_weight_kg' THEN coalesce(sum(weight_kg),0)::numeric ...`；SQL 级 EXECUTE 以字面量传参，规划器按本次值折叠出只含所选聚合的计划 |
| 件数查询不取重量列，小站只扫原有站点索引 | 每条池连接设置 `plan_cache_mode=force_custom_plan`：站点数据高度倾斜（大站 1 万行 vs 小站 2~3 行），避免预备语句执行多次后服务端切到通用计划（`$1/$2`、需同时服务重量分支而退化为带 `weight_kg` 的 Index Scan）。定制计划下小站件数是 `Index Only Scan using idx_waybills_site`（`Output: site_code`，不访问 `weight_kg`） |
| 受理时认定口径，排队换版不影响在途查询 | `GET /reports/daily` 在获取连接**之前**抓取不可变 `Caliber` 快照 |
| 池里只有两条连接，超出排队 | `app/pool.py` 固定 `size=2`，第三条请求在 `asyncio.Queue` 上 FIFO 等待 |
| 旧版在跑时新版可用空闲连接 | 两条连接相互独立，发布口径不影响已借出的连接；新请求直接取空闲连接 |
| 报错返回错误且池恢复可用名额 | 异常上抛为 HTTP 500；`finally` 中关闭坏连接并用**同一 conn_no 重开**，随后请求照常 |
| 计数/复用标志反映数据库实况 | `prepares_on_connection` / `executions_on_connection` 是该物理连接上实际发出的 PREPARE/报表 EXECUTE 计数；`GET /debug/pool` 直接读服务端 `pg_prepared_statements` 交叉核对，每连接恒为 `['report_daily']` |
| 样例查询可持连接延时 | `?delay_ms=` 在持有连接时执行 `pg_sleep`，用于复现排队 |

> 为什么需要 `force_custom_plan`：同一条 SQL 预备语句在会话内被反复 EXECUTE 后，
> PostgreSQL 的 plancache 在自动模式下可能改用**通用计划**（参数保持 `$1/$2`）。
> 本语句的通用计划必须同时覆盖件数与重量两个分支，扫描节点会带上 `weight_kg`，
> 小站件数也就无法保持纯站点索引的 Index Only Scan；而站点分布严重倾斜，
> 定制计划的成本优势明显。设置该 GUC 后每次 EXECUTE 都按实际指标/站点生成
> 折叠的定制计划——PREPARE 仍然每连接只有一次，复用的是同一条预备语句。

口径本身落库在 `report_calibers` 表，每次发布 `version + 1`，重启后从库里
读取当前版本。

## 大小站混合样本

启动时自动建表并写入 **10014 条**运单（幂等，`ON CONFLICT DO NOTHING`），
播种后执行 `ANALYZE waybills`：

| 站点 | 件数 | 重量合计 (kg) | 角色 |
| --- | --- | --- | --- |
| `BIG` | 10000 | 128750.000 | 大型枢纽站（占全表 99.86%，件数/重量计划均为 Seq Scan，规划器的正确选择） |
| `SHA` | 4 | 51.500 | 原始样例站（保持不变） |
| `BJ` | 3 | 26.500 | 原始样例站 |
| `SML` | 3 | 7.750 | 小站（计划核对主样本） |
| `GZ` | 2 | 41.500 | 原始样例站 |
| `TINY` | 2 | 11.000 | 微型站 |

索引沿用原有的 `idx_waybills_site ON waybills(site_code)`，未新增覆盖索引。

实测执行计划（`EXPLAIN (ANALYZE, BUFFERS, VERBOSE)`，VACUUM 后）：

```text
-- SML / TINY / SHA，piece_count：只扫原有站点索引（Index Only Scan）
Aggregate  Output: (count(*))::numeric
  -> Index Only Scan using idx_waybills_site on public.waybills
       Output: site_code
       Index Cond: (waybills.site_code = 'SML'::text)
       Heap Fetches: 0

-- SML，total_weight_kg：同一站点索引 + 取重量列聚合
Aggregate  Output: COALESCE(sum(weight_kg), '0'::numeric)
  -> Index Scan using idx_waybills_site on public.waybills
       Output: id, waybill_no, site_code, weight_kg, created_at
       Index Cond: (waybills.site_code = 'SML'::text)

-- BIG，piece_count：大站占表绝大多数，规划器选 Seq Scan（值仍为 10000）
Aggregate  Output: (count(*))::numeric
  -> Seq Scan on public.waybills
       Filter: (waybills.site_code = 'BIG'::text)
       Rows Removed by Filter: 14
```

## 用 Docker Compose 启动

```bash
docker compose up --build
# API:   http://localhost:8000
# 文档:  http://localhost:8000/docs   （Swagger UI，可直接 Try it out）
# PostgreSQL 映射到宿主机 55432（镜像 postgres:15）
```

启动时自动建表并写入上述混合样本和两个初始口径（v1 按件数、v2 按重量）。
`db` 带 `pg_isready` 健康检查，`api` 等待 `service_healthy` 后启动。

## 接口

| 方法/路径 | 说明 |
| --- | --- |
| `GET /health` | 健康检查 |
| `GET /waybills` | 全部内置运单样例（10014 行）；可选 `?site_code=SML` 只看某站 |
| `GET /calibers/current` | 当前口径 |
| `POST /calibers/publish` | 发布新口径（body 可空 = 件数/重量互换；也可传 `{"metric":"total_weight_kg"}`，与当前相同返回 409） |
| `GET /reports/daily?site_code=SML` | 按站点查日报，返回汇总值、受理口径、连接号与准备/执行计数 |
| `GET /reports/daily?site_code=SML&delay_ms=3000` | 持连接延时，复现排队 |
| `GET /reports/daily?site_code=SML&fail=true` | 触发一次报错，验证池恢复 |
| `GET /debug/pool` | 池状态；含每条空闲连接在 `pg_prepared_statements` 里的真实语句名与计数 |
| `GET /debug/explain?site_code=SML&metric=piece_count` | 在池连接的真实 `report_daily` 语句上跑 `EXPLAIN (VERBOSE, ANALYZE, BUFFERS)`，返回计划行与该连接实况（调试用，不增加报表执行计数） |

`/reports/daily` 响应格式保持不变：

```json
{
  "site_code": "SML",
  "report_value": "3",
  "caliber": {"version": 3, "metric": "piece_count", "label": "按件数统计"},
  "connection": {"conn_no": 1, "backend_pid": 934},
  "prepared_statement_reused": true,
  "prepares_on_connection": 1,
  "executions_on_connection": 3,
  "queued": false,
  "delay_ms": 0
}
```

上面这段对应同一条物理连接（pid 934）上 v2 重量 → 发布 v3 件数后的第三次
执行：第一次冷准备 `reused=false, prepares=1`，之后跨版本切换始终
`reused=true, prepares=1`。

## 目录结构

```
app/
  main.py       FastAPI 路由、口径发布、受理时快照、/debug/explain
  pool.py       固定 2 条连接的异步池、FIFO 排队、故障恢复、连接级 GUC
  service.py    每连接一次 PREPARE、跨口径复用 EXECUTE、EXPLAIN 探查
  calibers.py   口径定义、稳定语句名与唯一报表 PREPARE SQL
  db.py         建表与大小站混合样本（10014 行，含确定性 BIG 万行站）
scripts/
  selftest.py   端到端自测（仅标准库，可重复运行，不写死版本号/累计计数）
Dockerfile
docker-compose.yml
```

## 自测与核对

```bash
python scripts/selftest.py            # 默认打 http://127.0.0.1:8000
python scripts/selftest.py <base_url> # 例如 http://127.0.0.1:8001
```

覆盖 7 组场景：混合样本与各站报表值；同一物理连接跨口径/跨版本复用且
`prepares` 恒为 1、服务端每连接仅一条 `report_daily`；旧版在跑时新版走另一
连接；排队期间换版仍按受理口径执行；切口径不替换预备语句；报错后槽位恢复且
被替换物理连接重新准备一次；`/debug/explain` 核对大小站与两种指标的真实计划。
全新栈上约 67 项断言（第 2 节按 backend_pid 分组的断言数会随当时触及的
连接数变化），全部通过时末尾打印 `N passed, 0 failed` 并以退出码 0 结束。

本仓库开发核对时，除 Docker Compose 外，还在本机以真实 PostgreSQL
**15.20**（与 compose `postgres:15` 同大版本）和 **16.2** 各起一例，用
与容器相同的 DSN/启动命令运行 API 并跑完上述自测（两版均 0 失败），
计划与报表值一致；并在连续 100+ 次混合调用（含并发、跨版切换）后复核
小站件数计划仍为折叠的 Index Only Scan。
