<div align="center">

# AI Lakehouse Feature Platform

NYC TLC 2024 Q1 本地单机湖仓批处理、8 项质量门禁自动回滚与 Point-in-Time 特征工程原型（DuckDB + PyArrow + PostgreSQL 18）

[![Live Portal](https://img.shields.io/badge/Live%20Portal-GitHub%20Pages-222222?logo=githubpages&logoColor=white)](https://hajimider.github.io/ai-lakehouse-feature-platform/)
[![Python](https://img.shields.io/badge/Python-3.10+-38BDF8?style=flat-square&logo=python&logoColor=white)](pyproject.toml)
[![DuckDB](https://img.shields.io/badge/DuckDB-1.1+-FBBF24?style=flat-square)](requirements.txt)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-18-3B82F6?style=flat-square&logo=postgresql&logoColor=white)](sql/001_postgres_schema.sql)
[![FastAPI](https://img.shields.io/badge/FastAPI-0.115+-34D399?style=flat-square&logo=fastapi&logoColor=white)](src/lake/api/app.py)
[![ECharts](https://img.shields.io/badge/Apache%20ECharts-5.5.1-A78BFA?style=flat-square)](https://hajimider.github.io/ai-lakehouse-feature-platform/)
[![Tests](https://img.shields.io/badge/pytest-21%20passed-34D399?style=flat-square)](tests/)

[在线静态门户](https://hajimider.github.io/ai-lakehouse-feature-platform/) · [背景与工程目标](#背景与工程目标) · [系统架构流程](#系统架构流程) · [全量基准结果](#全量基准结果) · [门户预览](#门户预览) · [数据质量与回滚演练](#数据质量与回滚演练) · [AS-OF 语义与边界修复案例](#as-of-语义与边界修复案例) · [本地服务与 API 契约](#本地服务与-api-契约) · [范围边界与已知限制](#范围边界与已知限制) · [快速复现](#快速复现)

</div>

---

## 背景与工程目标

在多月度 Parquet 行程数据上构建机器学习特征时，两类工程问题最容易在上线后才暴露：一是离线训练表与在线服务表的窗口边界、延迟到达口径或时区换算不一致，引起训练与推理分布偏移；二是上游异常批次（空主键、负金额、跨季脏时间戳）或发布中途异常写入在线库，污染正在提供点查的服务表。

本项目是一个**本地单机湖仓批处理与 Point-in-Time 特征工程原型**（**并非生产级在线特征平台或分布式集群**），面向 NYC TLC 2024 Q1 全量数据（14 个 Parquet 文件，9,554,778 笔原始行程，只读源数据），以 DuckDB + PyArrow 执行湖仓分层批处理，以本机 PostgreSQL 18 承载演示特征表与单行发布头指针（`fs.release_head`），并通过 FastAPI 提供本地点查、快照元数据与表/字段依赖关系查询接口。同时提供纯标准库编译脚本 [scripts/build_portal.py](scripts/build_portal.py)，生成单文件双模交互监控门户 [portal/index.html](portal/index.html)。

系统设计约束与实现口径见 [docs/architecture_spec.md](docs/architecture_spec.md)。

<p align="center">
  <img src="docs/portal_overview.png" width="100%" alt="AI Lakehouse Feature Platform 门户总览：五层湖仓记录规模与物理体积、快照目录元数据清单、Top10 上车区域分布及 10 节点 DAG 流程" />
</p>

> **01 · 湖仓分层与拓扑（在线门户首屏）** — 顶栏汇总 5 项核心 KPI（原始行程 `9,554,778`、清洗保留 `9,415,352` / 隔离 `139,426` 100% 守恒、特征键 `578,760`、全量 Parity `0` 差异与 `max_err 5.33e-15`、PG 18 同机压测 `p95 = 12.86 ms`），并显式标注当前快照号 `snap_6374c42f1107492b` 与离线静态交互状态。中段以对数柱状图与 `MB (10⁶ B)` 物理体积图并列对照五层规模（Bronze `826.9 MB` / Silver `890.5 MB` / Quarantine `12.2 MB` / Gold `11.4 MB` / Offline `18.6 MB`），辅以按快照 ID 分目录保存的元数据清单（`generation = 1`；每层单文件输出故 `Gini = 0`、`Top10 = 100%`，属布局结果而非多分区倾斜优化）和 DQ07 Top10 区域分布（`37.78% / ≤ 75%`，最大区 `Z-161` `453.8k` 行）。底部交互式 10 节点 DAG 展示 `discover → audit` 主流程（全绿 `109.74 s`）及 `quality` / `parity` / `publish` 三处失败自动回滚分支（`trigger_from`），并映射仓库内导出器（仅导出内存工作流规格，可选生成原生对象，未部署调度）。

## 系统架构流程

<p align="center">
  <img src="docs/architecture_flow.png" width="100%" alt="AI Lakehouse Feature Platform 本地单机原型批处理与质量门禁流程图：从 NYC TLC 2024 Q1 原始 Parquet 入湖、DQ01–DQ08 质量门禁与异常拦截回滚分支，到守恒分层、168h 扩展网格独立参考路径与 FULL OUTER JOIN 全量对齐，再经本机 PG 18 单行头指针切换进入 FastAPI 与双模 ECharts 门户" />
</p>

<p align="center"><sub>从 NYC TLC 2024 Q1 全量入湖（9,554,778 行）到本机 PostgreSQL 18 单行头指针表 <code>fs.release_head</code> 切换（9.67 ms）与双模 ECharts 门户的本地原型数据流、质量门禁与回滚校验流程。</sub></p>

## 全量基准结果

以下指标全部取自全量模式实跑产物 [artifacts/portal_snapshot.json](artifacts/portal_snapshot.json)、[artifacts/run_report_full.json](artifacts/run_report_full.json) 与 [artifacts/benchmark_full.json](artifacts/benchmark_full.json)（快照号 `snap_6374c42f1107492b`，`generation = 1`）。

| 维度 | 实测结果 | 口径说明 |
| --- | --- | --- |
| 原始数据规模 | `9,554,778` 行（14 Parquet） | Bronze 单片压缩体积 `826.85 MB`（`826,849,083 B`） |
| 清洗与隔离守恒 | `9,415,352` Silver + `139,426` Quarantine | 行数和严格等于 Bronze，零丢失 |
| 聚合与特征网格 | Gold `578,495` 行 / 特征表 `578,760` 行 | Gold：`265` 区 × `2,183` 小时桶；特征表：`265` 区 × `2,184` 时间戳（含季度末），15 维滚动指标 |
| 全量流水线耗时 | `109.74 s` | 含 PG 18 暂存与 UPSERT `47.74 s`、全量 Parity `20.59 s` |
| 发布切换延迟 | `9.67 ms` | 本机单行头指针表 `fs.release_head` 事务更新切换（本地原型，非分布式发布） |
| 质量门禁 | `8 / 8` 通过 | 冻结基线 `frozen_nyc_tlc_2024_q1_v1`，规则 `v1.0.0`，覆盖 91 天 |
| 离线/在线对齐 | `0` 差异单元 / `5.33e-15` 最大误差 | 全量 `578,760` 键 × 19 列 `FULL OUTER JOIN`，容差 `< 1e-9` |
| 异常拦截与回滚测试 | `zero_contamination = true` | 坏批拦截与提交前抛错后，三态表行数、哈希摘要与头指针一致 |
| PG 18 同机压测 | `p95 = 12.86 ms` / `1,190.42 RPS` | 同机 HTTP 长连接 `10,000` 请求，10 并发，错误率 `0.0%`（**非生产 SLA/SLO**） |

### 五层湖仓规模明细

| 层级 | 行数 | 文件数 | 总体积 (MB) | 平均字节/文件 | Gini 倾斜系数 | Top10 文件占比 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Bronze（原始层） | 9,554,778 | 1 | 826.85 | 826,849,083 | 0.000 | 100.0% |
| Silver（清洗层） | 9,415,352 | 1 | 890.51 | 890,513,274 | 0.000 | 100.0% |
| Quarantine（隔离层） | 139,426 | 1 | 12.15 | 12,150,159 | 0.000 | 100.0% |
| Gold（区-小时聚合） | 578,495 | 1 | 11.37 | 11,373,099 | 0.000 | 100.0% |
| Offline（PIT 特征表） | 578,760 | 1 | 18.65 | 18,653,982 | 0.000 | 100.0% |

每层输出在快照发布前合并为单个只读 Snappy Parquet 文件（`file_count = 1`），因此 **`Gini = 0.0` 与 `Top10 = 100.0%` 只是单文件输出的机械布局结果，并不代表完成了多分区文件倾斜优化**。若输入或分层改为多文件分区布局，元数据监控才会输出真实的跨文件体积倾斜指标。

## 门户预览

在线演示直达：[**https://hajimider.github.io/ai-lakehouse-feature-platform/**](https://hajimider.github.io/ai-lakehouse-feature-platform/)

监控门户支持双模自动切换：通过 GitHub Pages 或 `file://` 打开时进入离线快照模式（只读取内联脱敏聚合指标）；通过 FastAPI 同源 HTTP(S) 打开时，前端以 1500 ms 超时探测 `GET /healthz`，连通后自动切换到在线 API 模式并启用实时调试表单。首屏视图 **01 · 湖仓分层与拓扑** 已置于页首，其余三个视图如下：

<table width="100%">
  <tr>
    <td>
      <img src="docs/portal_quality.png" width="100%" style="height: auto;" alt="02 质量门禁与回滚：DQ01–DQ08 阈值占界与下限达标率、隔离层异常分类计数、8 项审计明细表及异常拦截回滚指纹核验" />
      <br />
      <strong>02 · 质量门禁与回滚（DQ01–DQ08 与异常批次拦截/事务回滚测试）</strong><br />
      以 <code>100% 边界</code> 虚线直观展示 8 项规则的阈值占界与下限达标率（<code>8 / 8 PASS</code>，其中 DQ02 负车费占界 <code>28.59%</code>、DQ07 区域集中度占界 <code>50.37%</code>、DQ04 日均单量达标 <code>100% ≥ 80%</code>），右侧对数柱状图展示 DQ 规则命中计数（负车费 <code>136,567</code>、超 24 h 行程 <code>48</code>、跨季越界 <code>21</code>、关键列空值 <code>0</code>；注：规则非互斥，三项存在 <code>3</code> 条重叠，<code>139,426</code> 条隔离记录中其余隔离原因按并集实算为 <code>2,793</code> 条，不做朴素相减）。中段审计明细表固化规则版本 <code>v1.0.0</code> 与冻结基线 <code>frozen_nyc_tlc_2024_q1_v1</code>，确保每次批处理可追溯、可复核。底部回滚测试看板并列对比「坏批拦截（<code>quarantined_rollback</code>）」与「UPSERT 后提交前抛错（<code>PreCommitInjectedError</code>）」，验证重复回滚返回无操作（<code>idempotent_noop</code>）、目标表命中坏批 <code>0</code> 行，且测试前/后三组指纹（<code>head_snapshot_id</code>、<code>generation = 1</code>、<code>578,760</code> 行与有序摘要）逐字一致（<code>zero_contamination = true</code>）。
    </td>
  </tr>
  <tr>
    <td>
      <img src="docs/portal_parity.png" width="100%" style="height: auto;" alt="03 AS-OF 对齐与依赖关系图：全量 578,760 键 19 列最大绝对误差偏移对数图、可切换表级/字段级依赖关系图与 19 列逐列核验明细表" />
      <br />
      <strong>03 · AS-OF 对齐与依赖关系图（19 列全量 Parity 与表/字段依赖关系）</strong><br />
      在严格半开时间窗 <code>[event_ts - W, event_ts)</code> 与可见性约束 <code>available_ts &lt; event_ts</code> 下，以偏移对数图呈现目标表与离线表的 <code>FULL OUTER JOIN</code> 对齐结果：全部 <code>578,760</code> 个键中 <code>16</code> 列最大绝对误差严格为 <code>0</code>，仅 3 列浮点均值存在 IEEE-754 累加残差（<code>tip_1h = 5.33e-15</code>、<code>tip_24h = 6.66e-16</code>、<code>tip_7d = 1.11e-16</code>），距 <code>1e-9</code> 容差红线超过 5 个数量级。中段交互式依赖关系图内置「<code>表级依赖</code> / <code>字段级依赖</code>」双态切换按钮，清晰刻画 <code>source.nyc_tlc → lake.bronze → silver/quarantine → gold → offline_pit → fs.zone_online</code> 的流向，并可直接查看单字段上游来源。底部 19 列核验明细表按整数计数、覆盖标志、时间基准与浮点特征分类，确认差异单元与 NULL 错位均为 <code>0</code>。
    </td>
  </tr>
  <tr>
    <td>
      <img src="docs/portal_benchmark.png" width="100%" style="height: auto;" alt="04 压测与 API 工作台：PG 18 同机长连接延迟分位与本地 15ms 预算线、全量流水线耗时拆解、交互式 API 调试表单、FastAPI 路由契约与 Iceberg/Spark SQL 映射摘要" />
      <br />
      <strong>04 · 压测与 API 工作台（PG 18 同机压测与本地调试表单）</strong><br />
      顶栏 6 张 KPI 卡与分位柱状图完整呈现同机 HTTP 长连接 <code>10,000</code> 次压测结果：吞吐量 <code>1,190.42 RPS</code>、<code>p50 = 7.89 ms</code>、<code>p95 = 12.86 ms</code>（低于本机压测预算线 <code>15 ms</code>，非生产 SLA/SLO）、<code>p99 = 16.46 ms</code>、冷启动首查 <code>27.67 ms</code>、错误率 <code>0%</code>；右侧耗时拆解将全量 <code>109.74 s</code> 划分为 Stage 暂存与 UPSERT（<code>47.74 s</code>）、清洗/聚合/PIT/审计（<code>41.41 s</code>）和全量 Parity（<code>20.59 s</code>），并标注本机单行头指针切换耗时 <code>9.67 ms</code>。中段「API 调试工作台」支持输入 <code>request_id</code>、<code>pu_location_id (1–265)</code> 与带时区 <code>event_ts</code>，在离线模式生成请求预览与一键「<code>复制 cURL 命令</code>」，连接同源 FastAPI 后自动解锁 <code>POST /v1/features/online</code> 等 3 条本地查询。底部并列 FastAPI 4 条路由契约（含 <code>no-store</code> 响应头与批量上限 <code>256</code>）及 <code>sql/002_iceberg_spark_mapping.sql</code> 映射摘要（静态 SQL 映射文件，非集群实跑）。
    </td>
  </tr>
</table>

## 数据质量与回滚演练

流水线按 `classify → quality → gold` 顺序执行：在暂存 Silver/Quarantine 后、生成 Gold 前对 Bronze 执行 DQ01–DQ08 八项契约校验（规则代码见 [src/lake/quality/rules.py](src/lake/quality/rules.py)）：

| 规则 | 检查项 | 判定 | 实测值 | 阈值 | 审计证据 |
| --- | --- | :---: | ---: | ---: | --- |
| DQ01 | 主键/时间空值率 | `<=` | `0.0000%` | `0.1000%` | 关键列空值并集 `0` / `9,554,778` 行 |
| DQ02 | 负车费占比 | `<=` | `1.4293%` | `5.0000%` | 负车费 `136,567` 行（最低 `-$999.00`） |
| DQ03 | 超长行程占比 | `<=` | `0.0005%` | `0.5000%` | 超过 24 h 共 `48` 行（最长 `157.6 h`） |
| DQ04 | 日均单量下限 | `>=` | `100.00%` | `80.00%` | 日均 `104,997.6` 行，覆盖 `91` 天 |
| DQ05 | Schema 契约差异 | `==` | `0` | `0` | 缺失列 `0`、意外列 `0`、类型差异 `0` |
| DQ06 | 区域分布 PSI | `<=` | `0.000000` | `0.200000` | 266 桶拉普拉斯平滑（`+0.5`） |
| DQ07 | Top10 区域集中度 | `<=` | `37.7755%` | `75.0000%` | 前 10 区合计 `3,609,362` 行（最大区 `#161`） |
| DQ08 | 跨季时间越界率 | `<=` | `0.0002%` | `0.1000%` | 越界 `21` 行（范围 `2003-01-01` 至 `2024-04-01`） |

### 异常批次拦截与事务回滚测试

流水线提供两条异常保护路径，实跑演练结果如下：

1. **坏批质量门禁拦截**：注入畸变批次后同时触发 `DQ01 / DQ02 / DQ06 / DQ08` 失败，流水线进入 `quarantined_rollback`，回滚动作返回 `idempotent_noop`，坏批记录在线命中数为 `0`。
2. **提交前事务故障**：在 PG 18 执行 UPSERT 后、COMMIT 前抛出 `PreCommitInjectedError`，数据库事务整体撤销，回滚动作返回 `idempotent_noop`，坏批记录在线命中数为 `0`。

演练前后三份状态指纹逐字一致：

| 指纹项 | 演练前 (`before`) | 坏批回滚后 | 提交前异常回滚后 |
| --- | --- | --- | --- |
| `head_snapshot_id` | `snap_6374c42f1107492b` | `snap_6374c42f1107492b` | `snap_6374c42f1107492b` |
| `generation` | `1` | `1` | `1` |
| `online_row_count` | `578,760` | `578,760` | `578,760` |
| `gold_ordered_digest` | `a081e8f6efecf75e...` | `a081e8f6efecf75e...` | `a081e8f6efecf75e...` |
| `online_ordered_digest` | `993bd6a6b44992d7...` | `993bd6a6b44992d7...` | `993bd6a6b44992d7...` |
| `online_key_set_digest` | `7e9494afef6d99df...` | `7e9494afef6d99df...` | `7e9494afef6d99df...` |

## AS-OF 语义与边界修复案例

特征计算严格遵循半开时间窗 `[event_ts - W, event_ts)` 与可见性约束 `available_ts < event_ts`。三个窗口（`1h`、`24h`、`7d`）分别计算 `demand`、`mean_fare`、`mean_tip_rate`、`anomaly_ratio` 与 `heat_percentile`，共 15 维特征；另附 `partial_window_{1h,24h,7d}` 与 `data_origin_ts` 用于冷启动识别。全量时间字段统一按 `America/New_York` 墙钟时间转换至 UTC，覆盖跨年边界及夏令时跳变。

为了防止计算路径自证，平台并行维护两条独立实现：一条是基于整数分（`BIGINT fare_cents`）与定点小数（`DECIMAL(38, 12) tip_rate_12`）增量差分窗口的加速路径，另一条是不使用差分扣减的独立离线参考路径（[src/lake/features/pit.py](src/lake/features/pit.py)）。

### 工程案例：独立参考路径校验修复跨季边界漂移风险

在独立参考路径验证中识别出一处边界漂移风险（仓库未留存失败首跑报告文件）：季度前 `19` 条越界记录中，`9` 条分布在 2003/2009 年，仅纽约跨年夜 `10` 条落入季度前 `168h` 回看窗，且在季度起点仅 `3` 条满足可见性条件。根因在于独立离线参考路径最初若仅从 `quarter_start_utc` 生成时间网格，会遗漏季度起始前 `168` 小时（7 天窗口）内的可定位异常桶，而加速路径在计算边界小时的 7 天回看窗口时保留了这些异常计数。

修复方式是将独立离线参考路径的 `hours_ext` 网格向前扩展 168 小时，并在 `tests/test_pit_time_semantics.py` 中新增回归用例 `test_pre_quarter_locatable_anomalies_three_way_parity`，验证三方计算路径在跨季可定位异常场景下的完全一致性。

修复后重跑全量 `578,760` 键 × `19` 列对齐核验：

- `missing_keys = 0`、`extra_keys = 0`、`duplicate_offline_keys = 0`、`duplicate_online_keys = 0`、`snapshot_mismatches = 0`、`total_diff_cells = 0`
- 16 列最大绝对误差严格为 `0`
- 仅 3 列浮点均值存在极小 IEEE-754 舍入残差：`mean_tip_rate_1h = 5.329e-15`、`mean_tip_rate_24h = 6.661e-16`、`mean_tip_rate_7d = 1.110e-16`，均远低于 `1e-9` 容差红线

## 本地服务与 API 契约

FastAPI 服务定义于 [src/lake/api/app.py](src/lake/api/app.py)，请求/响应模型由 Pydantic v2 强校验（[src/lake/api/schemas.py](src/lake/api/schemas.py)），当 `portal/index.html` 存在时自动挂载在根路径 `/`。

| 方法 | 路由 | 功能与约束 |
| --- | --- | --- |
| `GET` | `/healthz` | 探测数据库连通性与 manifest 可读性；就绪返回 `200`，否则 `503`，附 `current_snapshot` 与 `generation` |
| `POST` | `/v1/features/online` | 支持单条 JSON 对象或 `1..256` 数组批量点查；强制 `pu_location_id` 位于 `1..265`、`event_ts` 携带时区偏移 |
| `GET` | `/v1/metadata/snapshots` | 游标分页（`limit=1..100`、`cursor`），返回五层统计、DQ 摘要、隔离行数、Parity 与回滚记录 |
| `GET` | `/v1/lineage/graph` | 可选 `snapshot_id`，返回表级与字段级 DAG 节点、转换表达式与关联 `run_id` |

### PG 18 同机压测参数与分位

在 PostgreSQL 18（连接池 `min_conn=2`、`max_conn=16`）、12 核主机、Python 3.10 环境下执行同机 HTTP keep-alive 压测（`sample_size=10,000`、`concurrency=10`、`warmup=100`、`distinct_keys=1,000`、总耗时 `8.40 s`）：

- 吞吐量：`1,190.42 RPS`
- `p50`：`7.894 ms`
- `p95`：`12.862 ms`（低于本机压测预算 `<= 15.0 ms`）
- `p99`：`16.457 ms`
- 冷启动首查：`27.674 ms`
- 错误数 / 错误率：`0` / `0.0%`

> 口径说明：上述压测为**同机回环 HTTP keep-alive 基准**，不包含跨机房网络 RTT、TLS 握手、多租户竞争或在线并发写入，**不代表生产级 SLA/SLO**。

## 范围边界与已知限制

- **原型定位**：本项目是**本地单机湖仓批处理与 Point-in-Time 特征工程原型**（DuckDB + PyArrow + 本机 PostgreSQL 18 + FastAPI），不是分布式数仓集群或生产级在线特征平台。
- **编排导出非线上调度**：`src/lake/orchestration/exporters.py` 仅将仓库内的 10 节点 DAG **导出内存工作流规格，可选生成原生对象，未部署调度**（不向磁盘写出 DAG 模板文件；`trigger_from` 覆盖 `quality`、`parity`、`publish`）；Iceberg / Spark SQL 脚本（`sql/002_iceberg_spark_mapping.sql`）同样仅作映射文档与结构导出参考。
- **单文件布局指标**：五层输出均合并为单个 Snappy Parquet 文件（`file_count = 1`），因此 `Gini = 0.0`、`Top10 = 100.0%` 是单文件输出的必然结果，**不能作为多分区倾斜治理或优化成果**。
- **发布指针与压测语义**：`9.67 ms` 测量的是本机 PostgreSQL 单行头指针表 `fs.release_head` 的事务更新耗时（非跨地域/分布式发布协议）；`p95 = 12.86 ms / 1,190.42 RPS` 为同机 HTTP 长连接只读压测结果，**不代表生产 SLA/SLO**。

## 目录结构

```text
ai-lakehouse-feature-platform/
├── artifacts/
│   ├── portal_snapshot.json         # 严格 8 键白名单脱敏聚合快照
│   ├── run_report_full.json         # 全量运行、DQ 证据、19 列 Parity 与回滚演练报告
│   └── benchmark_full.json          # PG 18 同机 10,000 次压测报告
├── docs/
│   ├── architecture_spec.md         # 架构约束与契约文档
│   ├── architecture_flow.svg        # 批处理与质量门禁矢量流程图
│   ├── architecture_flow.png        # 架构流程图 2× 高清渲染稿
│   └── portal_*.png                 # 门户四个视图实拍截图
├── portal/
│   └── index.html                   # 单文件双模 Apache ECharts 监控门户
├── scripts/
│   └── build_portal.py              # 纯标准库门户编译脚本（含路径脱敏与 RFC 8259 清洗）
├── sql/
│   ├── 001_postgres_schema.sql      # PG 18 特征表、快照记录、依赖关系、审计与头指针 DDL
│   └── 002_iceberg_spark_mapping.sql # Iceberg / Spark SQL 映射与守恒验证脚本
├── src/lake/
│   ├── api/                         # FastAPI 服务、Pydantic 契约、压测与门户快照导出
│   ├── features/                    # AS-OF 特征计算、Parity 校验与 PG 18 存储层
│   ├── ingest/                      # Parquet 发现、确定性演示生成、Bronze/Silver/Quarantine
│   ├── orchestration/               # 10 节点 DAG、检查点恢复、Airflow/Prefect 规格导出器与依赖图
│   ├── quality/                     # DQ01–DQ08 规则与冻结基线
│   └── storage/                     # 快照目录管理与安全写入
└── tests/                           # 21 项单元测试、契约测试与 PG 18 全生命周期集成测试
```

## 快速复现

```bash
# 1. 安装依赖与可编辑包
pip install -r requirements.txt
pip install --no-deps -e .

# 2. 演示模式（PCG64 seed=2026，确定性 60,000 行）并运行双故障回滚演练
lake-platform run-all --demo --fault-injection

# 3. 全量模式（NYC TLC 2024 Q1，14 个只读 Parquet，9,554,778 行）
lake-platform run-all --full --fault-injection

# 4. 同机 HTTP 长连接点查压测（目标 p95 <= 15 ms）
lake-platform benchmark --mode full

# 5. 启动 FastAPI 在线服务与同源交互门户
lake-platform serve --mode full --host 127.0.0.1 --port 8000

# 6. 重新编译单文件脱敏监控门户
python scripts/build_portal.py

# 7. 代码检查与测试套件（含 PostgreSQL 18 集成用例）
python -m ruff check .
python -m pytest -q
```

环境变量模板见 [.env.example](.env.example)，本地部署与数据库编排见 [compose.yaml](compose.yaml) 与 [Dockerfile](Dockerfile)。Iceberg/Spark SQL 映射验证脚本见 [sql/002_iceberg_spark_mapping.sql](sql/002_iceberg_spark_mapping.sql)，可通过 `lake-platform spark-export --mode full` 投影本地输入。

## 验证状态

- 静态检查：`python -m ruff check .` 零告警通过
- 测试套件：`python -m pytest -q` 共 21 项用例（20 项单元/契约/API/DAG/PIT/DQ 测试 + `test_postgres_18_full_lifecycle` PostgreSQL 18 集成测试）
- 门户构建：`python scripts/build_portal.py` 编译生成单文件 `portal/index.html`，内联 JSON 经 RFC 8259 严格序列化与敏感路径扫描
