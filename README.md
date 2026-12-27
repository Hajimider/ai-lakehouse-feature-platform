<div align="center">

# AI Lakehouse Feature Platform

NYC TLC 2024 Q1 湖仓批处理、8 项质量门禁自动回滚、Point-in-Time 特征平台与元数据监控系统

[![Live Portal](https://img.shields.io/badge/Live%20Portal-GitHub%20Pages-222222?logo=githubpages&logoColor=white)](https://hajimider.github.io/ai-lakehouse-feature-platform/)
[![Python](https://img.shields.io/badge/Python-3.10+-38BDF8?style=flat-square&logo=python&logoColor=white)](pyproject.toml)
[![DuckDB](https://img.shields.io/badge/DuckDB-1.1+-FBBF24?style=flat-square)](requirements.txt)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-18-3B82F6?style=flat-square&logo=postgresql&logoColor=white)](sql/001_postgres_schema.sql)
[![FastAPI](https://img.shields.io/badge/FastAPI-0.115+-34D399?style=flat-square&logo=fastapi&logoColor=white)](src/lake/api/app.py)
[![ECharts](https://img.shields.io/badge/Apache%20ECharts-5.5.1-A78BFA?style=flat-square)](https://hajimider.github.io/ai-lakehouse-feature-platform/)
[![Tests](https://img.shields.io/badge/pytest-21%20passed-34D399?style=flat-square)](tests/)

[在线静态门户](https://hajimider.github.io/ai-lakehouse-feature-platform/) · [背景与工程目标](#背景与工程目标) · [系统架构流程](#系统架构流程) · [全量基准结果](#全量基准结果) · [门户预览](#门户预览) · [数据质量与回滚演练](#数据质量与回滚演练) · [AS-OF 语义与边界修复案例](#as-of-语义与边界修复案例) · [在线服务与 API 契约](#在线服务与-api-契约) · [快速复现](#快速复现)

</div>

---

## 背景与工程目标

在多月度 Parquet 行程数据上构建机器学习特征时，两类工程问题最容易在上线后才暴露：一是离线训练表与在线服务表的窗口边界、延迟到达口径或时区换算不一致，引起训练与推理分布偏移；二是上游异常批次（空主键、负金额、跨季脏时间戳）或发布中途异常写入在线库，污染正在提供点查的服务表。

本项目面向 NYC TLC 2024 Q1 全量数据（14 个 Parquet 文件，9,554,778 笔原始行程，只读源数据），以 DuckDB + PyArrow 执行湖仓分层批处理，以 PostgreSQL 18 承载在线特征表与快照头指针，并通过 FastAPI 对外提供实时点查、快照元数据与表/字段级血缘查询接口。同时提供纯标准库编译脚本 [scripts/build_portal.py](scripts/build_portal.py)，生成单文件双模交互监控门户 [portal/index.html](portal/index.html)。

系统设计约束与实现口径见 [docs/architecture_spec.md](docs/architecture_spec.md)。

## 系统架构流程

```mermaid
flowchart LR
    RAW["NYC TLC 2024 Q1<br/>14 Parquet · 9,554,778 行"] --> BRONZE["Bronze 原始层<br/>DuckDB + PyArrow"]
    BRONZE --> DQ{"DQ01–DQ08 质量门禁<br/>冻结基线 v1.0.0"}
    DQ -->|"异常或注入故障"| RB["Quarantined Rollback<br/>fs.release_head 零污染"]
    DQ -->|"8 / 8 通过"| SPLIT["清洗与隔离分流<br/>守恒零丢失"]
    SPLIT --> SILVER["Silver 清洗层<br/>9,415,352 行"]
    SPLIT --> QUAR["Quarantine 隔离层<br/>139,426 行"]
    SILVER --> GOLD["Gold 区-小时聚合<br/>578,495 行"]
    GOLD --> PIT["AS-OF 半开窗口特征<br/>578,760 键 × 15 维"]
    PIT --> PG["PostgreSQL 18 在线库<br/>O(1) 头指针切换"]
    PIT -. "FULL OUTER JOIN 对齐<br/>max err 5.33e-15" .-> PG
    PG --> API["FastAPI 在线服务<br/>/v1/features/online"]
    PG --> SNAP["portal_snapshot.json<br/>脱敏 8 键白名单"]
    SNAP --> PORTAL["Apache ECharts 双模门户<br/>portal/index.html"]
    API -. "在线模式实时探测" .-> PORTAL
```

## 全量基准结果

以下指标全部取自全量模式实跑产物 [artifacts/portal_snapshot.json](artifacts/portal_snapshot.json)、[artifacts/run_report_full.json](artifacts/run_report_full.json) 与 [artifacts/benchmark_full.json](artifacts/benchmark_full.json)（快照号 `snap_6374c42f1107492b`，`generation = 1`）。

| 维度 | 实测结果 | 口径说明 |
| --- | --- | --- |
| 原始数据规模 | `9,554,778` 行（14 Parquet） | Bronze 单片压缩体积 `826.85 MB`（`826,849,083 B`） |
| 清洗与隔离守恒 | `9,415,352` Silver + `139,426` Quarantine | 行数和严格等于 Bronze，零丢失 |
| 聚合与特征网格 | Gold `578,495` 行 / 特征表 `578,760` 行 | `265` 上车区 × `2,184` 小时，15 维滚动指标 |
| 全量流水线耗时 | `109.74 s` | 含 PG 18 暂存与 UPSERT `47.74 s`、全量 Parity `20.59 s` |
| 发布切换延迟 | `9.67 ms` | 单例头指针表 `fs.release_head` O(1) 原子切换 |
| 质量门禁 | `8 / 8` 通过 | 冻结基线 `frozen_nyc_tlc_2024_q1_v1`，规则 `v1.0.0`，覆盖 91 天 |
| 离线/在线对齐 | `0` 差异单元 / `5.33e-15` 最大误差 | 全量 `578,760` 键 × 19 列 `FULL OUTER JOIN`，容差 `< 1e-9` |
| 双故障回滚演练 | `zero_contamination = true` | 坏批拦截与提交前抛错后，三态表摘要与头指针完全一致 |
| PG 18 点查压测 | `p95 = 12.86 ms` / `1,190.42 RPS` | 同机 HTTP 长连接 `10,000` 请求，10 并发，错误率 `0.0%` |

### 五层湖仓规模明细

| 层级 | 行数 | 文件数 | 总体积 (MB) | 平均字节/文件 | Gini 倾斜系数 | Top10 文件占比 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Bronze（原始层） | 9,554,778 | 1 | 826.85 | 826,849,083 | 0.000 | 100.0% |
| Silver（清洗层） | 9,415,352 | 1 | 890.51 | 890,513,274 | 0.000 | 100.0% |
| Quarantine（隔离层） | 139,426 | 1 | 12.15 | 12,150,159 | 0.000 | 100.0% |
| Gold（区-小时聚合） | 578,495 | 1 | 11.37 | 11,373,099 | 0.000 | 100.0% |
| Offline（PIT 特征表） | 578,760 | 1 | 18.65 | 18,653,982 | 0.000 | 100.0% |

每层输出在快照发布前合并为单个不可变 Snappy Parquet 分片，因此文件级 `Gini = 0.0`、`Top10 = 100.0%`。若输入或分层改为多文件分区布局，元数据监控会直接输出真实文件大小倾斜指标。

## 门户预览

在线演示直达：[**https://hajimider.github.io/ai-lakehouse-feature-platform/**](https://hajimider.github.io/ai-lakehouse-feature-platform/)

监控门户支持双模自动切换：通过 GitHub Pages 或 `file://` 打开时进入离线快照模式（只读取内联脱敏聚合指标）；通过 FastAPI 同源 HTTP(S) 打开时，前端以 1500 ms 超时探测 `GET /healthz`，连通后自动切换到在线 API 模式并启用实时调试表单。

<p align="center">
  <img src="docs/portal_overview.png" width="49%" alt="湖仓分层规模与 10 节点 DAG 拓扑" />
  <img src="docs/portal_quality.png" width="49%" alt="8 项质量门禁与双故障注入回滚核验" />
</p>
<p align="center">
  <img src="docs/portal_parity.png" width="49%" alt="19 列逐列误差与表级/字段级血缘图" />
  <img src="docs/portal_benchmark.png" width="49%" alt="PG 18 点查延迟分位与在线 API 工作台" />
</p>

## 数据质量与回滚演练

候选 Bronze 批次在写入 Silver 与 Gold 之前，先执行 DQ01–DQ08 八项契约校验（规则代码见 [src/lake/quality/rules.py](src/lake/quality/rules.py)）：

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

### 双故障注入回滚记录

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

### 工程案例：Parity 门禁拦截纽约跨年夜边界漂移

全量首跑期间，Parity 门禁在离线与在线全键比对阶段捕获了纽约跨年夜前夕 19 条可定位越界异常行导致的 `anomaly_ratio` 漂移。根因在于独立离线参考路径最初仅从 `quarter_start_utc` 生成时间网格，未将季度起始前 `168` 小时（7 天窗口）内的可定位异常桶纳入 `[H - W, H)` 范围窗口，而加速路径在计算边界小时的 7 天回看窗口时保留了这些异常计数。

修复方式是将独立离线参考路径的 `hours_ext` 网格向前扩展 168 小时，并在 `tests/test_pit_time_semantics.py` 中新增回归用例 `test_pre_quarter_locatable_anomalies_three_way_parity`，验证三方计算路径在跨季可定位异常场景下的完全一致性。

修复后重跑全量 `578,760` 键 × `19` 列对齐核验：

- `missing_keys = 0`、`extra_keys = 0`、`duplicate_offline_keys = 0`、`duplicate_online_keys = 0`、`snapshot_mismatches = 0`、`total_diff_cells = 0`
- 16 列最大绝对误差严格为 `0`
- 仅 3 列浮点均值存在极小 IEEE-754 舍入残差：`mean_tip_rate_1h = 5.329e-15`、`mean_tip_rate_24h = 6.661e-16`、`mean_tip_rate_7d = 1.110e-16`，均远低于 `1e-9` 容差红线

## 在线服务与 API 契约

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
- `p95`：`12.862 ms`（预算 `<= 15.0 ms`，通过）
- `p99`：`16.457 ms`
- 冷启动首查：`27.674 ms`
- 错误数 / 错误率：`0` / `0.0%`

## 目录结构

```text
ai-lakehouse-feature-platform/
├── artifacts/
│   ├── portal_snapshot.json         # 严格 8 键白名单脱敏聚合快照
│   ├── run_report_full.json         # 全量运行、DQ 证据、19 列 Parity 与回滚演练报告
│   └── benchmark_full.json          # PG 18 同机 10,000 次压测报告
├── docs/
│   ├── architecture_spec.md         # 架构约束与契约文档
│   └── portal_*.png                 # 门户四个视图实拍截图
├── portal/
│   └── index.html                   # 单文件双模 Apache ECharts 监控门户
├── scripts/
│   └── build_portal.py              # 纯标准库门户编译脚本（含路径脱敏与 RFC 8259 清洗）
├── sql/
│   ├── 001_postgres_schema.sql      # PG 18 在线表、快照表、血缘、审计与头指针 DDL
│   └── 002_iceberg_spark_mapping.sql # Iceberg / Spark SQL 映射与守恒验证脚本
├── src/lake/
│   ├── api/                         # FastAPI 服务、Pydantic 契约、压测与门户快照导出
│   ├── features/                    # AS-OF 特征计算、Parity 校验与 PG 18 存储层
│   ├── ingest/                      # Parquet 发现、确定性演示生成、Bronze/Silver/Quarantine
│   ├── orchestration/               # 10 节点 DAG、检查点恢复、Airflow/Prefect 导出与血缘
│   ├── quality/                     # DQ01–DQ08 规则与冻结基线
│   └── storage/                     # 不可变快照与原子写入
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
