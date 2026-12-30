<div align="center">

# AI Lakehouse Feature Platform

个人专题研究｜公开 NYC TLC 2024 Q1 955 万行数据｜本地单机 DuckDB + PostgreSQL 18 特征工程与数据质量原型（未部署生产调度、同机压测非生产 SLA）

[![Live Portal](https://img.shields.io/badge/Live%20Portal-GitHub%20Pages-222222?logo=githubpages&logoColor=white)](https://hajimider.github.io/ai-lakehouse-feature-platform/)
[![Python](https://img.shields.io/badge/Python-3.10+-38BDF8?style=flat-square&logo=python&logoColor=white)](pyproject.toml)
[![DuckDB](https://img.shields.io/badge/DuckDB-1.1+-FBBF24?style=flat-square)](requirements.txt)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-18-3B82F6?style=flat-square&logo=postgresql&logoColor=white)](sql/001_postgres_schema.sql)
[![FastAPI](https://img.shields.io/badge/FastAPI-0.115+-34D399?style=flat-square&logo=fastapi&logoColor=white)](src/lake/api/app.py)
[![ECharts](https://img.shields.io/badge/Apache%20ECharts-5.5.1-A78BFA?style=flat-square)](https://hajimider.github.io/ai-lakehouse-feature-platform/)
[![Tests](https://img.shields.io/badge/pytest-21%20passed-34D399?style=flat-square)](tests/)

[业务评审备忘录](docs/business_review_memo.md) · [离线周度运维报告](reports/feature_ops_weekly_report.md) · [在线静态门户](https://hajimider.github.io/ai-lakehouse-feature-platform/) · [策略权衡复盘](#资源重算与-pit-策略权衡复盘) · [周度可用性与事故预案](#离线周度可用性报表与发布事故处置) · [工程验证与基准](#系统架构与全量基准结果) · [快速复现](#快速复现)

</div>

---

## 业务背景、决策风险与 KPI 口径

面向网约车动态定价与派单算法团队（特征消费方）以及数仓数据运维团队（平台维护方），在多月度行程 Parquet 上构建特征面临三项直接影响决策可信度的风险：一是离线训练表与在线服务表的窗口边界、时区换算不一致引起**训练/在线口径漂移**，导致线上加价系数与运力判断失真；二是仅按上车时间回看会造成**迟到与跨小时在途行程泄漏**，虚高离线评估并放大策略误差；三是空主键、负车费、跨季脏时间戳或发布中途事务中断引发**坏批污染下游预测**。

本项目是个人基于公开数据构建的**离线特征工程与一致性原型**（无真实业务消费方、未部署生产调度、无雇主或实验室背书），在度量口径上严格区分两类指标：

| 指标层级 | 指标名称 | 当前状态与说明 |
| --- | --- | --- |
| **业务北极星指标** | 下游模型线上预测稳定性、坏批零污染率 | 无真实线上消费方回传，**不在本文虚构线上收益**；坏批零污染当前仅通过本地故障演练验证（`zero_contamination = true`） |
| **工程代理指标** | 离线/在线一致率、DQ 门禁、守恒率、回环延迟 | `578,760 × 19` 全键 `0` 差异（`max_err = 5.33e-15`）；`8 / 8` DQ 门禁通过；`9,415,352 + 139,426 = 9,554,778`（100% 守恒）；同机回环 `p95 = 12.862 ms / 1,190.42 RPS`（**非生产 SLA/SLO**） |

完整需求与验收契约见 [docs/business_review_memo.md](docs/business_review_memo.md)，系统实现规范见 [docs/architecture_spec.md](docs/architecture_spec.md)。

---

## 资源、重算与 PIT 策略权衡复盘

以下量化对比全部来自不可变快照 `snap_6374c42f1107492b` 的实跑产物 [artifacts/cost_strategy_tradeoffs.csv](artifacts/cost_strategy_tradeoffs.csv) 与 [reports/feature_ops_weekly_report.md](reports/feature_ops_weekly_report.md)（节省比例均为扫描量成本代理指标，非云厂商账单）。

### 1. 存储布局权衡（Silver 层 7 天点窗查询，`776,496` 输出行）

| 布局策略 | 文件数 | 体积 (MB) | 文件体积 Gini | 真实区域需求 Gini | 扫描行数 | 耗时 (ms) | 耗时倍率 | 扫描量节省 | 权衡结论 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| `single_file_parquet` | 1 | 890.51 | 0.0000 | 0.8577 | 9,415,352 | 37.93 | 1.00x | 0.00% | `Gini = 0.0000` 纯属单文件输出布局结果，真实 265 区需求倾斜 `Gini = 0.8577` |
| `month_partitioned_parquet` | 4 | 891.77 | 0.2825 | 0.8577 | 3,562,580 | 41.69 | 1.10x | 62.16% | 兼顾剪枝收益与低元数据开销，迁移对象存储后的稳健默认选择 |
| `date_partitioned_parquet` | 92 | 898.15 | 0.0882 | 0.8577 | 793,127 | 200.65 | **5.29x** | **91.58%** | 利于对象存储/Catalog 剪枝，但在本机 Windows 存在 `5.29x` glob 元数据开销反例 |

### 2. 重算粒度权衡（全季度 vs 增量切片）

| 重算策略 | 扫描行数 | 输出特征键 | 计算耗时 | 耗时倍率 | 扫描量节省 | 耗时节省 | 适用场景 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| `full_quarter_recompute` | 9,554,778 | 578,760 | 13.57 s | 1.00x | 0.00% | 0.00% | 规则版本变更、基线修订、全季度回溯 |
| `incremental_7d_slice` | 1,586,921 | 44,520 | 2.75 s | 0.20x | **83.39%** | **79.77%** | 周度例行更新（目标 `168h` + 回看 `168h`） |
| `incremental_1d_slice` | 886,106 | 6,360 | 2.12 s | 0.16x | **90.73%** | **84.37%** | 日度增量更新（目标 `24h` + 回看 `168h`） |

### 3. PIT 严格度与失败场景对比

| 策略 / 失败场景 | 泄漏或丢失行 | 漂移键数（/ 578,760） | 漂移率 | 决策风险与结论 |
| --- | ---: | ---: | ---: | --- |
| `strict_pit_available_lt_event` | 0 | 0 | 0.0000% | 严格 `available_ts < event_ts` + `168h` 预回看，保留 21 条越界行中的 10 条跨年夜窗内可定位异常（起点 3 条可见）；**唯一采用口径** |
| `relaxed_pit_ignore_available_ts` | **2,398,965** | **177,897** | **30.74%** | 仅按 `pickup_ts < event_ts` 会泄漏跨小时在途行程（含 `120,688` 条 `> 1h` 行程），导致 `demand_1h` 均值漂移 `13.49`、**最大误差 `393`**；**禁止** |
| `naive_quarter_start_truncation` | 19 | 1,673 | 0.2891% | 粗暴截断季度前记录静默丢弃 `19` 条边界行（`9` 条 2003/2009 年 + `10` 条跨年夜 `168h` 窗内），漂移第 1 周 `anomaly_ratio_7d`；**禁止** |

---

## 离线周度可用性报表与发布事故处置

### 离线周度特征可用性样本（`offline_batch_sample`）

基于 Q1 13 周加 1 行 `OUT_OF_QUARTER_OOB` 守恒记录生成的 [artifacts/weekly_feature_availability_report.csv](artifacts/weekly_feature_availability_report.csv)（严格标注为离线批处理样本，非线上实时状态）：

- **`9 READY`（`2024-W02` 至 `2024-W10`）**：特征完整率 `100.00%`、`partial_window_7d_keys = 0`、隔离率 `1.250%`–`1.527%`（低于 `1.60%` 观察线）、`PASS (0 diffs)`，允许下游正常消费。
- **`4 DEGRADED`**：
  - `2024-W01`（隔离率 `1.412%`）：冷启动期存在 `44,520` 个 `partial_window_7d_keys`，建议模型训练过滤或显式加权标记。
  - `2024-W11`–`W13`：`negative_fare` 主导隔离率由 `1.633%` 爬升至 `1.835%`（`13,567 → 14,489` 行），越过 `1.60%` 观察线但低于 DQ02 硬门槛 `5.0%`，建议冻结自动重训阈值调整并复核上游退费口径。
- **`1 BLOCKED`（`OUT_OF_QUARTER_OOB`）**：`21` 条越界记录（季度前 `19` 条 + 季度后 `2` 条），全数在入 Silver 前隔离（`pickup_out_of_quarter`），严禁进入模型训练或在线点查。
- **待填报运维字段**：报表预留 `oncall_owner`、`incident_ticket_id`、`consumer_signoff` 三列（当前样本均留空，待真实消费团队接入后填报）。

### 发布事故处置、灰度切换与回滚预案（设计方案，未真实部署上线）

基于已实跑的 `quality / parity / publish` 三类故障演练零污染机制（`trigger_from` + `idempotent_noop`，三态指纹完全一致），[docs/business_review_memo.md](docs/business_review_memo.md#四发布事故处置灰度切换与回滚预案) 补齐了面向未来生产化的处置预案（明确标注为设计方案，未部署真实调度或告警平台）：

- **灰度双写与切流**：影子写入 staging → 全量 19 列 Parity → 只读流量 `5% → 25% → 100%` → 原子更新 `fs.release_head`（保留旧快照可逆读窗口）。
- **告警升级阈值**：隔离率 `>= 1.60%` 降级观察（P3）；任一 DQ 硬门槛失败阻断发布（P2）；**`Parity diff > 0` 立即熔断**（P1）。
- **回滚 SLA 设计目标**：端到端检测 `<= 5 min`、切头回滚与校验 `<= 15 min`（**设计目标，非实测生产 SLA**；本地单行指针事务 `9.67 ms` 不等同于生产 RTO）。

### 核心业务与运维交付物索引

| 交付物 | 内容 |
| --- | --- |
| [docs/business_review_memo.md](docs/business_review_memo.md) | 业务评审备忘录：BRD、北极星 vs 工程代理 KPI、策略权衡复盘、消费方动作清单与事故预案（设计态） |
| [reports/feature_ops_weekly_report.md](reports/feature_ops_weekly_report.md) | 离线批处理周度运维与工程成本权衡报告 |
| [artifacts/cost_strategy_tradeoffs.csv](artifacts/cost_strategy_tradeoffs.csv) | 存储布局、重算粒度、PIT 严格度 9 组量化明细 |
| [artifacts/weekly_feature_availability_report.csv](artifacts/weekly_feature_availability_report.csv) | Q1 13 周 + OOB 守恒行可用性报表（`offline_batch_sample`，含 3 个待填签收字段） |

---

## 系统架构与全量基准结果

在线静态监控门户：[**https://hajimider.github.io/ai-lakehouse-feature-platform/**](https://hajimider.github.io/ai-lakehouse-feature-platform/)（离线模式读取脱敏快照；同源 FastAPI 下探测 `GET /healthz` 自动切入在线 API 模式）。

<p align="center">
  <img src="docs/portal_overview.png" width="100%" alt="AI Lakehouse Feature Platform 门户总览：五层湖仓记录规模与物理体积、快照目录元数据清单、Top10 上车区域分布及 10 节点 DAG 流程" />
</p>

> **01 · 湖仓分层与拓扑** — 汇总原始行程 `9,554,778`、Silver `9,415,352` / Quarantine `139,426`（100% 守恒）、特征键 `578,760`、全量 Parity `0` 差异（`max_err 5.33e-15`）及 PG 18 同机压测 `p95 = 12.86 ms`；标注每层单文件布局（`Gini = 0`、`Top10 = 100%` 属布局结果而非多分区倾斜优化）与 10 节点 DAG（`exporters.py` 仅导出内存工作流规格，未部署调度）。

<p align="center">
  <img src="docs/architecture_flow.png" width="100%" alt="AI Lakehouse Feature Platform 本地单机原型批处理与质量门禁流程图" />
</p>

### 全量实测基准与五层规模（快照 `snap_6374c42f1107492b`）

数据源：[artifacts/portal_snapshot.json](artifacts/portal_snapshot.json)、[artifacts/run_report_full.json](artifacts/run_report_full.json)、[artifacts/benchmark_full.json](artifacts/benchmark_full.json)。流水线按 `classify → quality → gold` 顺序执行：

| 维度 | 实测结果 | 口径说明 |
| --- | --- | --- |
| 原始 / 清洗 / 隔离 | `9,554,778` = `9,415,352` + `139,426` | 14 个只读 Parquet，100% 守恒零丢失 |
| Gold / PIT 网格 | `578,495` / `578,760` 行 | Gold：`265 × 2,183`；PIT：`265 × 2,184`（含季度末），15 维滚动特征 |
| 质量门禁 / 对齐 | `8 / 8 PASS` · `0` 差异单元格 | 规则 `v1.0.0`，冻结基线 `frozen_nyc_tlc_2024_q1_v1`；`max_err = 5.33e-15`（`< 1e-9`） |
| 流水线耗时 / 切头 | `109.74 s` / `9.67 ms` | 含 PG 暂存与 UPSERT `47.74 s`、Parity `20.59 s`；切头为本机单行表 `fs.release_head` |
| 同机回环压测 | `p95 = 12.862 ms` / `1,190.42 RPS` | `10,000` 请求、10 并发、长连接、`p50 = 7.894 ms`、`p99 = 16.457 ms`、冷启动 `27.674 ms`、`0.0%` 错误（**非生产 SLA/SLO**） |

| 层级 | 行数 | 文件数 | 体积 (MB) | Gini 倾斜 | Top10 文件占比 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Bronze（原始层） | 9,554,778 | 1 | 826.85 | 0.000 | 100.0% |
| Silver（清洗层） | 9,415,352 | 1 | 890.51 | 0.000 | 100.0% |
| Quarantine（隔离层） | 139,426 | 1 | 12.15 | 0.000 | 100.0% |
| Gold（区-小时聚合） | 578,495 | 1 | 11.37 | 0.000 | 100.0% |
| Offline（PIT 特征表） | 578,760 | 1 | 18.65 | 0.000 | 100.0% |

### 门户其余视图预览

<table width="100%">
  <tr>
    <td>
      <img src="docs/portal_quality.png" width="100%" style="height: auto;" alt="02 质量门禁与回滚" />
      <br />
      <strong>02 · 质量门禁与回滚</strong> — DQ01–DQ08 全部 <code>8 / 8 PASS</code>（负车费 <code>136,567</code>、超 24 h <code>48</code>、跨季越界 <code>21</code>、关键列空值 <code>0</code>；三项非互斥存在 <code>3</code> 条重叠，其余隔离原因并集实算 <code>2,793</code> 条）。并列验证坏批拦截（<code>quarantined_rollback</code>）与提交前抛错（<code>PreCommitInjectedError</code>）均返回 <code>idempotent_noop</code>、<code>zero_contamination = true</code>。
    </td>
  </tr>
  <tr>
    <td>
      <img src="docs/portal_parity.png" width="100%" style="height: auto;" alt="03 AS-OF 对齐与依赖关系图" />
      <br />
      <strong>03 · AS-OF 对齐与依赖关系图</strong> — 全量 <code>578,760</code> 键 × 19 列中 16 列最大误差严格为 <code>0</code>，仅 3 列浮点均值存在 IEEE-754 累加残差（<code>tip_1h = 5.33e-15</code>、<code>tip_24h = 6.66e-16</code>、<code>tip_7d = 1.11e-16</code>）。内置「表级 / 字段级依赖」双态切换。
    </td>
  </tr>
  <tr>
    <td>
      <img src="docs/portal_benchmark.png" width="100%" style="height: auto;" alt="04 压测与 API 工作台" />
      <br />
      <strong>04 · 压测与 API 工作台</strong> — 同机 HTTP 长连接 <code>10,000</code> 次压测（<code>p95 = 12.86 ms</code> 低于本机预算线 <code>15 ms</code>，非生产 SLA/SLO）、流水线耗时拆解、FastAPI 4 条路由契约与 <code>sql/002_iceberg_spark_mapping.sql</code> 静态映射摘要（非集群实跑）。
    </td>
  </tr>
</table>

---

## 数据质量门禁、故障演练与边界修复

### DQ01–DQ08 门禁汇总与三态回滚指纹

| 规则 | 检查项 | 实测值 / 阈值 | 证据摘要 |
| --- | --- | --- | --- |
| DQ01 | 主键/时间空值率 | `0.0000%` `<= 0.1000%` | 空值并集 `0` / `9,554,778` 行 |
| DQ02 | 负车费占比 | `1.4293%` `<= 5.0000%` | 负车费 `136,567` 行（最低 `-$999.00`） |
| DQ03 | 超长行程占比 | `0.0005%` `<= 0.5000%` | 超过 24 h 共 `48` 行（最长 `157.6 h`） |
| DQ04 | 日均单量下限 | `100.00%` `>= 80.00%` | 日均 `104,997.6` 行，覆盖 `91` 天 |
| DQ05 | Schema 契约差异 | `0` `== 0` | 缺失/意外/类型差异均为 `0` |
| DQ06 | 区域分布 PSI | `0.000000` `<= 0.200000` | 266 桶拉普拉斯平滑（`+0.5`） |
| DQ07 | Top10 区域集中度 | `37.7755%` `<= 75.0000%` | 前 10 区 `3,609,362` 行（最大区 `#161`） |
| DQ08 | 跨季时间越界率 | `0.0002%` `<= 0.1000%` | 越界 `21` 行（`2003-01-01` 至 `2024-04-01`） |

在「坏批质量门禁拦截（触发 `DQ01/02/06/08`）」与「UPSERT 后提交前抛错（`PreCommitInjectedError`）」两类演练后，演练前、坏批回滚后、提交前异常回滚后的指纹完全一致：`head_snapshot_id = snap_6374c42f1107492b`、`generation = 1`、`online_row_count = 578,760`、`gold_ordered_digest = a081e8f6efecf75e...`、`online_ordered_digest = 993bd6a6b44992d7...`、`online_key_set_digest = 7e9494afef6d99df...`。

### AS-OF 跨季边界修复案例

平台并行维护增量差分加速路径（`BIGINT fare_cents` + `DECIMAL(38, 12) tip_rate_12`）与独立离线参考路径（[src/lake/features/pit.py](src/lake/features/pit.py)）。校验中识别出季度前 `19` 条越界记录（`9` 条分布在 2003/2009 年，`10` 条位于纽约跨年夜 `168h` 回看窗且季度起点仅 `3` 条满足可见性条件）：若参考路径仅从 `quarter_start_utc` 生成网格，会遗漏该回看窗内的可定位异常计数。修复方式为将 `hours_ext` 网格向前扩展 `168` 小时，并在 `tests/test_pit_time_semantics.py` 新增回归测试 `test_pre_quarter_locatable_anomalies_three_way_parity`（仓库未留存失败首跑报告文件）。

---

## 本地服务 API 契约与范围边界

FastAPI 服务（[src/lake/api/app.py](src/lake/api/app.py)）提供 4 条契约路由：`GET /healthz`（就绪探测，未就绪 `503`）、`POST /v1/features/online`（单条或 `1..256` 批量点查，强校验 `pu_location_id` `1..265` 与带时区 `event_ts`）、`GET /v1/metadata/snapshots`（游标分页元数据）、`GET /v1/lineage/graph`（表级/字段级 DAG 血缘）。

**范围边界与已知限制**：
- 本地单机原型（DuckDB + PyArrow + 本机 PG 18 + FastAPI），非分布式数仓集群或生产级在线特征平台。
- `src/lake/orchestration/exporters.py` 仅将 10 节点 DAG **导出内存工作流规格（可选生成原生对象），未部署调度**；`sql/002_iceberg_spark_mapping.sql` 仅作静态 SQL 映射参考。
- 五层单文件输出（`file_count = 1`）导致 `Gini = 0.0`、`Top10 = 100.0%`，属布局结果而非多分区倾斜治理。
- `9.67 ms` 为本机单行表 `fs.release_head` 事务更新时间；`p95 = 12.862 ms / 1,190.42 RPS` 为同机回环只读压测，**不代表生产 SLA/SLO**。

---

## 快速复现

```bash
pip install -r requirements.txt
pip install --no-deps -e .

lake-platform run-all --demo --fault-injection        # 演示模式（PCG64 seed=2026，60,000 行）
lake-platform run-all --full --fault-injection        # 全量模式（NYC TLC 2024 Q1，9,554,778 行）
python scripts/run_business_tradeoffs.py --mode full  # 生成成本权衡与离线周度可用性报表
lake-platform benchmark --mode full                   # 同机 HTTP 长连接点查压测（预算 p95 <= 15 ms）
lake-platform serve --mode full --host 127.0.0.1 --port 8000
python scripts/build_portal.py                        # 重编译单文件脱敏监控门户
python -m ruff check .
python -m pytest -q
```

目录主要新增：`docs/business_review_memo.md`、`reports/feature_ops_weekly_report.md`、`artifacts/cost_strategy_tradeoffs.csv`、`artifacts/weekly_feature_availability_report.csv`；其余工程目录、环境变量模板（[.env.example](.env.example)）及本地编排（[compose.yaml](compose.yaml)、[Dockerfile](Dockerfile)）保持不变。

## 验证状态

- 静态检查：`python -m ruff check .` 零告警通过
- 测试套件：`python -m pytest -q`（含 `tests/test_business_tradeoffs.py` 与 PostgreSQL 18 集成测试）
- 门户构建：`python scripts/build_portal.py` 生成单文件 `portal/index.html`
