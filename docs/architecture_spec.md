# 湖仓批处理与时点特征平台 | 架构与评测契约 v1

本项目独立完成纽约出租车批次接入、质量拦截、历史特征回放、在线查询与元数据审计。
发布单位为同一数据模式、同一规则版本下的一组湖仓表和一份在线特征集。
下文的阈值是验收条件。运行记录必须标明真实或演示模式，缺失的实测结果不得填零。

## 1. 数据边界与批次身份

- 全量模式从项目根目录只读挂载 `../nyc-tlc-lakehouse-tuning/data/iceberg_warehouse/lakehouse/bronze_trips/data/`。
- 输入基线为 NYC TLC 2024 Q1 的 14 个 Parquet 文件，共 9,554,778 笔。接入时逐文件核验并汇总。
- 原目录禁止写入、重排和生成缓存。所有中间表、DuckDB 临时文件、清单和日志均留在本项目。
- PyArrow 先读页脚，按相对文件名、行组号和组内序号顺序扫描，每批最多 65,536 行。
- 标识字段包括 `VendorID, PULocationID, DOLocationID, RatecodeID, payment_type`。
- 行程字段包括 `tpep_pickup_datetime, tpep_dropoff_datetime, passenger_count, trip_distance`。
- 金额字段包括 `fare_amount, tip_amount, total_amount, congestion_surcharge`，原始精度保留至 Bronze。
- 接入清单记录源相对名、字节数、SHA-256、行数、物理类型与时区。缺文件或总量不符阻止基线发布。
- `source_row_id` 取文件摘要、行组和组内序号的规范编码哈希。相同行程的不同源行保留独立身份。
- `--demo` 用固定 PCG64、`seed=2026` 生成 60,000 笔，2024 年 1 至 3 月各 20,000 笔。
- 区域域为 1 至 265，前 10 区合计抽样概率 0.60。保留空小时、月界、夏令时跳变和窗界两侧样本。
- 坏批在三月分区的副本上注入，替换原行且保持总量。演示和真实模式使用独立的清单、指针与数据库。
- `batch_id` 取模式、排序后的输入摘要、逻辑批次、代码版本、参数及规则摘要的 SHA-256。
- 同一批次重试沿用身份。修订文件按逻辑分区替换旧清单，禁止将新旧分区同时累加。

## 2. 模块与数据流

| 相对目录 | 职责与外部边界 |
|---|---|
| `src/lake/ingest/` | 只读源适配、演示生成、类型核验与分区登记 |
| `src/lake/storage/` | DuckDB 转换、PyArrow 写入、清单校验与快照定位 |
| `src/lake/orchestration/` | 任务调度、重试、故障注入、发布及回滚 |
| `src/lake/quality/` | 八项契约、隔离原因、基线冻结和审计 |
| `src/lake/features/` | 小时聚合、独立离线回放、在线同步及全量核对 |
| `src/lake/api/` | FastAPI、连接池、元数据、血缘和门户导出 |
| `sql/`、`tests/` | PostgreSQL 迁移、Spark 映射、单测、集成与压测 |

### 分层粒度

1. Bronze 追加原始列、来源键和批次身份。按源分区读取，保留异常、空值和重复业务记录。
2. Silver 统一字段名、金额和 UTC 时间。每个源键只能进入 Silver 或 Quarantine 之一。
3. Quarantine 保存来源键、命中原因数组、可识别区域和事件时间。原值仅限内部审计。
4. 发布前断言两路键集合互斥、并集等于 Bronze，且三层各自无重复来源键。
5. Gold 按 `(pu_location_id, hour_start)` 汇总需求、总营收、小费合计、拥堵附加费及收费行数。
6. 另存车费和、小费率和、有效费率数、可定位异常数及候选数，禁止对小时均值再做等权平均。
7. 补齐区域与 UTC 小时网格，空小时计数和金额为零，缺失均值用 NULL 表达。
8. 迟到或更正记录同时标记旧、新区域与小时，重算受影响窗口及同一时刻全区域热度排名。

### 不可变版本

- 目录样式为 `warehouse/{mode}/{snapshot_id}/{layer}/`，四层各含 Parquet 和 `manifest.json`。
- 根清单关联四层及离线特征清单。每份清单都含 `snapshot_id`、`parent_snapshot_id`、`batch_id`。
- 首版父键为空。子版记录 schema 摘要、规则版本、事件范围、输入及输出行数、文件相对路径、大小与校验和。
- 版本号由父键、批次身份和输出逻辑摘要确定。审计时间、执行机器与重试次数不参与计算。
- 文件先写同卷临时目录，关闭并校验后原子重命名。清单列出完整有效文件集，可引用祖先的未变文件。
- 已封存文件永不覆盖。回溯按指定清单读取，禁止扫描整个仓库拼表或将隔离行并回 Silver。
- PostgreSQL 单行 `fs.release_head` 保存 `current_snapshot` 与递增代号，作为在线和离线读者的唯一发布入口。
- 指针切换为 O(1)。文件生成、在线表恢复和全表核对独立计时，不能计入常数时间承诺。
- 读请求在一致性事务内固定指针，离线作业持有对应清单引用。提交前崩溃留下的候选不对读者可见。

## 3. 可重入 DAG 与门禁

`discover → bronze → classify → quality → gold → offline → stage_online → parity → publish → audit`

- 轻量执行器按依赖拓扑运行，节点键为批次、父版本、节点名和输入摘要。成功且产物校验通过才能跳过。
- 每次尝试记录开始、结束、状态、输入输出摘要、错误码和重试序号。暂时性 I/O 失败最多重试两次。
- 质量失败直接进入隔离与回滚分支。无法解析的 Schema 登记原文件与原因，依赖列的检查标为不可计算并阻断。
- 导出 Airflow DAG 和 Prefect flow 时复用同一节点函数、依赖、重试和失败分支，测试比较拓扑及失败路径。
- 质量统计在隔离前的候选批上计算。除特别注明外分母为该批全部原始行，空批直接失败。
- 首发使用冻结的同模式输入清单和预先核准的分布基线，后续用同覆盖范围的上一成功版本。
- 无可比基线时必须先登记独立基准及来源。按天数折算跨月批量，禁止用待测批临时覆盖基准。

| 编号 | 断言与默认通过界限 | 记录证据 |
|---|---|---|
| DQ01 | 上车区域或上下车时间为空的行占比 ≤ 0.1% | 分字段空数与并集数 |
| DQ02 | 负车费行占比 ≤ 5% | 负值行数与最小车费 |
| DQ03 | 时长大于 24h 的行占比 ≤ 0.5% | 超长数与最大时长 |
| DQ04 | 候选日均行数 ≥ 基准日均行数的 80% | 两侧覆盖日数和原始计数 |
| DQ05 | 必需列、逻辑类型、时区语义与登记 Schema 一致 | 新增、删除和类型差异 |
| DQ06 | 固定区域分桶的 PSI ≤ 0.20 | 各桶基准和候选概率 |
| DQ07 | 行程量最大的十区合计占比 ≤ 75% | 排序后的区域与计数 |
| DQ08 | 上车时间超出约定季度的行占比 ≤ 0.1% | 越界数与最早、最晚时间 |

- PSI 使用 265 个区域加未知桶，两侧各桶计数加 0.5 后归一，计算 `Σ(p-q) ln(p/q)`。
- 行级隔离覆盖空键、非法区域、非有限必需金额、负车费、非正或超长时长、无效或越界上车时间。
- DQ05 只允许登记过的无损映射。额外列需版本化批准。任何阈值变化均生成新规则版本并重跑整批。
- 整批通过仍保留隔离行。文件大小倾斜单独监控，不得混入 DQ07 的区域计数。

### 发布与故障恢复

- 保存 `last_good_snapshot_id` 和发布代号。用事务锁定头行，父版本或代号变化时终止陈旧写入。
- 在同一事务内执行在线 UPSERT、删除候选缺失键、核对最终在线表、登记版本并更新指针，再一次提交。
- 候选失败先撤销在线事务，再调用 `rollback_to_snapshot(last_good_snapshot_id)`，独立事务追加失败与回滚审计。
- 若头仍为原版本且哈希一致，回滚幂等返回。若并发发布已推进，拒绝覆盖新头，记录冲突并重新读取。
- 显式历史恢复从目标离线清单重建在线表，重新核对后同事务切头。无成功父版时保持未发布并返回未就绪。
- `--fault-injection` 将三月前 10% 行的区域置空、随后 10% 车费置负，并再将 1% 行的上车时间移出季度。
- 演练前后比对 Gold 有序行摘要、在线全表有序摘要、主键集合与快照号，四项必须完全相等。
- 另在 UPSERT 后、提交前注入异常，验证事务撤销、隔离证据可追溯、失败批次在两张服务表命中数均为零。

## 4. Point-in-Time 特征语义

- 原始无时区时间按 `America/New_York` 解释，季度为当地 1 月 1 日至 4 月 1 日左闭右开。
- 不存在或无法消歧的本地时间隔离。入库统一 UTC 微秒，小时和 7d 分别按 3,600 和 604,800 秒计算。
- 请求键为 `(pu_location_id, event_ts)`，额外携带 `request_id` 区分重复请求，时间必须带偏移量。
- 对每个 `W ∈ {1h, 24h, 7d}`，上车时间严格位于 `[event_ts - W, event_ts)`，并要求 `available_ts < event_ts`。
- 正常行可用时间取完单时间与已知接入时间的较晚者。历史源无接入时间时用完单时间代理，在清单披露。
- 异常行只使用当时已可判定的异常，取检测所需字段的最晚可用时间。无法确定可用时间的行仅计入质量审计。
- 离线 AS-OF Join 以请求为左表，按区域匹配，时间过滤写在连接条件内，空窗请求仍须返回。
- 整点加速路径按上车小时和首次可用整点分桶，维护增量和与过期扣减。最终态 Gold 全小时值不可直接回填历史。
- 非整点回放按原始微秒边界裁剪，必须重算边缘小时和可见性，禁止向上取整或用最近未来特征替代。
- 每窗输出下列五项，共 15 列，列名用指标加 `_1h`、`_24h`、`_7d`，顺序写入特征注册表。

| 特征 | 定义 |
|---|---|
| `demand` | 窗内可见 Silver 行数 |
| `mean_fare` | 有效车费之和除以正常行数 |
| `mean_tip_rate` | 仅对车费为正且小费有效的行求 `tip_amount / fare_amount` 的算术平均 |
| `anomaly_ratio` | 同窗可定位且可见的异常行数除以正常与此类异常行数之和 |
| `heat_percentile` | 同时刻同窗全区域需求升序 `(rank - 1) / 264`，并列取最小名次 |

- 金额先按分四舍五入，逐行费率定点保留 12 位再聚合，零分母返回 NULL，禁止产生 NaN 或无穷值。
- 历史覆盖不足返回 `partial_window=true`，记录数据起点。无观测窗口与观测完整的零需求窗口可区分。
- 离线采样固定种子 2026，按月和区域热度分层，包含整点、非整点、恰好窗首、窗尾及前后 1 微秒。
- 在线按请求向下取 UTC 整点 `feature_hour`，返回实际 `as_of_ts=feature_hour`，严禁将其标作非整点精确特征。
- 离线重放在线请求时以返回的 `as_of_ts` 为截止点。原始非整点离线结果单独对照逐行扫描参考值。

## 5. PostgreSQL 18 与一致性

| 表 | 主键及必要列 |
|---|---|
| `fs.zone_online_features` | 主键 `(pu_location_id, feature_hour)`，另存 15 列、覆盖标志、快照号与更新时间 |
| `fs.feature_snapshots` | 快照号主键，父版、清单摘要、规则版本、覆盖范围、状态及发布时刻 |
| `fs.lineage_runs` | 运行号与节点、尝试号联合唯一，保存源表、目标表、字段表达式、批次与快照 |
| `fs.dq_audit_log` | 追加式审计号，运行号、规则、实测值、阈值、结论、回滚前后版本及原因 |
| `fs.release_head` | 单例主键，当前快照外键与并发代号 |

- 在线先 COPY 到隔离暂存表，对复合键建唯一约束。用 `ON CONFLICT (pu_location_id, feature_hour) DO UPDATE` 同步。
- 同版本同内容重放不更新行及时间戳。事务内先验证目标键域，禁止空候选触发整表清除。
- Offline-vs-Online Parity 对该版本所有区域和小时做 FULL OUTER JOIN，双方非空，键数等于预期网格大小。
- 独立离线计算与在线物化逐行逐列比较，缺失键、额外键、重复键、快照号或 NULL 位置差异都必须为零。
- 整数、时间及标志完全一致，有限浮点列每列最大绝对误差 `<= 1e-9`，覆盖率 100% 才可标记零漂移。
- 保存每列比较数、最大误差、差异数和首个差异键。抽样查询成功不能替代全量发布门禁。

## 6. Iceberg DDL 与 Spark SQL 映射

在已配置 Iceberg SparkCatalog 的 `local` 目录和项目专用命名空间执行下列脚本，Spark 会话使用 UTC。
导出器按一个已核验清单将四层完整 Parquet 投影到项目相对路径 `work/spark_input/`，每层携带业务快照号。
即使隔离区为空也写出带 Schema 的文件。以下脚本只操作独立的项目目录，按同一输入可重复刷新映射表。

```sql
SET spark.sql.session.timeZone=UTC;
CREATE NAMESPACE IF NOT EXISTS local.feature_lab;
CREATE OR REPLACE TABLE local.feature_lab.bronze USING iceberg
AS SELECT * FROM parquet.`work/spark_input/bronze`;
CREATE OR REPLACE TABLE local.feature_lab.silver USING iceberg
PARTITIONED BY (days(pickup_ts))
AS SELECT * FROM parquet.`work/spark_input/silver`;
CREATE OR REPLACE TABLE local.feature_lab.quarantine USING iceberg
AS SELECT * FROM parquet.`work/spark_input/quarantine`;
CREATE OR REPLACE TABLE local.feature_lab.gold USING iceberg
PARTITIONED BY (days(hour_start))
AS SELECT * FROM parquet.`work/spark_input/gold`;
SELECT snapshot_id, COUNT(*) AS zone_hours, SUM(demand) AS trips
FROM local.feature_lab.gold GROUP BY snapshot_id;
SELECT snapshot_id, parent_id, committed_at
FROM local.feature_lab.gold.snapshots ORDER BY committed_at DESC;
```

- 对照 Silver 行数与 Gold 需求和，校验每层键集合、金额及业务版本。记录各表原生 Iceberg 版本与业务版本映射。
- 四张表分别提交，全部通过后才登记映射。失败时保持原业务指针，仅可用已登记的原生版本组合回溯。

## 7. FastAPI、可观测性与门户

- Docker Compose 启动 PostgreSQL 18、一次性迁移、批处理与 API。源目录挂载为只读，数据库及仓库独立持久化。
- 服务从环境注入凭据。迁移完成且数据库健康后启动，API 账号限只读，审计写入使用单独作业身份。
- `GET /healthz` 返回数据库、清单可读性、当前快照和就绪状态。未发布或存储不可用返回 503。
- `POST /v1/features/online` 接收单个请求或 1 至 256 个请求组成的数组，按输入顺序返回，允许重复键。
- 每项含请求号、区域、请求时间、`snapshot_id`、`as_of_ts`、新鲜度秒数、覆盖标志及特征向量。
- 新鲜度为请求时间减实际截止时间。域外时间或无记录标记未命中，禁止静默借用其他版本或区域的数据。
- 非法区域、无时区时间或超长批次返回 422。批量使用集合连接，避免逐条往返和跨版本混读。
- `GET /v1/metadata/snapshots` 按提交时间及版本游标分页，返回父版、分层行数、门禁、隔离数和回滚记录。
- 每层列出文件数、平均字节、Gini 与 Top10 占比。按清单内有效 Parquet 字节升序排列为 `x₁…xₙ`。
- `Gini = Σ(2i-n-1)xᵢ / (nΣxᵢ)`，Top10 为最大十个文件的字节占比。空集或总字节为零返回 NULL。
- `GET /v1/lineage/graph` 以快照号过滤，输出表级与字段级节点、依赖边、表达式摘要及运行号。
- 血缘必须能从在线平均车费逆向追到 Silver 车费和 Bronze 原列。测试无悬空节点或同批次依赖环。
- `portal_snapshot.json` 只允许顶层 `schema_version, mode, generated_at, snapshot_id, layers, dq, parity, benchmark`。
- `layers` 仅含聚合规模与倾斜，`dq` 仅含规则计数及回滚状态，`parity` 仅含覆盖率、差异数和最大误差。
- `benchmark` 记录样本量、并发、p95、错误率和达标状态。未运行指标写 null，禁止路径、连接串、明细或原始错误。
- 导出前递归白名单校验，写临时文件后原子替换。门户以表格与趋势图展示，不直接渲染 JSON。

## 8. Pytest 与性能验收

- 在 PyCharm 将本项目设为工作目录，选择 pytest 运行 `tests/`。命令行等价入口为 `python -m pytest -q`。
- 单测覆盖种子复现、分区更正、行数守恒、八项规则逐项越界与等号、空批及不可解析 Schema。
- 时间测试对窗首、窗尾、延迟完单、跨月和夏令时手算断言。追加截止点及之后的行不得改变此前向量。
- 集成测试使用真实 PostgreSQL 18，验证重跑无增量、全表 parity、并发发布冲突、故障回滚和历史恢复。
- 合约测试覆盖四个端点、分页、批量顺序、越界、503、血缘及门户脱敏，Spark 映射单列验证结果。
- 全量验收核对 14 个文件及 9,554,778 行，禁止以演示结果代替。未挂载真实源时明确标记全量未执行。
- 压测固定已发布版本和 1,000 个有效点查键，预热 100 次后，10 并发各发 1,000 次，共 10,000 次。
- 同机 HTTP 长连接，关闭响应缓存，按客户端发出至读完响应计时。记录硬件、连接池、吞吐、p50、p95、p99。
- 超时及错误计入失败，最近秩第 9,500 个耗时须满足 `p95 <= 15 ms` 且零失败，单列冷启动数据。
- 发布报告分别标记正确性、恢复、全量一致性和性能。任一必测项缺证据时禁止宣称整体验收完成。
