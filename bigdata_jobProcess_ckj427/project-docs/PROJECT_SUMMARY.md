# 大数据招聘岗位数据处理项目

## 项目概述

这是一个基于 **Spark Streaming + Kafka + HBase + MySQL** 的大数据实时数据管道项目，用于爬取、清洗、分析招聘岗位数据，并通过 Web 仪表盘可视化展示。


---

## 技术栈

| 组件 | 技术 | 版本 |
|------|------|------|
| 分布式计算 | Apache Spark | 3.0.3 |
| 消息队列 | Kafka | 0.10 (Spark Streaming 集成) |
| 分布式数据库 | HBase | 2.1.9 |
| 关系型数据库 | MySQL | 5.1.49 驱动 |
| 序列化 | Jackson | 2.12.3 |
| 语言 | Scala 2.12.10 + Java 8 | - |
| Web 后端 | Flask (Python) | - |

---

## 项目架构

```
HDFS (CSV招聘数据)
       │
       ▼
┌─────────────────────┐
│ JobsdataProcess     │  Scala - Spark Batch 数据清洗
│ (数据清洗主程序)      │  - 解析CSV (#分隔)
└─────────┬───────────┘
          │ 清洗后写入
          ▼
     ┌─────────┐
     │  HBase   │  jobsdata 表 (列族 ckj)
     │  jobsdata │  rowkey: 岗位#城市#薪资#公司
     └────┬─────┘
          │
          ▼
┌─────────────────────┐
│ JobHBaseToKafka     │  Scala - Spark Batch 增量读取
│ (HBase→Kafka推送)    │  - 基于时间戳增量拉取
└─────────┬───────────┘
          │ 推送JSON消息
          ▼
     ┌─────────┐
     │  Kafka   │  topic: job_data_topic
     │ job_data │
     └────┬─────┘
          │
          ▼
┌─────────────────────┐
│ KafkaStreamSimple   │  Scala - Spark Structured Streaming
│ (Kafka数据消费分析)   │  - 解析薪资/学历/城市/经验/公司规模
│                     │  - 多维聚合 → MySQL
└─────────┬───────────┘
          │ 写入统计结果
          ▼
     ┌─────────┐
     │  MySQL   │  jobsdata 库
     │  (5张表) │  - overview_stats (总览)
     │          │  - edu_stats (学历)
     │          │  - city_stats (城市)
     │          │  - exp_stats (经验)
     │          │  - company_size_stats (规模)
     └────┬─────┘
          │
          ▼
┌─────────────────────┐
│ Flask Web App       │  Python - jobs_dashboard
│ (可视化仪表盘)       │  - REST API (6个端点)
└─────────┬───────────┘
          │
          ▼
     ┌─────────┐
     │  ECharts │  前端图表渲染
     │  HTML   │
     └─────────┘
```

---

## 数据流向详解

### 第一阶段：数据清洗 (JobsdataProcess.scala)

- **输入**：HDFS 上的 CSV 文件 (`/csv/jobsdata/*`)，以 `#` 分隔
- **处理**：
  - 去除空行、表头行
  - 拆分岗位名称与城市 (如 `数据分析师[广州]`)
  - 拆分经验与学历字段 (如 `经验3-5年 / 本科`)
  - 过滤应届/实习岗位 (关键词：应届、在校、实习生)
  - 按 `岗位+城市+薪资+公司` 去重
  - 全链路计数器输出统计日志
- **输出**：写入 HBase `jobsdata` 表 (列族 `ckj`)

### 第二阶段：HBase → Kafka 推送 (JobHBaseToKafkaProducer.scala)

- **机制**：基于 HBase Cell 时间戳的增量同步
- **持久化**：`last_sync_timestamp.dat` 记录上次同步的最大时间戳
- **处理**：
  - 使用 Spark + HBase TableInputFormat 读取增量数据
  - Scan 设置 `TimeRange(lastSyncTs+1, Long.MAX_VALUE)`
  - 将每行数据序列化为 JSON，发送到 Kafka `job_data_topic`
  - 每个分区收集最大时间戳，Driver 端聚合全局最大值
- **输出**：Kafka topic `job_data_topic`

### 第三阶段：流式分析 (KafkaStreamSimpleConsumer.scala)

- **引擎**：Spark Structured Streaming (微批，30秒触发)
- **处理**：
  - 消费 Kafka JSON 消息
  - 解析薪资范围 (如 `8k-15k` → min=8, max=15, avg=11.5)
  - 学历归类 (本科/硕士/博士/大专/不限)
  - 经验归类 (1年以下/1-3年/3-5年/5-10年/10年以上)
  - 城市名简化 (去除区域后缀)
  - 公司规模归类 (小型<50/中型50-500/大型>500)
  - 各维度聚合统计 (数量+平均/最低/最高薪资)
  - 与 MySQL 历史数据加权合并，覆盖写入
- **输出**：MySQL 5张统计表

### 第四阶段：Web 仪表盘 (Flask + ECharts)

- **后端**：Flask 提供 6 个 REST API 端点
  - `GET /` — 仪表盘首页
  - `GET /api/overview` — 总览数据 (总岗位数、薪资范围等)
  - `GET /api/city` — 城市薪资排行 (Top 20)
  - `GET /api/company_size` — 公司规模统计
  - `GET /api/education` — 学历分布统计
  - `GET /api/experience` — 经验要求统计
- **前端**：HTML + ECharts 图表渲染

---

## 项目结构

```
bigdata_jobProcess_ckj427/
├── pom.xml                          # Maven 父工程 (依赖管理)
├── process/                         # 数据处理模块
│   ├── pom.xml                      # Maven 子模块
│   └── src/main/
│       ├── java/com/inspur/zyy/
│       │   └── Main.java            # 入口 (占位)
│       └── scala/
│           ├── JobsdataProcess.scala           # 数据清洗
│           ├── JobHBaseToKafkaProducer.scala   # HBase→Kafka
│           └── KafkaStreamSimpleConsumer.scala # Kafka流式分析
├── web/jobs_dashboard/              # Web 仪表盘
│   ├── app.py                       # Flask 后端
│   └── templates/index.html         # 前端页面
├── checkpoint_kafka_analyzer/       # Spark Streaming checkpoint
├── last_sync_timestamp.dat          # HBase→Kafka 增量同步时间戳
└── project-docs/                    # 本项目文档目录
    └── PROJECT_SUMMARY.md           # 本文档
```

---

## 核心配置

| 配置项 | 值 |
|--------|-----|
| HDFS Master | `hdfs://master:9000` |
| ZooKeeper | `master:2181` |
| Kafka Broker | `master:9092` |
| MySQL | `master:3306/jobsdata` (root/123456) |
| HBase 表 | `jobsdata` (列族 `ckj`) |
| Kafka Topic | `job_data_topic` |
| Web 端口 | `5000` |

---

## 运行方式

1. **数据清洗**：`spark-submit JobsdataProcess.scala <日期>`
2. **HBase→Kafka**：`spark-submit JobHBaseToKafkaProducer.scala`
3. **流式分析**：`spark-submit KafkaStreamSimpleConsumer.scala`
4. **Web 服务**：`python app.py` (Flask, port 5000)

---

## 关键设计特点

- **增量同步**：通过 HBase Cell 时间戳 + 本地文件持久化实现 HBase→Kafka 的增量数据推送，避免全量扫描
- **流式聚合**：Structured Streaming 微批处理，每 30 秒聚合一次，与 MySQL 历史数据加权合并
- **全链路监控**：数据清洗阶段每个过滤步骤都有计数器，输出详细日志便于追踪数据质量
- **容错设计**：Kafka Producer 分区内独立创建/关闭，异常捕获不中断整个作业
