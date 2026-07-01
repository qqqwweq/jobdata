package com.inspur.zyy

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger
import org.apache.spark.sql.types._

import java.sql.DriverManager
import java.util.Properties

/**
 * Kafka数据消费分析主程序
 *
 * 消费 HBaseSeqToKafka 推送到 job_data_topic 的JSON消息，
 * 解析薪资、学历、经验、城市、公司规模等维度，
 * 进行多维聚合分析后将结果写入MySQL，供Web展示。
 *
 * MySQL连接：ckj_bigdata_mysql / jobsdata / root / 123456
 * MySQL主机：master
 *
 * 分析维度：
 * 1. 学历分布统计（本科/硕士/大专等数量和薪资）
 * 2. 城市薪资影响
 * 3. 公司规模对薪资影响
 * 4. 工作经验对薪资影响
 * 5. 总体概览数据
 */
object KafkaStreamSimpleConsumer {

  // ======================== 配置常量 ========================
  private val MYSQL_URL = "jdbc:mysql://master:3306/jobsdata?useSSL=false&characterEncoding=utf-8&serverTimezone=Asia/Shanghai"
  private val MYSQL_USER = "root"
  private val MYSQL_PASSWORD = "123456"
  private val KAFKA_BROKERS = "master:9092"
  private val TOPIC_NAME = "job_data_topic"

  // ======================== 辅助方法 ========================

  /** MySQL JDBC连接属性 */
  private def mysqlProps(): Properties = {
    val props = new Properties()
    props.setProperty("user", MYSQL_USER)
    props.setProperty("password", MYSQL_PASSWORD)
    props.setProperty("driver", "com.mysql.jdbc.Driver")
    props.setProperty("useSSL", "false")
    props.setProperty("characterEncoding", "utf-8")
    props
  }

  /** 初始化MySQL表结构（不存在则创建） */
  private def initMySQLTables(): Unit = {
    val conn = DriverManager.getConnection(MYSQL_URL, MYSQL_USER, MYSQL_PASSWORD)
    val stmt = conn.createStatement()

    try {
      // 先删旧表再重建——保证列名与DataFrame完全一致
      // (开发阶段表结构尚未稳定，生产环境稳定后可去掉DROP改为CREATE IF NOT EXISTS)
      Seq("overview_stats", "company_size_stats", "exp_stats", "city_stats", "edu_stats")
        .foreach(t => stmt.execute(s"DROP TABLE IF EXISTS $t"))

      // 学历统计表
      stmt.execute(
        """CREATE TABLE IF NOT EXISTS edu_stats (
          |  education_level VARCHAR(50) PRIMARY KEY COMMENT '学历等级',
          |  job_count INT DEFAULT 0 COMMENT '职位数量',
          |  avg_salary DECIMAL(10,2) DEFAULT 0.00 COMMENT '平均薪资(K)',
          |  min_salary DECIMAL(10,2) DEFAULT 0.00 COMMENT '最低薪资(K)',
          |  max_salary DECIMAL(10,2) DEFAULT 0.00 COMMENT '最高薪资(K)'
          |) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='学历分布统计'
          |""".stripMargin)

      // 城市薪资统计表
      stmt.execute(
        """CREATE TABLE IF NOT EXISTS city_stats (
          |  city_name VARCHAR(100) PRIMARY KEY COMMENT '城市',
          |  job_count INT DEFAULT 0 COMMENT '职位数量',
          |  avg_salary DECIMAL(10,2) DEFAULT 0.00 COMMENT '平均薪资(K)',
          |  min_salary DECIMAL(10,2) DEFAULT 0.00 COMMENT '最低薪资(K)',
          |  max_salary DECIMAL(10,2) DEFAULT 0.00 COMMENT '最高薪资(K)'
          |) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='城市薪资统计'
          |""".stripMargin)

      // 工作经验薪资统计表
      stmt.execute(
        """CREATE TABLE IF NOT EXISTS exp_stats (
          |  experience_level VARCHAR(50) PRIMARY KEY COMMENT '经验等级',
          |  job_count INT DEFAULT 0 COMMENT '职位数量',
          |  avg_salary DECIMAL(10,2) DEFAULT 0.00 COMMENT '平均薪资(K)',
          |  min_salary DECIMAL(10,2) DEFAULT 0.00 COMMENT '最低薪资(K)',
          |  max_salary DECIMAL(10,2) DEFAULT 0.00 COMMENT '最高薪资(K)'
          |) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='工作经验薪资统计'
          |""".stripMargin)

      // 公司规模薪资统计表
      stmt.execute(
        """CREATE TABLE IF NOT EXISTS company_size_stats (
          |  company_size VARCHAR(50) PRIMARY KEY COMMENT '公司规模',
          |  job_count INT DEFAULT 0 COMMENT '职位数量',
          |  avg_salary DECIMAL(10,2) DEFAULT 0.00 COMMENT '平均薪资(K)',
          |  min_salary DECIMAL(10,2) DEFAULT 0.00 COMMENT '最低薪资(K)',
          |  max_salary DECIMAL(10,2) DEFAULT 0.00 COMMENT '最高薪资(K)'
          |) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='公司规模薪资统计'
          |""".stripMargin)

      // 总览统计表
      stmt.execute(
        """CREATE TABLE IF NOT EXISTS overview_stats (
          |  stat_key VARCHAR(50) PRIMARY KEY COMMENT '统计项',
          |  stat_value VARCHAR(200) DEFAULT '' COMMENT '统计值',
          |  update_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间'
          |) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='数据总览'
          |""".stripMargin)

      println("===== MySQL表结构初始化完成 =====")
    } catch {
      case e: Exception =>
        println(s"MySQL表初始化异常: ${e.getMessage}")
        e.printStackTrace()
    } finally {
      stmt.close()
      conn.close()
    }
  }

  /**
   * 聚合并合并写入MySQL（读取旧数据 + 新批次聚合 → 合并 → 覆盖写入）
   *
   * @param batchDF      当前批次解析后的数据
   * @param tableName    MySQL表名
   * @param groupCol     分组列名
   * @param spark        SparkSession
   */
  private def mergeAndSave(
                            batchDF: DataFrame,
                            tableName: String,
                            groupCol: String,
                            spark: SparkSession
                          ): Unit = {
    import spark.implicits._

    // 1. 计算当前批次的聚合
    val batchAgg = batchDF.groupBy(groupCol).agg(
      count("*").cast("int").as("job_count"),
      round(avg("salary_avg_k"), 2).as("avg_salary"),
      round(min("salary_min_k"), 2).as("min_salary"),
      round(max("salary_max_k"), 2).as("max_salary")
    ).filter($"$groupCol".isNotNull && $"$groupCol" =!= "unknown" && $"$groupCol" =!= "")

    // 2. 读取MySQL已有数据
    var existingDF = spark.read.jdbc(MYSQL_URL, tableName, mysqlProps())
      .select(groupCol, "job_count", "avg_salary", "min_salary", "max_salary")

    // 3. 合并新旧数据，重新汇总（加权平均）
    val mergedDF = existingDF.unionByName(batchAgg)
      .groupBy(groupCol)
      .agg(
        sum("job_count").cast("int").as("job_count"),
        round(sum(col("job_count") * col("avg_salary")) / sum("job_count"), 2).as("avg_salary"),
        min("min_salary").as("min_salary"),
        max("max_salary").as("max_salary")
      )

    // 4. 覆盖写入MySQL
    mergedDF.write
      .mode("overwrite")
      .option("batchsize", "50")
      .jdbc(MYSQL_URL, tableName, mysqlProps())
  }

  // ======================== 主程序 ========================

  def main(args: Array[String]): Unit = {
    System.setProperty("HADOOP_USER_NAME", "root")

    val spark = SparkSession.builder()
      .appName("KafkaDataAnalyzer")
      .master("local[*]")
      .getOrCreate()
    import spark.implicits._
    import org.apache.spark.sql.functions.{from_json, col}
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.session.timeZone", "Asia/Shanghai")

    // 初始化MySQL表
    initMySQLTables()

    // ================== 1. 从Kafka读取流数据 ==================
    val kafkaDF = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", KAFKA_BROKERS)
      .option("subscribe", TOPIC_NAME)
      .option("startingOffsets", "latest")
      .option("failOnDataLoss", "false")
      .option("maxOffsetsPerTrigger", "10000")
      .load()
      .selectExpr("CAST(value AS STRING) AS json_str")

    // ================== 2. 解析JSON ==================
    val jsonSchema = StructType(Array(
      StructField("rowKey", StringType, nullable = true),
      StructField("id", StringType, nullable = true),
      StructField("companyName", StringType, nullable = true),
      StructField("eduRequire", StringType, nullable = true),
      StructField("expRequire", StringType, nullable = true),
      StructField("jobName", StringType, nullable = true),
      StructField("companynum", StringType, nullable = true),
      StructField("salary", StringType, nullable = true),
      StructField("workCity", StringType, nullable = true)
    ))

    val parsedDF = kafkaDF
      .select(from_json($"json_str", jsonSchema).alias("data"))
      .select("data.*")
      .filter($"salary".isNotNull && $"salary" =!= "unknown")

    // ================== 3. 维度提取和薪资解析 ==================
    val analyzedDF = parsedDF
      // 薪资解析: "6k-8k" → min=6, max=8, avg=7 (单位：千)
      .withColumn("salary_min_k",
        when($"salary".rlike("\\d+\\.?\\d*k"), regexp_extract($"salary", "(\\d+\\.?\\d*)k", 1).cast("double"))
          .otherwise(lit(null)))
      .withColumn("salary_max_k",
        when($"salary".rlike("\\d+\\.?\\d*k-\\d+\\.?\\d*k"),
          regexp_extract($"salary", "-(\\d+\\.?\\d*)k", 1).cast("double"))
          .otherwise(lit(null)))
      .withColumn("salary_avg_k",
        round(($"salary_min_k" + $"salary_max_k") / 2.0, 2))
      // 过滤无效薪资
      .filter($"salary_avg_k".isNotNull)

      // 学历归类: "经验3-5年 / 本科" → "本科"
      .withColumn("education_level",
        when($"eduRequire".contains("本科"), "本科")
          .when($"eduRequire".contains("硕士"), "硕士")
          .when($"eduRequire".contains("博士"), "博士")
          .when($"eduRequire".contains("大专"), "大专")
          .when($"eduRequire".contains("不限"), "不限")
          .otherwise("其他"))

      // 经验归类: "经验3-5年" → "3-5年"
      .withColumn("experience_level",
        when($"expRequire".contains("在校/应届") || $"expRequire".contains("应届"), "应届/在校")
          .when($"expRequire".contains("1年以下"), "1年以下")
          .when($"expRequire".contains("1-3年"), "1-3年")
          .when($"expRequire".contains("3-5年"), "3-5年")
          .when($"expRequire".contains("5-10年"), "5-10年")
          .when($"expRequire".contains("10年以上") || $"expRequire".contains("10年"), "10年以上")
          .when($"expRequire".contains("不限"), "经验不限")
          .otherwise("其他"))

      // 城市名简化: "上海·浦东新区" → "上海"
      .withColumn("city_name",
        when($"workCity".contains("·"), split($"workCity", "·")(0))
          .otherwise($"workCity"))

      // 公司规模归类: "15-50人" / "少于15人" → 小型
      .withColumn("company_size",
        when($"companynum".contains("少于15") || $"companynum".contains("15-50人"), "小型(<50人)")
          .when($"companynum".contains("50-150") || $"companynum".contains("150-500"), "中型(50-500人)")
          .when($"companynum".contains("500-2000") || $"companynum".contains("2000人以上"), "大型(>500人)")
          .otherwise("其他"))

    // ================== 4. 流式处理并写入MySQL ==================
    val query = analyzedDF.writeStream
      .trigger(Trigger.ProcessingTime("30 seconds"))
      .foreachBatch { (batchDF: DataFrame, batchId: Long) =>
        val recordCount = batchDF.count()
        println(s"===== 批次[$batchId] 收到 $recordCount 条有效数据 =====")

        if (recordCount > 0) {
          // 各维度聚合合并写入
          mergeAndSave(batchDF, "edu_stats", "education_level", spark)
          println(s"  ✅ 学历统计已更新")

          mergeAndSave(batchDF, "city_stats", "city_name", spark)
          println(s"  ✅ 城市薪资统计已更新")

          mergeAndSave(batchDF, "exp_stats", "experience_level", spark)
          println(s"  ✅ 工作经验统计已更新")

          mergeAndSave(batchDF, "company_size_stats", "company_size", spark)
          println(s"  ✅ 公司规模统计已更新")

          // 总览数据
          updateOverviewStats(batchDF, spark)
          println(s"  ✅ 总览数据已更新")

          println(s"===== 批次[$batchId] 全部写入MySQL完成 =====")
        }
      }
      .option("checkpointLocation", "./checkpoint_kafka_analyzer")
      .start()

    println("""
      |============================================
      |  Kafka数据分析消费端已启动
      |  监听topic: job_data_topic
      |  分析结果写入: master:3306/jobsdata
      |  每30秒处理一批次
      |============================================
      |""".stripMargin)

    query.awaitTermination()
  }

  // ======================== 总览统计 ========================

  /**
   * 更新总览统计表 overview_stats
   */
  private def updateOverviewStats(batchDF: DataFrame, spark: SparkSession): Unit = {
    import spark.implicits._

    // 读取MySQL已有总览数据
    var existingMap = Map.empty[String, String]
    try {
      existingMap = spark.read.jdbc(MYSQL_URL, "overview_stats", mysqlProps())
        .select("stat_key", "stat_value")
        .collect()
        .map(row => row.getString(0) -> row.getString(1))
        .toMap
    } catch {
      case _: Exception => // 表可能为空
    }

    // 从已有总览获取累计值
    val existingTotalJobs = existingMap.getOrElse("total_jobs", "0").toLong
    val existingTotalSalary = existingMap.getOrElse("total_salary_sum", "0").toDouble

    // 当前批次统计
    val batchAgg = batchDF.agg(
      count("*").as("batch_count"),
      sum("salary_avg_k").as("batch_salary_sum"),
      avg("salary_avg_k").as("batch_avg_salary"),
      min("salary_min_k").as("global_min_salary"),
      max("salary_max_k").as("global_max_salary")
    ).collect().head

    val batchCount = batchAgg.getLong(0)
    val batchSalarySum = batchAgg.getDouble(1)
    val batchAvgSalary = Option(batchAgg.get(2)).map(_.toString.toDouble).getOrElse(0.0)
    val globalMin = Option(batchAgg.get(3)).map(_.toString.toDouble).getOrElse(0.0)
    val globalMax = Option(batchAgg.get(4)).map(_.toString.toDouble).getOrElse(0.0)

    // 累计值
    val totalJobs = existingTotalJobs + batchCount
    val totalSalarySum = existingTotalSalary + batchSalarySum
    val totalAvgSalary = if (totalJobs > 0) BigDecimal(totalSalarySum / totalJobs).setScale(2, BigDecimal.RoundingMode.HALF_UP).toDouble else batchAvgSalary

    // 覆盖写入总览数据
    val overviewData = Seq(
      ("total_jobs", totalJobs.toString),
      ("total_salary_sum", totalSalarySum.toString),
      ("avg_salary_k", totalAvgSalary.toString),
      ("min_salary_k", globalMin.toString),
      ("max_salary_k", globalMax.toString),
      ("update_time", new java.text.SimpleDateFormat("yyyy-MM-dd HH:mm:ss")
        .format(new java.util.Date()))
    )

    val overviewDF = overviewData.toDF("stat_key", "stat_value")
    overviewDF.write
      .mode("overwrite")
      .option("batchsize", "50")
      .jdbc(MYSQL_URL, "overview_stats", mysqlProps())
  }
}
