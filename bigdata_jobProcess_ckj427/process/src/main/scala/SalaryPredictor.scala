import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.hbase.{HBaseConfiguration, HConstants}
import org.apache.hadoop.hbase.client.{Result, Scan}
import org.apache.hadoop.hbase.io.ImmutableBytesWritable
import org.apache.hadoop.hbase.mapreduce.TableInputFormat
import org.apache.hadoop.hbase.util.Bytes
import org.apache.spark.ml.evaluation.RegressionEvaluator
import org.apache.spark.ml.feature.{MinMaxScaler, StringIndexer, VectorAssembler}
import org.apache.spark.ml.regression.{RandomForestRegressionModel, RandomForestRegressor}
import org.apache.spark.sql.SparkSession
import org.apache.spark.SparkContext

/**
 * 招聘岗位薪资预测模型训练程序【本地调试专用版】
 * 已移除：岗位名称jobName特征，仅使用城市、学历、经验、公司规模预测薪资
 * 模型：RandomForestRegressor
 *
 * Spark 版本：3.0.3 / Scala 2.12
 * 运行方式：IDEA直接右键Run main，无需spark-submit
 *
 * HBase 配置：
 *   HBase 表: jobsdata (列族: ckj)
 *   ZK: master:2181
 *   HDFS: hdfs://master:9000
 *
 * 模型输出：
 *   HDFS 路径: /models/salary_predictor
 */
object SalaryPredictor {

  // ======================== 配置常量 ========================
  private val HDFS_MASTER: String = "hdfs://master:9000"
  private val ZK_ADDR: String = "master:2181"
  private val HBASE_TABLE: String = "jobsdata"
  private val HBASE_FAMILY: String = "ckj"
  private val MODEL_HDFS_PATH: String = "/models/salary_predictor"
  // 本地兜底保存路径（HDFS连不上时备用）
  private val LOCAL_MODEL_PATH: String = "./local_salary_model"
  private val UNKNOWN: String = "unknown"

  // 经验有序编码映射
  private val EXP_ORDER_MAP: Map[String, Double] = Map(
    "应届/在校" -> 0.0,
    "经验不限"   -> 0.5,
    "1年以下"    -> 1.0,
    "1-3年"     -> 2.0,
    "3-5年"     -> 3.0,
    "5-10年"    -> 4.0,
    "10年以上"   -> 5.0
  )

  // 学历有序编码映射
  private val EDU_ORDER_MAP: Map[String, Double] = Map(
    "中专"  -> 0.0,
    "大专"  -> 1.0,
    "本科"  -> 2.0,
    "硕士"  -> 3.0,
    "博士"  -> 4.0,
    "不限"  -> 2.5
  )

  // 公司规模有序编码映射
  private val SIZE_ORDER_MAP: Map[String, Double] = Map(
    "其他"          -> 2.0,
    "小型(<50人)"    -> 0.0,
    "中型(50-500人)" -> 1.0,
    "大型(>500人)"   -> 2.0
  )

  // ======================== 主程序 ========================

  def main(args: Array[String]): Unit = {
    System.setProperty("HADOOP_USER_NAME", "root")
    // Windows本地Hadoop兼容，消除本地库警告
    System.setProperty("hadoop.home.dir", "D:/hadoop-2.7.7") // 替换为你本地Hadoop路径，没有就注释此行

    val spark = SparkSession.builder()
      .appName("SalaryPredictor-LocalDebug")
      .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      // ========== 本地调试核心开启 ==========
      .master("local[*]")
      // 本地内存资源优化
      .config("spark.driver.memory", "4g")
      .config("spark.executor.memory", "4g")
      .getOrCreate()
    val sc = spark.sparkContext
    sc.setLogLevel("WARN") // 精简日志，只看警告+错误
    import spark.implicits._

    try {
      println("=" * 60)
      println("  【本地调试】招聘岗位薪资预测模型训练开始（已移除岗位名称特征）")
      println("=" * 60)

      // ---- Step 1: 从 HBase 读取原始数据 ----
      println("\n[Step 1] 从 HBase 读取原始招聘数据...")
      val rawDataDF = readFromHBase(spark, sc)
      val rawCount = rawDataDF.count()
      println(s"  读取到 $rawCount 条原始数据")

      if (rawCount < 10) {
        println("  数据量不足 10 条，无法训练模型，退出")
        sys.exit(1)
      }
      rawDataDF.show(10, truncate = false)

      // ---- Step 2: 解析薪资，提取数值 ----
      println("\n[Step 2] 解析薪资字段，提取数值...")
      val parsedDF = parseSalary(rawDataDF)
      val validCount = parsedDF.count()
      println(s"  解析后有效数据: $validCount 条")
      if (validCount < 10) {
        println("  有效数据不足 10 条，无法训练模型，退出")
        sys.exit(1)
      }

      // ---- Step 3: 特征工程（已剔除jobName文本特征） ----
      println("\n[Step 3] 特征工程处理（无岗位名称TF-IDF）...")
      val featuresDF = buildFeatures(parsedDF)
      val sampleVec = featuresDF.select("features").take(1)(0)
        .getAs[org.apache.spark.ml.linalg.Vector](0)
      println(s"  特征向量维度: ${sampleVec.size}")
      featuresDF.select("jobName", "workCity", "salary_avg_k", "features")
        .show(5, truncate = false)

      // ---- Step 4: 划分训练集 / 测试集 ----
      val Array(trainDF, testDF) = featuresDF.randomSplit(Array(0.8, 0.2), seed = 42)
      println(s"\n[Step 4] 数据集划分: 训练集 ${trainDF.count()} 条, 测试集 ${testDF.count()} 条")

      // ---- Step 5: 训练随机森林模型 ----
      println("\n[Step 5] 训练 Random Forest 回归模型...")
      val rf = new RandomForestRegressor()
        .setLabelCol("salary_avg_k")
        .setFeaturesCol("features")
        .setMaxDepth(8)
        .setMaxBins(64)
        .setNumTrees(100)
        .setSubsamplingRate(0.8)
        .setFeatureSubsetStrategy("sqrt")
        .setMinInstancesPerNode(3)
        .setSeed(42)

      val model = rf.fit(trainDF)
      println("  模型训练完成")

      // ---- Step 6: 模型评估 ----
      println("\n[Step 6] 模型评估...")
      val predictions = model.transform(testDF)

      val evaluatorRMSE = new RegressionEvaluator()
        .setLabelCol("salary_avg_k")
        .setPredictionCol("prediction")
        .setMetricName("rmse")
      val rmse = evaluatorRMSE.evaluate(predictions)
      println(s"  RMSE (均方根误差): $rmse")

      val evaluatorR2 = new RegressionEvaluator()
        .setLabelCol("salary_avg_k")
        .setPredictionCol("prediction")
        .setMetricName("r2")
      val r2 = evaluatorR2.evaluate(predictions)
      println(s"  R² (决定系数): $r2")

      // 打印特征重要性
      // 当前特征顺序：0=city_index，1=edu_scaled，2=exp_scaled，3=size_scaled
      println("\n  特征重要性:")
      val importances = model.featureImportances
      val featureImportanceMap = Map(
        "city_index"     -> importances(0),
        "edu_scaled"     -> importances(1),
        "exp_scaled"     -> importances(2),
        "size_scaled"    -> importances(3)
      )
      featureImportanceMap.toSeq.sortBy(-_._2).foreach { case (name, importance) =>
        println(f"    $name%-20s $importance%.4f")
      }

      // ---- Step 7: 保存模型（本地+HDFS双兼容） ----
      try {
        println(s"\n[Step 7] 尝试保存模型到 HDFS: $MODEL_HDFS_PATH")
        model.write.overwrite().save(HDFS_MASTER + MODEL_HDFS_PATH)
        println("  HDFS模型保存成功")
      } catch {
        case e: Exception =>
          println(s"  HDFS连接失败，降级保存到本地路径: $LOCAL_MODEL_PATH")
          model.write.overwrite().save(LOCAL_MODEL_PATH)
      }

      // ---- Step 8: 保存特征元数据 ----
      println("\n[Step 8] 保存特征映射元数据...")
      saveFeatureMetadata(spark, model)

      println("\n" + "=" * 60)
      println("  【本地调试】模型训练完成！")
      println(s"  RMSE: $rmse  |  R²: $r2")
      println("=" * 60)

    } catch {
      case e: Exception =>
        println(s"\n===== 模型训练异常 =====")
        e.printStackTrace()
        sys.exit(1)
    } finally {
      spark.stop()
      println("\n===== Spark 资源释放 =====")
    }
  }

  // ======================== HBase 读取 ========================

  /**
   * 从 HBase jobsdata 表读取原始数据
   * 返回 DataFrame: jobName, workCity, salary, eduRequire, expRequire, companynum
   */
  private def readFromHBase(spark: SparkSession, sc: SparkContext): org.apache.spark.sql.DataFrame = {
    import spark.implicits._

    val hbaseConf: Configuration = HBaseConfiguration.create()
    hbaseConf.set(HConstants.ZOOKEEPER_QUORUM, ZK_ADDR)
    hbaseConf.set(TableInputFormat.INPUT_TABLE, HBASE_TABLE)
    // 本地HBase超时优化
    hbaseConf.setInt("hbase.rpc.timeout", 60000)
    hbaseConf.setInt("hbase.client.operation.timeout", 60000)

    val scan = new Scan()
    scan.addFamily(Bytes.toBytes(HBASE_FAMILY))
    hbaseConf.set(
      TableInputFormat.SCAN,
      org.apache.hadoop.hbase.mapreduce.TableMapReduceUtil.convertScanToString(scan)
    )

    val hbaseRDD = sc.newAPIHadoopRDD(
      hbaseConf,
      classOf[TableInputFormat],
      classOf[ImmutableBytesWritable],
      classOf[Result]
    )

    hbaseRDD.flatMap { case (_, result) =>
      if (result.isEmpty) None
      else {
        def safeGet(col: String): String = {
          val bytes = result.getValue(Bytes.toBytes(HBASE_FAMILY), Bytes.toBytes(col))
          if (bytes == null || bytes.isEmpty) UNKNOWN
          else Bytes.toString(bytes).replace("\"", "").trim
        }

        Some(
          (
            safeGet("jobName"),
            safeGet("workCity"),
            safeGet("salary"),
            safeGet("eduRequire"),
            safeGet("expRequire"),
            safeGet("companynum")
          )
        )
      }
    }.toDF("jobName", "workCity", "salary", "eduRequire", "expRequire", "companynum")
  }

  // ======================== 薪资解析 ========================

  /**
   * 解析薪资字符串，提取平均薪资数值（单位：千/月）
   * 例: "8k-15k" → 11.5, "15k以上" → 15.0, "10000元" → 10.0
   */
  private def parseSalary(df: org.apache.spark.sql.DataFrame): org.apache.spark.sql.DataFrame = {
    import org.apache.spark.sql.functions._

    df
      .filter(col("salary").isNotNull && col("salary") =!= UNKNOWN && col("salary") =!= "")
      .withColumn("salary_avg_k", parseSalaryToDouble(col("salary")))
      .filter(col("salary_avg_k").isNotNull && col("salary_avg_k") > 0.0)
      .drop("salary")
  }

  /**
   * 将薪资字符串解析为 Double（单位：千元）
   * 支持的格式:
   *   "8k-15k" / "8K-15K" → 取均值
   *   "15k以上" / "15K以上"
   *   "10000" / "10000元" / "10000元/月" → 10.0
   */
  private def parseSalaryToDouble(salaryCol: org.apache.spark.sql.Column): org.apache.spark.sql.Column = {
    import org.apache.spark.sql.functions._

    // 统一清理：去掉各类引号、空格、破折号
    val cleaned = regexp_replace(
      regexp_replace(regexp_replace(salaryCol, "[\"']", ""), " ", ""),
      "–", "-"
    )

    when(
      // 格式: "8k-15k" / "8K-15K" → 取均值
      cleaned.rlike("(?i)^\\d+\\.?\\d*[k]\\-\\d+\\.?\\d*[k]$"),
      (regexp_extract(cleaned, "(?i)(\\d+\\.?\\d*)[k]", 1).cast("double") +
        regexp_extract(cleaned, "(?i)[k]-+(\\d+\\.?\\d*)", 1).cast("double")) / 2.0
    ).when(
      // 格式: "15k以上" / "15K以上"
      cleaned.rlike("(?i)^\\d+\\.?\\d*[k]以上$"),
      regexp_extract(cleaned, "(?i)(\\d+\\.?\\d*)[k]", 1).cast("double")
    ).when(
      // 格式: "10000" / "10000元" / "10000元/月"
      cleaned.rlike("^\\d+.*(元|$)"),
      regexp_replace(cleaned, "[^\\d.]", "").cast("double") / 1000.0
    ).otherwise(lit(null).cast("double"))
  }

  // ======================== 特征工程（已移除jobName文本特征） ========================

  /**
   * 构建完整的特征向量（已剔除岗位名称）
   * 保留特征：
   *   1. workCity → StringIndexer索引值（"深圳·福田"→"深圳"）
   *   2. eduRequire → 有序数值编码 → MinMaxScaler
   *   3. expRequire → 有序数值编码 → MinMaxScaler
   *   4. companynum → 有序数值编码 → MinMaxScaler
   *
   * 最终特征顺序：city_index(0) + edu_scaled(1) + exp_scaled(2) + size_scaled(3)
   */
  private def buildFeatures(df: org.apache.spark.sql.DataFrame): org.apache.spark.sql.DataFrame = {
    import org.apache.spark.sql.functions._

    var processedDF = df.na.fill(UNKNOWN)

    // ---- 0. 城市预处理: 取"·"之前的主城市名 ----
    // "深圳·福田区" → "深圳", "北京·海淀区" → "北京", "上海" → "上海"
    processedDF = processedDF.withColumn(
      "workCity",
      when(col("workCity").contains("·"), split(col("workCity"), "·")(0))
        .otherwise(col("workCity"))
    )
    println(s"  城市去子区域后唯一城市数: ${processedDF.select("workCity").distinct().count()}")

    // ---- 1. 城市 → StringIndexer 索引值 ----
    val cityIndexer = new StringIndexer()
      .setInputCol("workCity")
      .setOutputCol("city_index")
      .setHandleInvalid("keep")

    val encodedDF = cityIndexer.fit(processedDF).transform(processedDF)
      .withColumn("city_index", col("city_index").cast("double"))

    // ---- 2-4. 学历 / 经验 / 公司规模 → 有序数值编码 ----
    val eduOrderUDF = udf((key: String) => EDU_ORDER_MAP.getOrElse(key, 2.0))
    val expOrderUDF = udf((key: String) => EXP_ORDER_MAP.getOrElse(key, 2.0))
    val sizeOrderUDF = udf((key: String) => SIZE_ORDER_MAP.getOrElse(key, 2.0))

    val mappedDF = encodedDF
      .withColumn("edu_encoded", eduOrderUDF(col("eduRequire")))
      .withColumn("exp_encoded", expOrderUDF(col("expRequire")))
      .withColumn("size_encoded", sizeOrderUDF(col("companynum")))

    // ---- 5. 将 3 个数值列组装为向量 → MinMaxScaler 标准化 ----
    val numericAssembler = new VectorAssembler()
      .setInputCols(Array("edu_encoded", "exp_encoded", "size_encoded"))
      .setOutputCol("raw_numeric_vec")

    val vecDF = numericAssembler.transform(mappedDF)

    val scaler = new MinMaxScaler()
      .setInputCol("raw_numeric_vec")
      .setOutputCol("scaled_numeric_vec")

    val scaledDF = scaler.fit(vecDF).transform(vecDF)

    // ---- 6. 合并特征：仅城市索引 + 标准化数值特征，彻底去掉jobName_tfidf ----
    val finalAssembler = new VectorAssembler()
      .setInputCols(Array("city_index", "scaled_numeric_vec"))
      .setOutputCol("features")

    finalAssembler.transform(scaledDF)
      .select("jobName", "workCity", "salary_avg_k", "features")
  }

  // ======================== 保存特征元数据 ========================

  /**
   * 保存特征工程的元数据和模型信息到 HDFS JSON 文件，
   * 供 Flask 推理端加载使用（已移除jobName相关特征描述）
   */
  private def saveFeatureMetadata(spark: SparkSession, model: RandomForestRegressionModel): Unit = {
    import spark.implicits._

    val metadata = Map(
      "model_type" -> "RandomForestRegressor",
      "num_trees" -> model.numTrees.toString,
      "max_depth" -> model.getMaxDepth.toString,
      "feature_names" -> Array("city_index", "edu_scaled", "exp_scaled", "size_scaled"),
      "edu_order" -> EDU_ORDER_MAP.map { case (k, v) => k -> v.toString }.toMap,
      "exp_order" -> EXP_ORDER_MAP.map { case (k, v) => k -> v.toString }.toMap,
      "size_order" -> SIZE_ORDER_MAP.map { case (k, v) => k -> v.toString }.toMap
    )

    val metadataJson = serdeJson(metadata)
    val metadataDF = Seq(metadataJson).toDF("json")
    try {
      metadataDF.write.mode("overwrite").text(s"$HDFS_MASTER/models/metadata.json")
      println("  特征元数据已保存到 HDFS")
    } catch {
      case _: Exception =>
        metadataDF.write.mode("overwrite").text("./local_metadata.json")
        println("  HDFS不可用，特征元数据保存到本地 ./local_metadata.json")
    }
  }

  /**
   * 简单的 JSON 序列化（避免引入额外依赖）
   */
  private def serdeJson(obj: Map[String, Any]): String = {
    val sb = new StringBuilder
    sb.append("{")
    var first = true
    obj.foreach { case (k, v) =>
      if (!first) sb.append(",")
      first = false
      sb.append("\"").append(k).append("\":")
      v match {
        case s: String => sb.append("\"").append(s).append("\"")
        case arr: Array[_] =>
          sb.append("[")
          var afirst = true
          arr.foreach { x =>
            if (!afirst) sb.append(",")
            afirst = false
            sb.append("\"").append(x.toString).append("\"")
          }
          sb.append("]")
        case m: Map[_, _] =>
          sb.append("{")
          var mfirst = true
          m.foreach { case (mk, mv) =>
            if (!mfirst) sb.append(",")
            mfirst = false
            sb.append("\"").append(mk).append("\":\"").append(mv).append("\"")
          }
          sb.append("}")
        case _ => sb.append(v.toString)
      }
    }
    sb.append("}").toString()
  }
}