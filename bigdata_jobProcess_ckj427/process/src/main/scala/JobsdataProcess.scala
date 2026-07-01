import org.apache.commons.lang.time.FastDateFormat
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{SaveMode, SparkSession}
import org.apache.spark.{SparkConf, SparkContext}

import java.util.{Calendar, UUID}

/**
 * 招聘岗位数据清洗主程序
 * 数据源：HDFS #分隔符招聘文本，清洗后写入HBase jobsdata表，列族ckj
 * 新增：应届/实习岗位过滤、重复数据去重、全链路数据条数统计输出
 */
object JobsdataProcess {
  // 全局常量统一配置
  private val HDFS_MASTER: String = "hdfs://master:9000"
  private val ZK_ADDR: String = "master:2181"
  private val HBASE_TABLE: String = "jobsdata"
  private val HBASE_FAMILY: String = "ckj"
  private val UNKNOWN: String = "unknown"
  private val UNKNOWN_CITY: String = "未知城市"
  // 实习、应届类过滤关键词集合
  private val FILTER_KEYWORDS: Set[String] = Set("应届", "在校", "实习", "在校生")

  def main(args: Array[String]): Unit = {
    // 设置HDFS操作用户
    System.setProperty("HADOOP_USER_NAME", "root")

    // 构建Spark配置：集群运行由spark-submit指定master，代码不硬编码local
    val conf: SparkConf = new SparkConf()
      .setAppName("JobsDataProcess")
      .set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .setMaster("local[*]")
    val spark = SparkSession.builder()
      .config(conf)
      .getOrCreate()
    import spark.implicits._
    val sparkContext = spark.sparkContext
    sparkContext.setLogLevel("WARN")

    try {
      // 支持外部传参指定日期，无参数默认昨日
      val runDate = if (args.nonEmpty) args(0) else {
        val calendar = Calendar.getInstance()
        calendar.add(Calendar.DATE, -1)
        FastDateFormat.getInstance("yyyyMMdd").format(calendar.getTime)
      }
      println(s"===== 本次待处理招聘数据日期：$runDate =====")
      val filePath = s"$HDFS_MASTER/csv/jobsdata/*"

      // 1.原始文件读取，基础层级计数
      val rawAllRDD = sparkContext.textFile(filePath)
      val totalReadCnt = rawAllRDD.count()

      val nonEmptyRDD = rawAllRDD.filter(_.trim.nonEmpty)
      val emptyLineCnt = totalReadCnt - nonEmptyRDD.count()

      val dataRDD = nonEmptyRDD.filter(line => !line.startsWith("职位名称#薪资#经验学历要求#公司名称#公司规模融资行业#公司品牌名#岗位福利"))
      val headerCnt = nonEmptyRDD.count() - dataRDD.count()

      println(s"""
      【基础行数统计】
      原始读取总行数：$totalReadCnt
      空行丢弃数：$emptyLineCnt
      表头丢弃数：$headerCnt
      基础清洗后原始有效行：${dataRDD.count()}
      """)

      // 单行数据结构化解析
      val infoRDD: RDD[(String, String, String, String, String, String, String, String)] = dataRDD.map { line =>
        val cols = line.split("#", -1)
        val fullJobName = if (cols.length >= 1) cols(0).trim else UNKNOWN
        val (jobName, workCity) = splitJobAndCity(fullJobName)
        val salary = if (cols.length >= 2) cols(1).trim.replaceAll("[“”\"']", "") else UNKNOWN
        val expEduRaw = if (cols.length >= 3) cols(2).trim else UNKNOWN
        val (expRequire, eduRequire) = splitExpAndEdu(expEduRaw)
        val companyName = if (cols.length >= 4) cols(3).trim.replaceAll("[“”\"']", "") else UNKNOWN
        val companyScaleRaw = if (cols.length >= 5) cols(4).trim else UNKNOWN
        val companynum = companyScaleRaw.split("/")
          .lastOption.map(s => s.trim.replaceAll("[“”\"']", ""))
          .getOrElse(UNKNOWN)

        val rowkey = s"${jobName.trim}#${workCity.trim}#${salary.trim}#${companyName.trim}"
        (rowkey, jobName, workCity, salary, eduRequire, expRequire, companyName, companynum)
      }

      // 基础非空过滤
      val baseValidRDD = infoRDD.filter(t =>
        t._2 != UNKNOWN && t._3 != UNKNOWN_CITY && t._7 != UNKNOWN
      )
      val baseAfterCnt = baseValidRDD.count()

      // 过滤应届、在校、实习岗位
      val afterFilterInternRDD = baseValidRDD.filter { case (_, _, _, _, _, exp, _, _) =>
        !FILTER_KEYWORDS.exists(k => exp.contains(k))
      }
      val internFilterCnt = baseAfterCnt - afterFilterInternRDD.count()
      println(s"【应届生/实习岗位过滤剔除数量】：$internFilterCnt")

      // 岗位去重：岗位+城市+薪资+公司作为唯一键
      val dedupKeyRDD = afterFilterInternRDD.map(t => {
        val dedupKey = s"${t._2}_${t._3}_${t._4}_${t._7}"
        (dedupKey, t)
      })
      val afterDedupRDD = dedupKeyRDD.groupByKey().map(_._2.head)
      val repeatTotalCnt = afterFilterInternRDD.count() - afterDedupRDD.count()
      println(s"【重复招聘岗位剔除数量】：$repeatTotalCnt")

      // 封装样例类
      val jobsCaseRDD: RDD[JobsData] = afterDedupRDD.map(tuple =>
        JobsData(
          id = tuple._1,
          jobName = tuple._2,
          workCity = tuple._3,
          salary = tuple._4,
          eduRequire = tuple._5,
          expRequire = tuple._6,
          companyName = tuple._7,
          companynum = tuple._8
        )
      )

      val finalValidCnt = jobsCaseRDD.count()
      println(s"""
      ======================================
      【全流程数据过滤最终汇总】
      基础非空校验后数据量：$baseAfterCnt
      实习/应届岗位剔除总数：$internFilterCnt
      重复岗位数据剔除总数：$repeatTotalCnt
      最终合格可入库数据条数：$finalValidCnt
      ======================================
      """)

      val jobsDF = jobsCaseRDD.toDF()
      println("===== 最终清洗过滤后数据预览 =====")
      jobsDF.show(200, truncate = false)

      // 写入HBase：字段严格匹配，无无效字段
      jobsDF.write
        .format("hbase")
        .mode(SaveMode.Append)
        .option("hdfsurl", HDFS_MASTER)
        .option("htable", HBASE_TABLE)
        .option("zkurl", ZK_ADDR)
        .option("family", HBASE_FAMILY)
        .option("schema",
          "ckj_id string,ckj_jobName string,ckj_workCity string,ckj_salary string," +
            "ckj_eduRequire string,ckj_expRequire string,ckj_companyName string,ckj_companynum string")
        .save()
      println("===== 招聘数据写入HBase jobsdata表完成，列族：ckj =====")

    } catch {
      case e: Exception =>
        println("===== 招聘数据清洗任务执行异常 =====")
        e.printStackTrace()
        sys.exit(1)
    } finally {
      if (sparkContext != null) sparkContext.stop()
      if (spark != null) spark.close()
      println("===== Spark资源正常释放 =====")
    }
  }

  /**
   * 拆分岗位名称与城市 例：数据分析师[广州] → (数据分析师,广州)
   */
  def splitJobAndCity(fullStr: String): (String, String) = {
    val trimStr = Option(fullStr).map(_.trim).getOrElse("")
    if (trimStr.isEmpty) return (UNKNOWN, UNKNOWN_CITY)

    if (trimStr.contains("[") && trimStr.contains("]")
      && trimStr.indexOf("[") < trimStr.indexOf("]")) {
      val city = trimStr.substring(trimStr.indexOf("[") + 1, trimStr.indexOf("]")).trim
      val job = trimStr.substring(0, trimStr.indexOf("[")).trim
      (job, if (city.isEmpty) UNKNOWN_CITY else city)
    } else {
      (trimStr, UNKNOWN_CITY)
    }
  }

  /**
   * 优化拆分经验学历字段：末尾片段固定为学历，前面合并为经验
   * 例：经验在校/应届 / 本科 → (经验在校/应届, 本科)
   */
  def splitExpAndEdu(rawStr: String): (String, String) = {
    val trimStr = Option(rawStr).map(_.trim).getOrElse("")
    if (trimStr.isEmpty) return (UNKNOWN, UNKNOWN)

    val parts = trimStr.split("/")
      .map(_.trim)
      .filter(_.nonEmpty)

    if (parts.length < 2) {
      (trimStr, UNKNOWN)
    } else {
      val expContent = parts.init.mkString("/")
      val eduContent = parts.last
      (expContent, eduContent)
    }
  }
}

/**
 * 招聘数据结构化样例类
 */
case class JobsData(
                     id: String,
                     jobName: String,
                     workCity: String,
                     salary: String,
                     eduRequire: String,
                     expRequire: String,
                     companyName: String,
                     companynum: String
                   )