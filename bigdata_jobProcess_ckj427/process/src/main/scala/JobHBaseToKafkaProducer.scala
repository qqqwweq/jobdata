import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.hbase.{HBaseConfiguration, HConstants}
import org.apache.hadoop.hbase.client.{Scan, Result}
import org.apache.hadoop.hbase.io.ImmutableBytesWritable
import org.apache.hadoop.hbase.mapreduce.TableInputFormat
import org.apache.hadoop.hbase.util.Bytes
import org.apache.kafka.clients.producer.{KafkaProducer, ProducerConfig, ProducerRecord}
import org.apache.kafka.common.serialization.StringSerializer
import org.apache.spark.{SparkConf, SparkContext}
import java.io.{File, FileInputStream, FileOutputStream, ObjectInputStream, ObjectOutputStream}

object HBaseSeqToKafka {
  // 时间戳持久化文件，记录上一次同步的最大数据时间戳
  val TIMESTAMP_FILE_PATH = "./last_sync_timestamp.dat"

  // 读取上次同步时间戳，首次运行默认0（全量同步一次，后续只增量）
  def getLastSyncTs(): Long = {
    val file = new File(TIMESTAMP_FILE_PATH)
    if (!file.exists()) {
      println("时间戳文件不存在，首次全量同步，起始时间戳：0")
      0L
    } else {
      val ois = new ObjectInputStream(new FileInputStream(file))
      val ts = ois.readLong()
      ois.close()
      println(s"读取上次同步截止时间戳：$ts")
      ts
    }
  }

  // 更新本次同步完成后的最大时间戳，写入本地文件持久化
  def saveNewSyncTs(newMaxTs: Long): Unit = {
    println(s"准备持久化最新全局最大时间戳：$newMaxTs")
    val oos = new ObjectOutputStream(new FileOutputStream(TIMESTAMP_FILE_PATH))
    oos.writeLong(newMaxTs)
    oos.flush()
    oos.close()
    println("时间戳文件写入完成，下次将从此时间戳增量拉取")
  }

  def main(args: Array[String]): Unit = {
    val sparkConf = new SparkConf()
      .setAppName("HBaseDataPushKafka")
      .setMaster("local[*]")
    val sc = new SparkContext(sparkConf)
    sc.setLogLevel("WARN")

    // 读取上一轮同步截止时间戳
    val lastSyncTimestamp = getLastSyncTs()

    // 2. HBase配置
    val hbaseConf: Configuration = HBaseConfiguration.create()
    hbaseConf.set(HConstants.ZOOKEEPER_QUORUM, "master:2181")
    hbaseConf.set(TableInputFormat.INPUT_TABLE, "jobsdata")

    val scan = new Scan()
    val familyByte = Bytes.toBytes("ckj")
    scan.addFamily(familyByte)
    // 核心增量配置：只扫描【上次同步时间戳之后】新增的数据
    scan.setTimeRange(lastSyncTimestamp + 1L, Long.MaxValue)
    hbaseConf.set(TableInputFormat.SCAN, org.apache.hadoop.hbase.mapreduce.TableMapReduceUtil.convertScanToString(scan))

    // 3. 读取HBase增量RDD（仅新增数据）
    val hbaseRDD = sc.newAPIHadoopRDD(
      hbaseConf,
      classOf[TableInputFormat],
      classOf[ImmutableBytesWritable],
      classOf[Result]
    )

    // 4. Kafka生产者配置
    val kafkaProps = new java.util.Properties()
    kafkaProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "master:9092")
    kafkaProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, classOf[StringSerializer].getName)
    kafkaProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, classOf[StringSerializer].getName)
    kafkaProps.put(ProducerConfig.LINGER_MS_CONFIG, "3")
    kafkaProps.put(ProducerConfig.BATCH_SIZE_CONFIG, "16384")
    kafkaProps.put(ProducerConfig.RETRIES_CONFIG, "3")

    // 5. 分区处理：发送Kafka + 采集每行最大时间戳，Driver端统一聚合最大值
    val rowTimestampRDD = hbaseRDD.mapPartitions { iter =>
      val EMPTY_DEFAULT = "unknown"
      val LOCAL_FAMILY = Bytes.toBytes("ckj")

      // 安全获取单元格数据，空值兜底转unknown
      def safeGet(res: Result, col: String): String = {
        val byteData = res.getValue(LOCAL_FAMILY, Bytes.toBytes(col))
        if (byteData == null || byteData.isEmpty) EMPTY_DEFAULT
        else Bytes.toString(byteData).replace("\"", "\\\"")
      }

      // 存放当前分区内所有行的最大时间戳
      val partitionTsBuffer = scala.collection.mutable.ArrayBuffer[Long]()
      var producer: KafkaProducer[String, String] = null

      try {
        producer = new KafkaProducer[String, String](kafkaProps)
        iter.foreach { case (_, result) =>
          if (!result.isEmpty) {
            // 修复：取当前行所有单元格的最大时间戳，替代只取第一个Cell
            val rowAllTs = result.rawCells().map(_.getTimestamp)
            val rowMaxTs = rowAllTs.max
            partitionTsBuffer += rowMaxTs

            // 拼接JSON消息
            val rowKey = Bytes.toString(result.getRow)
            val id = safeGet(result, "id")
            val companyName = safeGet(result, "companyName")
            val eduRequire = safeGet(result, "eduRequire")
            val expRequire = safeGet(result, "expRequire")
            val jobName = safeGet(result, "jobName")
            val companynum = safeGet(result, "companynum")
            val salary = safeGet(result, "salary")
            val workCity = safeGet(result, "workCity")

            val jsonMsg = s"""{"rowKey":"$rowKey","id":"$id","companyName":"$companyName","eduRequire":"$eduRequire","expRequire":"$expRequire","jobName":"$jobName","companynum":"$companynum","salary":"$salary","workCity":"$workCity"}"""
            val record = new ProducerRecord[String, String]("job_data_topic", rowKey, jsonMsg)
            producer.send(record)
          }
        }
        producer.flush()
        println(s"当前分区处理完成，本分区采集行数：${partitionTsBuffer.size}")
      } catch {
        case e: Exception =>
          println("分区发送Kafka异常：")
          e.printStackTrace()
      } finally {
        if (producer != null) producer.close()
      }
      partitionTsBuffer.iterator
    }

    // 6. Driver端拉取所有分区时间戳，计算全局最大值（唯一可信时间戳）
    val allCollectedTs = rowTimestampRDD.collect()
    val finalMaxTs = if (allCollectedTs.nonEmpty) allCollectedTs.max else lastSyncTimestamp

    // 7. 全局判断：有新数据才更新时间戳，无数据直接跳过
    if (finalMaxTs > lastSyncTimestamp) {
      saveNewSyncTs(finalMaxTs)
      println(s"✅ 增量同步完成，全局最新时间戳已落地：$finalMaxTs")
    } else {
      println("ℹ️ 本次无新增数据，无需更新时间戳")
    }

    println("===== HBase增量数据推送Kafka任务执行完毕 =====")
    sc.stop()
  }
}