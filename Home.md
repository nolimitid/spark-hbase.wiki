# NoLimit Indonesia Spark-HBase Learning

## Instalasi
* Terdapat dua cara menambahkan classpath pada Spark, dalam hal ini akan dipergunakan system environment. Selain itu karena dalam repository ini yang dipergunakan adalah HBase dari Cloudera, maka classpath yang ditambahkan pada system environment adalah sebagai berikut
```
export SPARK_CLASSPATH=$SPARK_CLASSPATH:/mnt/cloudera/parcels/CDH/lib/hbase/lib/*:/etc/hbase/conf:
```
* Lakukan compiling untuk membentuk `*.jar` dengan command
```
./sbt/sbt clean assembly
```
* Jalankan `job`, asumsi project berada pada `/mnt/app/spark-hbase`
```
spark-submit --class examples.HBaseInput /mnt/app/spark-hbase/target/scala-2.11/spark_hbase-assembly-1.0.jar platform-bigdata-h7jq.c.helpful-girder-482.internal twitter_content_index_table xl 1431405356000 1431318956000
```

## Kode
Pembuatan RDD. Dalam hal ini karena yang dipergunakan adalah HBase, maka RDD dibuat dengan cara (`src/main/scala/examples/HBaseInput.scala`)
```
val sparkConf = new SparkConf().setAppName("HBaseTest")
val sc = new SparkContext(sparkConf)
val conf = HBaseConfiguration.create()
// Other options for hbase configuration are available, please check 
// http://hbase.apache.org/apidocs/org/apache/hadoop/hbase/HConstants.html
conf.set(HConstants.ZOOKEEPER_QUORUM, args(0))
// Other options for configuring scan behavior are available. More information available at
// http://hbase.apache.org/apidocs/org/apache/hadoop/hbase/mapreduce/TableInputFormat.html
conf.set(TableInputFormat.INPUT_TABLE, args(1))

// Initialize hBase table if necessary
val admin = new HBaseAdmin(conf)
if (!admin.isTableAvailable(args(1))) {
  val tableDesc = new HTableDescriptor(TableName.valueOf(args(1)))
  admin.createTable(tableDesc)
}

val hBaseRDD = sc.newAPIHadoopRDD(conf, classOf[TableInputFormat],
      classOf[org.apache.hadoop.hbase.io.ImmutableBytesWritable],
      classOf[org.apache.hadoop.hbase.client.Result])
```
Default configuration tanpa tambahan apapun akan melakukan scan full table, hal ini akan sangat memberatkan proses baik di HBase maupun Spark itu sendiri. Standar pengoperasian HBase adalah dipergunakan `Scan` ataupun `Filter`. Baik `Scan` maupun `Filter` dapat disisipkan pada `conf` atau configuration dengan cara
```
val scanner = new Scan
scanner.setReversed(true)
val start = args(2) + "_" + args(3)
val stop = args(2) + "_" + args(4)
scanner.setStartRow(Bytes.toBytes(start))
scanner.setStopRow(Bytes.toBytes(stop))

def convertScanToString(scan: Scan): String = {
  val proto: ClientProtos.Scan = ProtobufUtil.toScan(scan);
  return Base64.encodeBytes(proto.toByteArray());
}

conf.set(TableInputFormat.SCAN, convertScanToString(scanner))
```
Pengolahan data pada RDD. Berikut contoh apabila hendak mengambil data hanya pada family `identity` dan kolom `id`
```
val keyValue = hBaseRDD.map(x => x._2).map(x => x.getColumn(Bytes.toBytes("identity"), Bytes.toBytes("id")))

val outPut = keyValue.flatMap { x =>
  x.asScala.map { cell =>
    if (Bytes.toString(CellUtil.cloneFamily(cell)) == "identity") {
      if (Bytes.toString(CellUtil.cloneQualifier(cell)) == "id") {
        CellUtil.cloneValue(cell)
      }
    }
  }
}

outPut.foreach(println)
```
Hal tersebut akan menghasilkan output berupa seluruh string `id` dari kolom yang dimaksud.