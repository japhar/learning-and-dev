import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._

val df1=Seq(("c1","t1","2018-02-20 11:00:01.007",300),
			("c1","t2","2018-02-25 11:05:02.007",400),
			("c1","t3","2018-02-26 11:10:03.007",200),
			("c1","t4","2018-02-28 11:20:04.007",100),
			("c1","t5","2018-03-01 11:25:05.007",700),
			("c1","t6","2018-03-02 11:40:06.007",100),
			("c1","t7","2018-03-03 11:45:07.007",100),
			("c1","t8","2018-03-04 11:50:08.007",400)).toDF("cust_id","trxn_id","trxn_date","trxn_amt")


val format = "yyyy-MM-dd HH:mm:ss.SSS"

val w = (Window
   .partitionBy(col("cust_id"))
   .orderBy(col("trxn_date").cast("timestamp").cast("long")))

 var leadc1 = lead(df1("trxn_date"),1).over(w)
 val df2 = df1.withColumn("lead_trxn_date",leadc1)
              .withColumn("date_diff_in_days", abs(((unix_timestamp(col("lead_trxn_date"),format).cast("long") - unix_timestamp(col("trxn_date"),format).cast("long")) / 60) / 1440 ))


val df3 = df1.withColumn("first_date", first("trxn_date").over(w)).withColumn("date_diff_in_days", abs(((unix_timestamp(col("first_date"),format).cast("long") - unix_timestamp(col("trxn_date"),format).cast("long")) / 60) / 1440 ))


# 3 day window
val w1 = (Window
   .partitionBy(col("cust_id"))
   .orderBy(col("trxn_date").cast("timestamp").cast("long"))
   .rangeBetween(-(4 * 86400).toInt, 0))  

 val df4 = df3.withColumn("avg_sum",sum(col("date_diff_in_days")).over(w1))

 df4.show()


# 3 day window
val w2 = (Window
   .partitionBy(col("cust_id"))
   .orderBy(col("number"))
   .rangeBetween(-(4 * 86400).toInt, 0))

 val df1=Seq(("c1",2),("c1",3),("c1",4),("c1",5)).toDF("cust_id","number")

 val df2 = df1.withColumn("lookback", col("number") * 2).withColumn("sum_amt",sum("number").over(w2)).withColumn("diff",col("sum_amt") - col("lookback"))
