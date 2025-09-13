val df = sc.parallelize(List(
  ("user1",0,true),
  ("user1",1,true),
  ("user1",2,true),
  ("user2",1,true),
  ("user3",2,true)
)).toDF("user_id","index","is_active")

val indexDF = df.select("user_id").distinct.join(sc.parallelize(Seq.range(0, 3)).toDF("ind"))

val result = indexDF.join(df, Seq("user_id", "index"), "left").na.fill(0)

+-------+-----+---------+
|user_id|index|is_active|
+-------+-----+---------+
|  user1|    0|     true|
|  user1|    1|     true|
|  user1|    2|     true|
|  user2|    1|     true|
|  user3|    0|     true|
|  user3|    2|     true|
+-------+-----+---------+
I'd like to insert the default rows and make them into the following DataFrame.

+-------+-----+---------+
|user_id|index|is_active|
+-------+-----+---------+
|  user1|    0|     true|
|  user1|    1|     true|
|  user1|    2|     true|
|  user2|    0|    false|
|  user2|    1|     true|
|  user2|    2|    false|
|  user3|    0|     true|
|  user3|    1|    false|
|  user3|    2|     true|
+-------+-----+---------+