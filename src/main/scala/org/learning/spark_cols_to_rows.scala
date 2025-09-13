/ data 
val countries = List(
  ("IN", "India"),
  ("US", "United States"),
  ("UK", "United Kingdom"),
  ("SG", "Singapore")
).toDF("code", "name")

val people = List(
  (1, "abc", "UK", "SG", "US"),
  (2, "efg", "SG", "UK", "US")
).toDF("id", "name", "code1", "code2", "code3")

// action
val countryColumns = List(("code1","code1","code2"), ("code2","code2","code2"), ("code3","code3","code2"))
val result = countryColumns.foldLeft(people)((people, column) =>
  people.alias("p")
    .join(countries.withColumnRenamed("name", column._1 + "desc").alias("c"),
      (col("p." + column._1 === $"c.code") && col("p." + column._2 === $"c.code"),
      "left_outer")
    .drop(column, "code")
)


+---+----+--------------+--------------+-------------+
|id |name|code1desc     |code2desc     |code3desc    |
+---+----+--------------+--------------+-------------+
|1  |abc |United Kingdom|Singapore     |United States|
|2  |efg |Singapore     |United Kingdom|United States|
+---+----+--------------+--------------+-------------+

// FlatMap example
xRdd  = sc.textFile("file.txt") flatMap { line => 
  val (userid,rid) = line.split("\\|")
  val labelsArr = getLabels(rid)
  labelsArr.map(i=>((userid,i),1))
}