val colors = Array("blue", "red", "pink", "cyan")

val actualDF = df.withColumn(
  "colors",
  arrayExNull(
    colors.map{ c: String =>
      when(col("word1").contains(c), c)
    }: _*
  )
)

actualDF.show(truncate=false)

val actualDF = df.withColumn(
  "colors",
  split(
    concat_ws(
      ",",
      when(col("word1").contains("blue"), "blue"),
      when(col("word1").contains("red"), "red"),
      when(col("word1").contains("pink"), "pink"),
      when(col("word1").contains("cyan"), "cyan")
    ),
    ","
  )
)

actualDF.show(truncate=false)
+-------------------+------------+
|word1              |colors      |
+-------------------+------------+
|i like blue and red|[blue, red] |
|you pink and blue  |[blue, pink]|
+-------------------+------------+

val colors = Array("blue", "red", "pink", "cyan")

val actualDF = df.withColumn(
  "colors",
  array(
    colors.map{ c: String =>
      when(col("word1").contains(c), c)
    }: _*
  )
)
actualDF.show(truncate=false)
+-------------------+------------------------+
|word1              |colors                  |
+-------------------+------------------------+
|i like blue and red|[blue, red, null, null] |
|you pink and blue  |[blue, null, pink, null]|
+-------------------+------------------------+