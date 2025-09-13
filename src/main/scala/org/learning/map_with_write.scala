case class Person(name: String, age: Int)
val people = Seq(Person("Jacek", 42), Person("Patryk", 19), Person("Maksym", 5))
val df = spark.createDataFrame(people)
val x = Seq((df,1),(df2,2))
x.map( x1 => x1._1.write.csv("/Users/japhar/testwrite/" + x1._2))


import org.apache.spark.sql.DataFrame

trait storageStategy {

	def write(): Unit
}

class storageWriter(df: DataFrame, location: String, partitionKeys: Seq[String], saveMode: String) extends storageStategy {

	override def write(): Unit = {

		if (partitionKeys.isEmpty) {

			df.write.mode(saveMode).csv(location)
		}else{

			df.write.mode(saveMode).partitionBy(partitionKeys:_*).csv(location)
		}
	}
}

object parallelWrite {

	def writeParallel(storageStrategies: Array[storageStategy]) = {

		storageStrategies.par.foreach(storageStategy => {
			storageStategy.write()
		})
	}
}

object test {

	case class Person(name: String, age: Int)
	val people = Seq(Person("Jacek", 42), Person("Patryk", 19), Person("Maksym", 5))
	val df1 = spark.createDataFrame(people)
    val df2 = spark.createDataFrame(people)
		
	val df1Writer = new storageWriter(df1,"/Users/japhar/testwrite/tbl1/",Seq(),"overwrite")
	val df2Writer = new storageWriter(df2,"/Users/japhar/testwrite/tbl2/",Seq(),"overwrite")

	parallelWrite.writeParallel(Array(df1Writer,df2Writer))
}