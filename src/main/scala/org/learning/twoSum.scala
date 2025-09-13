package org.learning

object twoSum extends App{

  val nums = Array(1,2,7,11,15)
  val target = 9

  nums.combinations(2).foreach(x => {
    //print(x.sum)
    if(x.sum == target){
      println(s"Indices: ${nums.indexOf(x(0))}, ${nums.indexOf(x(1))}")
    }
  })


  val x = Array[Int](1,2,3).map(_.toString).mkString(", ")
  println(x)


}
