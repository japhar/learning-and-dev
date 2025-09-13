package org.learning

import scala.annotation.tailrec

object tailRec extends App{

  //@tailrec
  def fac(num: Int): Int = {

    if (num == 0) {0}
    else {num + fac(num - 1)}
    }
    println(fac(2))  // Output: 120
}
