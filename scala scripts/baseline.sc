import scala.math._

// Συνάρτηση υπολογισμού Ευκλείδειας απόστασης
def euclideanDistance(vec1: Array[Float], vec2: Array[Float]): Float = {
  val sumSquares = vec1.zip(vec2).map { case (x, y) =>
    val diff = x - y
    diff * diff
  }.sum
  sqrt(sumSquares.toDouble).toFloat
}

println("=== BASELINE (Brute Force Join) ===")

// Παράμετρος: κατώφλι απόστασης
val theta = 200.0f
println(s"Distance threshold (theta): $theta")

// CARTESIAN PRODUCT - ΟΛΟΣ οι συνδυασμοί!
println("\n--- Executing cartesian product ---")
val cartesian = baseRDD.cartesian(queryRDD)
println(s"Total possible pairs: ${cartesian.count()}")

// ΦΙΛΤΡΟ ΑΠΟΣΤΑΣΗΣ
println("\n--- Filtering by distance ---")
val baselineResults = cartesian.map { case (base_vec, query_vec) =>
  val distance = euclideanDistance(base_vec, query_vec)
  
  // Κράτα μόνο αν distance ≤ theta
  if (distance <= theta) {
    Some((base_vec, query_vec, distance))
  } else {
    None
  }
}.filter(_.isDefined).map(_.get)

val baselineCount = baselineResults.count()
println(s"Baseline results (100% accurate): $baselineCount")

// Αποθήκευση αποτελεσμάτων
val baselineResultsCollected = baselineResults.collect()
println(s"\nBaseline results collected: ${baselineResultsCollected.length}")

// Εμφάνισε κάποια αποτελέσματα
println("\n--- Sample baseline results ---")
baselineResultsCollected.take(5).foreach { case (base_vec, query_vec, distance) =>
  println(f"Distance: $distance%.2f")
}