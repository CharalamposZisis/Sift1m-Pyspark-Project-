import scala.math._
import org.apache.spark.sql.functions._

println("=== JOIN SCRIPT (DataFrames) ===")

// UDF για Ευκλείδειας απόστασης
val euclideanDistanceUDF = udf { (vec1: Array[Float], vec2: Array[Float]) =>
  val sumSquares = vec1.zip(vec2).map { case (x, y) =>
    val diff = x - y
    diff * diff
  }.sum
  math.sqrt(sumSquares.toDouble).toFloat
}
 

val theta = 200.0f
println(s"Distance threshold (theta): $theta")

// Join για κάθε hash table
println("\n--- Executing joins for all tables ---")

var allCandidates: org.apache.spark.sql.DataFrame = null

for (t <- 0 until L) {
  val hashCol = s"hash_$t"
  
  // Rename columns για clarity
  val baseRenamed = baseHashed.select(
    col("id").as("base_id"),
    col("vector").as("base_vector"),
    col(hashCol)
  )
  
  val queryRenamed = queryHashed.select(
    col("id").as("query_id"),
    col("vector").as("query_vector"),
    col(hashCol)
  )
  
  // Join στο ίδιο hash key
  val tableCandidates = baseRenamed
    .join(queryRenamed, hashCol, "inner")
    .select("base_id", "base_vector", "query_id", "query_vector")
  
  // Union με τα προηγούμενα
  if (t == 0) {
    allCandidates = tableCandidates
  } else {
    allCandidates = allCandidates.union(tableCandidates)
  }
  
  val tableCount = tableCandidates.count()
  println(s"Table $t: $tableCount candidates")
}

val candidatesCount = allCandidates.count()
println(s"\nTotal candidates (before dedup): $candidatesCount")

// Αφαίρεση διπλοτύπων
val candidatesUnique = allCandidates.dropDuplicates("base_id", "query_id")
val uniqueCount = candidatesUnique.count()
println(s"Unique candidates: $uniqueCount")

// ΦΙΛΤΡΟ ΑΠΟΣΤΑΣΗΣ
println("\n--- Filtering by distance ---")
val results = candidatesUnique
  .withColumn("distance", euclideanDistanceUDF(col("base_vector"), col("query_vector")))
  .filter(col("distance") <= theta)
  .select("base_id", "base_vector", "query_id", "query_vector", "distance")

val resultsCount = results.count()
println(s"Results after distance filter: $resultsCount")

// Αποθήκευση για recall
val lshResults = results.collect()
println(s"\nLSH results collected: ${lshResults.length}")

// Sample results
println("\n--- Sample results (first 5) ---")
results.limit(5).show(false)