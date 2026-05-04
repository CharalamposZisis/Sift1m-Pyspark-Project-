/** 
import scala.util.Random
import scala.math._

// Παράμετροι LSH
val L = 10        // αριθμός hash tables
val K = 4         // hash functions ανά table
val w = 100.0f    // εύρος bucket
val dim = 128     // διαστάσεις SIFT
val theta = 200.0f // κατώφλι απόστασης

println("=== LSH Initialization ===")
println(s"L (tables): $L, K (functions): $K, w (width): $w")

// Δημιουργία τυχαίων προβολών
val rand = new Random(42)

// L tables x K functions x dim τιμές
val hashTables = Array.fill(L, K, dim)(rand.nextGaussian().toFloat)
val biases = Array.fill(L, K)(rand.nextFloat() * w)

println("Random projections created")

// Hash function για ένα διάνυσμα
def hashVector(vec: Array[Float], tableIdx: Int): String = {
  (0 until K).map { k =>
    val a = hashTables(tableIdx)(k)
    val b = biases(tableIdx)(k)
    
    // Εσωτερικό γινόμενο: dot product
    val dot = vec.zip(a).map { case (x, ai) => x * ai }.sum
    
    // Υπολογισμός bucket
    math.floor((dot + b) / w).toInt
  }.mkString("_")  // π.χ. "3_-1_2_0"
}

// Δοκιμή στο πρώτο διάνυσμα
println("\n=== Testing hashVector ===")
val firstBaseVec = baseDF.limit(1).select("vector").collect()(0).getAs[Array[Float]](0)
println(s"First vector hash (table 0): ${hashVector(firstBaseVec, 0)}")
println(s"First vector hash (table 1): ${hashVector(firstBaseVec, 1)}")

// Hash τα RDDs με όλα τα tables
println("\n=== Hashing base and query RDDs ===")

// Κάθε διάνυσμα παίρνει L hashes (ένα για κάθε table)
val baseHashed = baseRDD.map { vec =>
  val hashes = (0 until L).map(t => hashVector(vec, t)).toArray
  (vec, hashes)
}

val queryHashed = queryRDD.map { vec =>
  val hashes = (0 until L).map(t => hashVector(vec, t)).toArray
  (vec, hashes)
}

println("Hashing completed")
println(s"Base hashed count: ${baseHashed.count()}")
println(s"Query hashed count: ${queryHashed.count()}")
**/
import scala.util.Random
import scala.math._
import org.apache.spark.sql.functions._

// Παράμετροι LSH
val L = 3        // αριθμός hash tables (3 ραντομ προβολές)
val K = 4         // hash functions ανά table (4 ραντομ προβολές ανά table/ ο αριθμος που θα συνδυαστουν για να φτιαξουν το hash)
val w = 100.0f    // εύρος bucket (το w καθορίζει το μέγεθος των buckets, δηλαδή πόσο κοντά πρέπει να είναι τα διανύσματα για να καταλήξουν στο ίδιο bucket)
val dim = 128     // διαστάσεις SIFT 
val theta = 200.0f // κατώφλι απόστασης (σε επομενο σκριπτ θα τον χρησιμοποιησουμε για να φιλτραρουμε τα αποτελεσματα του join/ θα γινει καστομ)

println("=== LSH Initialization ===")
println(s"L (tables): $L, K (functions): $K, w (width): $w")

// Δημιουργία τυχαίων προβολών
val rand = new Random(42)

// L tables x K functions x dim τιμές
val hashTables = Array.fill(L, K, dim)(rand.nextGaussian().toFloat)
val biases = Array.fill(L, K)(rand.nextFloat() * w)

println("Random projections created")

// Hash function για ένα διάνυσμα
def hashVector(vec: Array[Float], tableIdx: Int, tables: Array[Array[Array[Float]]], bs: Array[Array[Float]]): String = {
  (0 until K).map { k =>
    val a = tables(tableIdx)(k)
    val b = bs(tableIdx)(k)
    
    // Εσωτερικό γινόμενο: dot product
    val dot = vec.zip(a).map { case (x, ai) => x * ai }.sum
    
    // Υπολογισμός bucket
    math.floor((dot + b) / w).toInt
  }.mkString("_")  // π.χ. "3_-1_2_0"
}

// Δοκιμή - αφού θα κάνουμε hashing στο DataFrame, αυτό είναι περιττό
println("\n=== Proceeding with DataFrame hashing ===")

// Hash τα DataFrames με όλα τα tables
println("\n=== Hashing base and query DataFrames ===")

// Broadcast hashTables και biases για efficiency
val broadcastHashTables = sc.broadcast(hashTables)
val broadcastBiases = sc.broadcast(biases)

// UDF για hashing
val hashVectorUDF = udf { (vec: Array[Float], tableIdx: Int) =>
  val tables = broadcastHashTables.value
  val bs = broadcastBiases.value
  
  (0 until K).map { k =>
    val a = tables(tableIdx)(k)
    val b = bs(tableIdx)(k)
    val dot = vec.zip(a).map { case (x, ai) => x * ai }.sum
    math.floor((dot + b) / w).toInt
  }.mkString("_")
}

// Κάθε διάνυσμα παίρνει L hashes (ένα για κάθε table)
var baseHashedCols = Seq(col("id"), col("vector"))
for (t <- 0 until L) {
  baseHashedCols = baseHashedCols :+ hashVectorUDF(col("vector"), lit(t)).as(s"hash_$t")
}
val baseHashed = baseDF.select(baseHashedCols: _*)

var queryHashedCols = Seq(col("id"), col("vector"))
for (t <- 0 until L) {
  queryHashedCols = queryHashedCols :+ hashVectorUDF(col("vector"), lit(t)).as(s"hash_$t")
}
val queryHashed = queryDF.select(queryHashedCols: _*)

println("Hashing completed")
println(s"Base hashed count: ${baseHashed.count()}")
println(s"Query hashed count: ${queryHashed.count()}")

// Εμφάνιση του schema
baseHashed.printSchema()
baseHashed.show(3)