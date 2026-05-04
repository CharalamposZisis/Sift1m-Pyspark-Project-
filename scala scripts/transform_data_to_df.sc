// create a function in order to read a fvecs file and return an array of float arrays
/** 
import java.io._

def readFvecs(path: String): Array[Array[Float]] = {
    val fis = new FileInputStream(path)  // FileInputStream to read the file into binary format
    val dis = new DataInputStream(new BufferedInputStream(fis)) // DataInputStream to read the binary data in a structured way
    val vectors = scala.collection.mutable.ArrayBuffer[Array[Float]]() // mutable ArrayBuffer to store the vectors as we read them
    try {
        while (dis.available() > 0) {
        val dim = Integer.reverseBytes(dis.readInt())
        val vec = new Array[Float](dim)
        for (i <- 0 until dim) {
            vec(i) = java.lang.Float.intBitsToFloat(Integer.reverseBytes(dis.readInt()))
        }
        vectors += vec // add the read vector to the ArrayBuffer
        }
    } finally {
        dis.close() // ensure that the DataInputStream is closed after reading to free up system resources
    }
    vectors.toArray // convert the mutable ArrayBuffer to an immutable Array before returning
    }

// read the base vectors

val base = readFvecs("/data/sift_base.fvecs") // the path where i save the base vectors file

// create an RDD from the base vectors
val baseRDD = sc.parallelize(base)

// read the query vectors
val query = readFvecs("/data/sift_query.fvecs") // the path where i save the query vectors file

// create an RDD from the query vectors
val queryRDD = sc.parallelize(query)
  */

import java.io._
import java.nio.ByteBuffer
import java.nio.ByteOrder
import org.apache.spark.sql.types._
import org.apache.spark.sql.Row

def readFvecs(path: String): org.apache.spark.sql.DataFrame = {
    val bytes = scala.io.Source.fromFile(path)(scala.io.Codec.ISO8859).map(_.toByte).toArray
    val buffer = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN)
    
    val d = buffer.getInt(0)  // Read dimension from first int
    val numVectors = bytes.length / ((d + 1) * 4)
    
    val vectors = scala.collection.mutable.ArrayBuffer[Row]()
    
    for (i <- 0 until numVectors) {
        buffer.position((i * (d + 1) + 1) * 4)  // Skip dimension int for this vector
        val vec = new Array[Float](d)
        buffer.asFloatBuffer().get(vec)
        vectors += Row(i.toLong, vec)
    }

    val schema = StructType(Array(
        StructField("id", LongType, false),
        StructField("vector", ArrayType(FloatType), false)
    ))
    
    spark.createDataFrame(sc.parallelize(vectors), schema)
}

// Read the datasets
val baseDF = readFvecs("/data/sift_base.fvecs")
val queryDF = readFvecs("/data/sift_query.fvecs")

// Display results
baseDF.show(5)
queryDF.show(5)
baseDF.printSchema()
queryDF.printSchema()

println(s"Base vectors count: ${baseDF.count()}")
println(s"Query vectors count: ${queryDF.count()}")