from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .master("local[*]")
    .appName("PySparkTest")
    .getOrCreate()
)

data = [("John", 28), ("Jane", 34)]
df = spark.createDataFrame(data, ["name", "age"])

df.show()

spark.stop()