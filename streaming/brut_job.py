from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StructField, IntegerType, DoubleType

champs = [StructField("moteur", IntegerType()), StructField("cycle", IntegerType())]
champs += [StructField(f"reglage{i}", DoubleType()) for i in range(1, 4)]
champs += [StructField(f"capteur{i}", DoubleType()) for i in range(1, 22)]
schema = StructType(champs)

spark = SparkSession.builder.appName("copie-brute").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# lecture du flux Kafka
flux = (spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", "localhost:9092")
        .option("subscribe", "capteurs-raw")
        .option("startingOffsets", "earliest")
        .load())

# le message Kafka est du texte JSON : on le transforme en colonnes
mesures = (flux.select(from_json(col("value").cast("string"), schema).alias("m"))
           .select("m.*"))

# copie brute dans HDFS
requete = (mesures.writeStream.format("parquet")
           .option("path", "hdfs://localhost:9000/sensor-pipeline/brut")
           .option("checkpointLocation", "hdfs://localhost:9000/sensor-pipeline/checkpoints/brut")
           .trigger(processingTime="10 seconds")
           .start())

requete.awaitTermination()
