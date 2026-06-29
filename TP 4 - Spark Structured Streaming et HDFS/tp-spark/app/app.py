"""TP PySpark Structured Streaming - Capteurs.

Lit en continu les fichiers CSV deposes dans un dossier source, calcule des
statistiques par capteur (moyenne, min, max, nombre) et detecte les valeurs
anormales au-dela d'un seuil. Sortie en console.

Par defaut la source est un dossier LOCAL monte dans le conteneur
(file:///opt/stream/capteurs). Pour utiliser HDFS, exporter les variables
SOURCE_PATH / CHECKPOINT_* en hdfs://... (voir README, variante HDFS).
"""
import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, count, max, min
from pyspark.sql.types import (DoubleType, IntegerType, StringType,
                               StructField, StructType, TimestampType)

# --- Chemins configurables (local par defaut, HDFS via variables d'env) ---
SOURCE_PATH = os.getenv("SOURCE_PATH", "file:///opt/stream/capteurs")
CHECKPOINT_STATS = os.getenv("CHECKPOINT_STATS", "file:///opt/checkpoints/capteurs_stats")
CHECKPOINT_ALERTES = os.getenv("CHECKPOINT_ALERTES", "file:///opt/checkpoints/capteurs_alertes")
SEUIL_ANOMALIE = float(os.getenv("SEUIL_ANOMALIE", "35.0"))

# --- Session Spark ---
spark = (SparkSession.builder
         .appName("TP PySpark Structured Streaming - Capteurs")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

# --- Schema explicite des fichiers CSV ---
schema_capteurs = StructType([
    StructField("id", IntegerType(), True),
    StructField("timestamp", TimestampType(), True),
    StructField("capteur", StringType(), True),
    StructField("valeur", DoubleType(), True),
    StructField("unite", StringType(), True),
])

# --- Lecture du flux ---
df_stream = (spark.readStream
             .option("header", "true")
             .option("maxFilesPerTrigger", 1)   # 1 fichier par micro-batch
             .schema(schema_capteurs)
             .csv(SOURCE_PATH))

df_stream.printSchema()

# --- Statistiques par capteur ---
stats_capteurs = (df_stream.groupBy("capteur")
                  .agg(
                      avg("valeur").alias("moyenne_valeur"),
                      min("valeur").alias("valeur_min"),
                      max("valeur").alias("valeur_max"),
                      count("*").alias("nombre_mesures"),
                  ))

# --- Detection des valeurs anormales ---
alertes = (df_stream.filter(col("valeur") > SEUIL_ANOMALIE)
           .select("id", "timestamp", "capteur", "valeur", "unite"))

# --- Sortie console : statistiques (mode complete car agregation) ---
query_stats = (stats_capteurs.writeStream
               .outputMode("complete")
               .format("console")
               .option("truncate", "false")
               .option("checkpointLocation", CHECKPOINT_STATS)
               .trigger(processingTime="10 seconds")
               .start())

# --- Sortie console : alertes (mode append) ---
query_alertes = (alertes.writeStream
                 .outputMode("append")
                 .format("console")
                 .option("truncate", "false")
                 .option("checkpointLocation", CHECKPOINT_ALERTES)
                 .trigger(processingTime="10 seconds")
                 .start())

spark.streams.awaitAnyTermination()
