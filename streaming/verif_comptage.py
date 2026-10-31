import os
import numpy as np
import pandas as pd
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("verif").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
H = "hdfs://localhost:9000/sensor-pipeline"

brut = spark.read.parquet(f"{H}/brut").count()
res = spark.read.parquet(f"{H}/resultats").toPandas()
print("Lignes brutes :", brut)
print("Lignes résultats :", len(res), "| moteurs :", res["moteur"].nunique())
print("Doublons :", res.duplicated(["moteur", "cycle"]).sum())

# dernier cycle de chaque moteur
dern = res.sort_values(["moteur", "cycle"]).groupby("moteur").tail(1).sort_values("moteur")
rul = pd.read_csv(os.path.expanduser("~/sensor-anomaly-pipeline/data/RUL_FD001.txt"), header=None)[0].values
dern["rul_vraie"] = np.minimum(rul, 125)

print("MAE RUL au dernier cycle :", round((dern["rul_predite"] - dern["rul_vraie"]).abs().mean(), 2))
print("Moteurs en alerte au dernier cycle :", int(dern["alerte"].sum()), "sur", len(dern))