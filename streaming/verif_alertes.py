import os
import numpy as np
import pandas as pd
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("verif2").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
H = "hdfs://localhost:9000/sensor-pipeline"

res = spark.read.parquet(f"{H}/resultats").toPandas()
dern = res.sort_values(["moteur", "cycle"]).groupby("moteur").tail(1).sort_values("moteur")
dern["rul_vraie"] = pd.read_csv(os.path.expanduser("~/sensor-anomaly-pipeline/data/RUL_FD001.txt"), header=None)[0].values

proches = dern[dern["rul_vraie"] <= 30]
loin = dern[dern["rul_vraie"] >= 100]
print("Moteurs proches de la panne (RUL<=30) :", len(proches), "| en alerte :", int(proches["alerte"].sum()))
print("Moteurs loin de la panne (RUL>=100)  :", len(loin), "| en alerte :", int(loin["alerte"].sum()))

zone = dern[dern["rul_vraie"] <= 50]
err = (zone["rul_predite"] - np.minimum(zone["rul_vraie"], 125)).abs().mean()
print("MAE RUL quand RUL vraie <=50 :", round(err, 2), "sur", len(zone), "moteurs")
