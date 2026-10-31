"""Entraîne le scaler, l'Isolation Forest et le Random Forest, puis les sauvegarde dans models/."""
import os
import joblib
import numpy as np
import pandas as pd
from sklearn.ensemble import IsolationForest, RandomForestRegressor
from sklearn.metrics import mean_absolute_error
from sklearn.model_selection import GroupShuffleSplit
from sklearn.preprocessing import StandardScaler

RACINE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CAPTEURS = ["capteur2", "capteur3", "capteur4", "capteur7", "capteur8", "capteur11",
            "capteur12", "capteur13", "capteur15", "capteur17", "capteur20", "capteur21"]
COLS = ["moteur", "cycle", "reglage1", "reglage2", "reglage3"] + [f"capteur{i}" for i in range(1, 22)]

df = pd.read_csv(f"{RACINE}/data/train_FD001.txt", sep=r"\s+", header=None, names=COLS)
df["RUL"] = df.groupby("moteur")["cycle"].transform("max") - df["cycle"]

# 1) scaler : mise à l'échelle des capteurs retenus
scaler = StandardScaler()
df[CAPTEURS] = scaler.fit_transform(df[CAPTEURS])
joblib.dump(scaler, f"{RACINE}/models/scaler.pkl")

# 2) niveau 1 : Isolation Forest appris sur les 50 premiers cycles (phase saine)
sain = df[df["cycle"] <= 50]
iso = IsolationForest(n_estimators=200, random_state=42).fit(sain[CAPTEURS])
joblib.dump(iso, f"{RACINE}/models/isolation_forest.pkl")
seuil = np.percentile(-iso.score_samples(sain[CAPTEURS]), 99)
print("Seuil d'alerte :", round(seuil, 3))

# 3) niveau 2 : Random Forest sur capteurs + moyenne glissante (10 cycles), RUL plafonnée à 125
roll = df.groupby("moteur")[CAPTEURS].transform(lambda s: s.rolling(10, min_periods=1).mean())
roll.columns = [c + "_moy" for c in CAPTEURS]
X = pd.concat([df[CAPTEURS], roll], axis=1)
y = df["RUL"].clip(upper=125)

train_idx, test_idx = next(GroupShuffleSplit(n_splits=1, test_size=0.2, random_state=42)
                           .split(X, y, groups=df["moteur"]))
rf = RandomForestRegressor(n_estimators=50, max_depth=12, random_state=42, n_jobs=1)
rf.fit(X.iloc[train_idx], y.iloc[train_idx])
joblib.dump(rf, f"{RACINE}/models/rul_rf_fenetre10.pkl")

pred = rf.predict(X.iloc[test_idx])
y_test = y.iloc[test_idx]
zone = (y_test <= 50).values
print("MAE globale :", round(mean_absolute_error(y_test, pred), 2))
print("MAE RUL<=50 :", round(mean_absolute_error(y_test[zone], pred[zone]), 2))
