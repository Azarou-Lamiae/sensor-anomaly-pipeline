import pandas as pd
import streamlit as st

SEUIL = 0.538

st.set_page_config(page_title="Maintenance prédictive", layout="wide")
st.title("Maintenance prédictive : suivi des moteurs en temps réel")

@st.cache_data
def charger():
    df = pd.read_parquet("data/resultats")
    return df.sort_values(["moteur", "cycle"]).reset_index(drop=True)

df = charger()

# état actuel de chaque moteur = son dernier cycle
dernier = df.groupby("moteur").tail(1).set_index("moteur")

st.subheader("Vue d'ensemble")
c1, c2, c3 = st.columns(3)
c1.metric("Moteurs suivis", len(dernier))
c2.metric("Moteurs en alerte", int(dernier["alerte"].sum()))
c3.metric("RUL prédite minimale", f"{dernier['rul_predite'].min():.0f} cycles")

tableau = dernier[["cycle", "rul_predite", "anomalie_lisse", "alerte"]].copy()
tableau["rul_predite"] = tableau["rul_predite"].round(0)
tableau["anomalie_lisse"] = tableau["anomalie_lisse"].round(3)
st.dataframe(tableau.sort_values("rul_predite"), use_container_width=True, height=300)

st.subheader("Détail d'un moteur")
moteur = st.selectbox("Choisir un moteur", sorted(df["moteur"].unique()))
d = df[df["moteur"] == moteur].set_index("cycle")

g1, g2 = st.columns(2)
with g1:
    st.caption("Score d'anomalie (lissé) et seuil d'alerte")
    st.line_chart(d[["anomalie_lisse"]].assign(seuil=SEUIL))
with g2:
    st.caption("RUL prédite (cycles restants avant la panne)")
    st.line_chart(d[["rul_predite"]])

premiere = d[d["alerte"]]
if len(premiere) > 0:
    st.warning(f"Première alerte au cycle {premiere.index[0]}")
else:
    st.success("Aucune alerte sur ce moteur")
