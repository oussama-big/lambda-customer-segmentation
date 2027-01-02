import pandas as pd
import streamlit as st
from db import get_db, ensure_indexes
from fusion import overview, get_profile

st.set_page_config(page_title="Segmentation clients", layout="wide")

@st.cache_resource
def database():
    db = get_db()
    ensure_indexes(db)
    return db

db = database()
st.title("Segmentation des clients en temps réel")

@st.fragment(run_every=5)
def live():
    counts, moves, rt = overview(db)
    if not counts:
        st.info("Aucun profil. Lancez le job batch ou seed_mock.py.")
        return
    a, b, c = st.columns(3)
    a.metric("Clients", sum(counts.values()))
    b.metric("Migrations de segment", len(moves))
    lat = [d["latency_ms"] for d in rt if d.get("latency_ms") is not None]
    c.metric("Latence médiane",
             f"{pd.Series(lat).median() / 1000:.1f} s" if lat else "non disponible")
    st.subheader("Répartition en direct")
    st.bar_chart(pd.Series(counts, name="clients"), horizontal=True)
    st.subheader("Migrations (batch vers temps réel)")
    if moves:
        df = pd.DataFrame(moves)
        st.dataframe(pd.crosstab(df["de"], df["vers"]))
        st.dataframe(df.sort_values("date", ascending=False).head(20), hide_index=True)
    else:
        st.write("Aucune migration pour le moment.")

live()

st.subheader("Profil d’un client")
uid = st.text_input("user_id", "900000000").strip()
profile = get_profile(db, uid) if uid.isdigit() else None
if profile:
    st.json({k: str(v) if k == "updated_at" else v for k, v in profile.items()})
else:
    st.write("Client introuvable.")
