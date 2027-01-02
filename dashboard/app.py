from datetime import datetime, timezone
import altair as alt
import pandas as pd
import streamlit as st
from db import get_db, ensure_indexes
from fusion import (
    collection_stats,
    get_profile_comparison,
    overview,
    sample_user_id,
    to_utc,
)

st.set_page_config(
    page_title="Lambda Analytics — Segmentation Clients",
    layout="wide",
    initial_sidebar_state="expanded",
)

# --- Custom executive styling ---
st.markdown(
    """
    <style>
      .stApp, [data-testid="stAppViewContainer"], [data-testid="stHeader"] {
        background-color: #ffffff !important;
        color: #000000 !important;
      }
      [data-testid="stSidebar"] {
        background-color: #f8fafc !important;
        color: #000000 !important;
      }
      .block-container { padding-top: 1.4rem; padding-bottom: 2rem; color: #000000; }
      .hero-banner {
        background: #ffffff;
        color: #000000;
        border: 1px solid #cbd5e1;
        border-left: 5px solid #0f766e;
        padding: 1.25rem 1.6rem;
        border-radius: 12px;
        margin-bottom: 1.2rem;
        box-shadow: 0 2px 10px rgba(15, 23, 42, 0.06);
      }
      .hero-title { font-size: 1.65rem; font-weight: 700; margin: 0; color: #000000; letter-spacing: -0.01em; }
      .hero-sub { font-size: 0.95rem; color: #334155; margin-top: 0.3rem; margin-bottom: 0; }
      .status-pill {
        display: inline-block;
        padding: 0.22rem 0.7rem;
        border-radius: 999px;
        font-size: 0.78rem;
        font-weight: 600;
        margin-top: 0.65rem;
      }
      .pill-live { background: #ecfdf5; color: #065f46; border: 1px solid #6ee7b7; }
      .pill-batch { background: #fffbeb; color: #92400e; border: 1px solid #fcd34d; }
      div[data-testid="stMetric"] {
        background: #ffffff;
        border: 1px solid #cbd5e1;
        border-radius: 12px;
        padding: 0.85rem 1rem;
        box-shadow: 0 1px 4px rgba(15, 23, 42, 0.06);
      }
      div[data-testid="stMetric"] label,
      div[data-testid="stMetric"] label p {
        color: #000000 !important;
        font-weight: 600;
        font-size: 0.85rem;
      }
      div[data-testid="stMetricValue"] {
        color: #000000 !important;
      }
      .profile-card {
        border: 1px solid #cbd5e1;
        border-radius: 12px;
        padding: 0.85rem 1.1rem;
        margin-bottom: 0.75rem;
        background: #f8fafc;
        color: #000000;
      }
      .profile-card-win {
        border: 2px solid #0f766e;
        background: #f0fdfa;
        color: #000000;
      }
    </style>
    """,
    unsafe_allow_html=True,
)

SEGMENT_COLORS = {
    "Fidèles à forte valeur": "#0f766e",
    "Acheteurs réguliers": "#2563eb",
    "Chasseurs de promotions": "#d97706",
    "Paniers à réactiver": "#dc2626",
    "Visiteurs occasionnels": "#64748b",
    "Profil atypique": "#7c3aed",
}

SEGMENT_ACTIONS = {
    "Fidèles à forte valeur": "Programme VIP, avant-premières exclusives & rétention prioritaire",
    "Acheteurs réguliers": "Cross-selling personnalisé & fidélité à paliers",
    "Chasseurs de promotions": "Alertes baisse de prix & offres flash ciblées",
    "Paniers à réactiver": "Relance temps réel d'abandon de panier (< 1 h) & frais offerts",
    "Visiteurs occasionnels": "Retargeting doux, best-sellers & bon de bienvenue",
    "Profil atypique": "Exclusion des campagnes marketing (trafic automatisé)",
}

FEATURE_LABELS = {
    "recency": "Récence (jours)",
    "frequency": "Fréquence (sessions d'achat)",
    "monetary": "Montant cumulé ($)",
    "view_to_purchase_ratio": "Ratio vues / achats",
    "distinct_categories": "Catégories distinctes",
    "avg_basket": "Panier moyen ($)",
    "cart_abandonment_rate": "Taux d'abandon panier",
}


@st.cache_resource
def database():
    db = get_db()
    ensure_indexes(db)
    return db


def color_for(segment: str) -> str:
    return SEGMENT_COLORS.get(segment, "#3b82f6")


def format_ts(val) -> str:
    if not val:
        return "—"
    dt = to_utc(val)
    return dt.strftime("%Y-%m-%d %H:%M:%S UTC")


db = database()

# --- Sidebar Controls & Architecture Status ---
with st.sidebar:
    st.markdown("### Contrôle du Dashboard")
    refresh_choice = st.selectbox(
        "Rafraîchissement automatique",
        options=[("Toutes les 5 s", 5), ("Toutes les 3 s", 3), ("Toutes les 10 s", 10), ("Manuel (pause)", None)],
        format_func=lambda x: x[0],
        index=0,
    )
    refresh_sec = refresh_choice[1]
    if st.button("Rafraîchir maintenant", use_container_width=True):
        st.rerun()

    st.divider()
    st.markdown("### Architecture Lambda")
    cstats = collection_stats(db)
    st.caption("**Couche Batch (MongoDB `profil_batch`)**")
    st.markdown(f"`{cstats['batch_total']:,}` documents historiques")
    st.caption("**Couche Speed (MongoDB `profil_temps_reel`)**")
    st.markdown(f"`{cstats['realtime_total']:,}` documents temps réel")
    st.divider()
    st.markdown(
        """
        **Règle de fusion (Serving Layer)**  
        Pour chaque `user_id`, le profil `speed` est retenu **uniquement** si son `updated_at` est strictement plus récent que `profil_batch`.  
        Le recalcul batch périodique réconcilie les dérives.
        """
    )


def render_live_dashboard():
    counts, moves, active_rt = overview(db)
    now_utc = datetime.now(timezone.utc).strftime("%H:%M:%S UTC")

    is_live = len(active_rt) > 0
    pill_html = (
        f'<span class="status-pill pill-live">Flux temps réel actif — {len(active_rt):,} profils speed prioritaires · MAJ {now_utc}</span>'
        if is_live
        else f'<span class="status-pill pill-batch">Vue Batch uniquement — en attente d\'événements Kafka · MAJ {now_utc}</span>'
    )

    st.markdown(
        f"""
        <div class="hero-banner">
          <p class="hero-title">Segmentation Clients en Temps Réel — Architecture Lambda</p>
          <p class="hero-sub">Fusion dynamique HDFS / Spark MLlib (Batch) + Kafka / Structured Streaming (Speed) via MongoDB</p>
          {pill_html}
        </div>
        """,
        unsafe_allow_html=True,
    )

    if not counts:
        st.info("Aucun profil disponible dans MongoDB. Lancez `batch/run_batch.py` ou `python serving/seed_mock.py`.")
        return

    total_clients = sum(counts.values())
    active_rt_count = len(active_rt)
    rt_pct = (active_rt_count / total_clients * 100.0) if total_clients else 0.0
    mig_count = len(moves)
    mig_rate = (mig_count / active_rt_count * 100.0) if active_rt_count else 0.0
    latencies_s = [doc["latency_ms"] / 1000.0 for doc in active_rt if doc.get("latency_ms") is not None]
    med_lat = float(pd.Series(latencies_s).median()) if latencies_s else None
    p95_lat = float(pd.Series(latencies_s).quantile(0.95)) if latencies_s else None

    # --- Top KPI Row ---
    k1, k2, k3, k4, k5 = st.columns(5)
    k1.metric("Clients (vue fusionnée)", f"{total_clients:,}", f"{len(counts)} segments actifs")
    k2.metric("Profils temps réel actifs", f"{active_rt_count:,}", f"{rt_pct:.2f}% de la base")
    k3.metric("Migrations de segment", f"{mig_count:,}", f"{mig_rate:.1f}% des actifs speed")
    k4.metric(
        "Latence médiane (speed)",
        f"{med_lat:.2f} s" if med_lat is not None else "N/A",
        f"P95 : {p95_lat:.2f} s" if p95_lat is not None else "en attente",
    )
    last_rt_ts = max((to_utc(d["updated_at"]) for d in active_rt if d.get("updated_at")), default=None)
    k5.metric(
        "Dernier événement speed",
        last_rt_ts.strftime("%H:%M:%S") if last_rt_ts else "—",
        last_rt_ts.strftime("%Y-%m-%d UTC") if last_rt_ts else "aucun flux",
    )

    st.write("")
    tab_overview, tab_migrations, tab_inspector = st.tabs(
        ["Vue d'ensemble & Segments", "Migrations & Latence Speed", "Inspecteur Fusion Client"]
    )

    # --- TAB 1: Overview & Segment Distribution ---
    with tab_overview:
        dist_df = pd.DataFrame(
            [
                {
                    "Segment": seg,
                    "Clients": n,
                    "Part (%)": round(100.0 * n / total_clients, 2),
                    "Couleur": color_for(seg),
                    "Action marketing recommandée": SEGMENT_ACTIONS.get(seg, "Suivi comportemental standard"),
                }
                for seg, n in sorted(counts.items(), key=lambda x: -x[1])
            ]
        )

        col_bar, col_donut = st.columns([3, 2])
        with col_bar:
            st.markdown("#### Répartition des clients par segment (vue fusionnée)")
            color_scale = alt.Scale(domain=dist_df["Segment"].tolist(), range=dist_df["Couleur"].tolist())
            base = alt.Chart(dist_df).encode(
                y=alt.Y("Segment:N", sort="-x", title=None, axis=alt.Axis(labelLimit=200)),
                x=alt.X("Clients:Q", title="Nombre de clients"),
                color=alt.Color("Segment:N", scale=color_scale, legend=None),
                tooltip=[
                    alt.Tooltip("Segment:N"),
                    alt.Tooltip("Clients:Q", format=","),
                    alt.Tooltip("Part (%):Q", format=".2f"),
                ],
            )
            bars = base.mark_bar(cornerRadiusTopRight=6, cornerRadiusBottomRight=6, height=34)
            text = base.mark_text(align="left", dx=6, fontWeight="bold", color="#000000").encode(
                text=alt.Text("Clients:Q", format=",")
            )
            st.altair_chart((bars + text).properties(height=max(240, 56 * len(dist_df))), use_container_width=True)

        with col_donut:
            st.markdown("#### Part relative des segments (%)")
            donut = (
                alt.Chart(dist_df)
                .mark_arc(innerRadius=68, outerRadius=115, stroke="rgba(148, 163, 184, 0.35)", strokeWidth=1.5)
                .encode(
                    theta=alt.Theta("Clients:Q"),
                    color=alt.Color(
                        "Segment:N",
                        scale=color_scale,
                        legend=alt.Legend(orient="bottom", columns=2, title=None),
                    ),
                    tooltip=[
                        alt.Tooltip("Segment:N"),
                        alt.Tooltip("Clients:Q", format=","),
                        alt.Tooltip("Part (%):Q", format=".2f"),
                    ],
                )
                .properties(height=300)
            )
            st.altair_chart(donut, use_container_width=True)

        st.markdown("#### Détail des segments et leviers marketing")
        st.dataframe(
            dist_df[["Segment", "Clients", "Part (%)", "Action marketing recommandée"]],
            hide_index=True,
            use_container_width=True,
            column_config={
                "Clients": st.column_config.NumberColumn("Clients", format="%d"),
                "Part (%)": st.column_config.ProgressColumn("Part (%)", min_value=0, max_value=100, format="%.2f%%"),
            },
        )

    # --- TAB 2: Migrations & Latency ---
    with tab_migrations:
        col_mat, col_lat = st.columns([3, 2])
        with col_mat:
            st.markdown("#### Matrice de transition (Batch → Temps réel)")
            if moves:
                moves_df = pd.DataFrame(moves)
                trans_df = (
                    moves_df.groupby(["de", "vers"]).size().reset_index(name="Migrations")
                )
                trans_df["Migrations"] = trans_df["Migrations"].astype(int)
                max_mig = float(trans_df["Migrations"].max()) if len(trans_df) else 1.0
                heat = (
                    alt.Chart(trans_df)
                    .mark_rect(cornerRadius=6, stroke="rgba(148, 163, 184, 0.35)", strokeWidth=1)
                    .encode(
                        x=alt.X("vers:N", title="Segment Temps Réel (vers)", axis=alt.Axis(labelAngle=-15, labelLimit=180)),
                        y=alt.Y("de:N", title="Segment Batch (de)", axis=alt.Axis(labelLimit=180)),
                        fill=alt.Fill("Migrations:Q", scale=alt.Scale(scheme="blues"), title="Clients"),
                        tooltip=[
                            alt.Tooltip("de:N", title="Origine (Batch)"),
                            alt.Tooltip("vers:N", title="Cible (Temps réel)"),
                            alt.Tooltip("Migrations:Q", title="Clients", format=","),
                        ],
                    )
                )
                labels = (
                    alt.Chart(trans_df)
                    .mark_text(fontWeight="bold", fontSize=14)
                    .encode(
                        x="vers:N",
                        y="de:N",
                        text=alt.Text("Migrations:Q", format=","),
                        color=alt.condition(
                            alt.datum.Migrations > (max_mig * 0.5),
                            alt.value("#ffffff"),
                            alt.value("#0f172a"),
                        ),
                    )
                )
                chart_mat = (heat + labels).resolve_scale(color="independent").properties(height=300)
                st.altair_chart(chart_mat, use_container_width=True)
            else:
                st.info("Aucune migration de segment détectée pour le moment. Lancez `producer.py` pour observer les transitions en direct.")

        with col_lat:
            st.markdown("#### Distribution de la latence Speed (secondes)")
            if latencies_s:
                lat_df = pd.DataFrame({"Latence (s)": latencies_s})
                hist = (
                    alt.Chart(lat_df)
                    .mark_bar(color="#0d9488", cornerRadiusTopLeft=4, cornerRadiusTopRight=4, opacity=0.85)
                    .encode(
                        x=alt.X("Latence (s):Q", bin=alt.Bin(maxbins=20), title="Latence de bout en bout (s)"),
                        y=alt.Y("count():Q", title="Nombre de profils"),
                        tooltip=[alt.Tooltip("count():Q", title="Profils")],
                    )
                )
                med_rule = (
                    alt.Chart(pd.DataFrame({"m": [med_lat]}))
                    .mark_rule(color="#dc2626", strokeDash=[5, 4], strokeWidth=2)
                    .encode(x="m:Q")
                )
                st.altair_chart((hist + med_rule).properties(height=250), use_container_width=True)
                st.caption(
                    f"Min : **{min(latencies_s):.2f} s** · Médiane : **{med_lat:.2f} s** · "
                    f"P95 : **{p95_lat:.2f} s** · Max : **{max(latencies_s):.2f} s**"
                )
            else:
                st.info("Aucune mesure de latence disponible pour l'instant.")

        if moves:
            st.markdown("#### Flux des dernières migrations observées")
            moves_df = pd.DataFrame(moves).sort_values("date", ascending=False)
            moves_df["date"] = moves_df["date"].dt.strftime("%Y-%m-%d %H:%M:%S UTC")
            f1, f2 = st.columns(2)
            src_filter = f1.multiselect("Filtrer par segment d'origine (Batch)", sorted(moves_df["de"].unique()))
            dst_filter = f2.multiselect("Filtrer par segment cible (Temps réel)", sorted(moves_df["vers"].unique()))
            filtered = moves_df.copy()
            if src_filter:
                filtered = filtered[filtered["de"].isin(src_filter)]
            if dst_filter:
                filtered = filtered[filtered["vers"].isin(dst_filter)]
            st.dataframe(
                filtered.rename(columns={"user_id": "Client (user_id)", "de": "Origine (Batch)", "vers": "Cible (Speed)", "date": "Horodatage UTC"}).head(50),
                hide_index=True,
                use_container_width=True,
            )

    # --- TAB 3: Customer Merge-on-Read Inspector ---
    with tab_inspector:
        st.markdown("#### Comparaison Batch vs Temps Réel (Fusion à la lecture)")
        migrated_ids = [m["user_id"] for m in sorted(moves, key=lambda x: x["date"], reverse=True)[:25]]
        rt_ids = [d["user_id"] for d in active_rt[:25]]
        quick_options = list(dict.fromkeys(migrated_ids + rt_ids))

        c_pick, c_input = st.columns([2, 2])
        selected_quick = c_pick.selectbox(
            "Sélection rapide (clients récemment migrés / actifs)",
            options=["— Saisie manuelle —"] + quick_options,
            index=1 if quick_options else 0,
        )
        manual_uid = c_input.text_input(
            "Ou saisir un identifiant `user_id`",
            value="",
            placeholder="Ex: 467916806 (prioritaire sur la liste)",
        ).strip()
        uid = manual_uid if manual_uid else (
            selected_quick if selected_quick != "— Saisie manuelle —" else sample_user_id(db)
        )

        if uid:
            batch_doc, rt_doc, fused_doc = get_profile_comparison(db, uid)
            if not fused_doc:
                st.warning(f"Aucun profil trouvé pour `user_id = {uid}` dans `profil_batch` ou `profil_temps_reel`.")
            else:
                winner = fused_doc.get("source", "inconnue")
                if winner == "speed":
                    st.success(
                        f"**Vue retenue : TEMPS RÉEL (`speed`)** — Segment actif : **{fused_doc.get('segment_label')}** "
                        f"(plus récent que le batch, horodaté `{format_ts(fused_doc.get('updated_at'))}`)"
                    )
                else:
                    st.info(
                        f"**Vue retenue : HISTORIQUE (`batch`)** — Segment actif : **{fused_doc.get('segment_label')}** "
                        f"(horodaté `{format_ts(fused_doc.get('updated_at'))}`)"
                    )

                col_b, col_s = st.columns(2)
                with col_b:
                    css_cls = "profile-card profile-card-win" if winner == "batch" else "profile-card"
                    st.markdown(f'<div class="{css_cls}"><b>Vue Batch (<code>profil_batch</code>)</b></div>', unsafe_allow_html=True)
                    if batch_doc:
                        st.write(f"**Segment :** {batch_doc.get('segment_label')} (cluster `{batch_doc.get('cluster_id')}`)")
                        st.write(f"**Mis à jour :** `{format_ts(batch_doc.get('updated_at'))}`")
                        b_rows = [
                            {"Indicateur": label, "Valeur": round(float(batch_doc.get(k, 0.0)), 3)}
                            for k, label in FEATURE_LABELS.items()
                        ]
                        st.dataframe(pd.DataFrame(b_rows), hide_index=True, use_container_width=True)
                    else:
                        st.caption("Absent de `profil_batch` (nouveau client apparu uniquement dans le flux temps réel).")

                with col_s:
                    css_cls = "profile-card profile-card-win" if winner == "speed" else "profile-card"
                    st.markdown(f'<div class="{css_cls}"><b>Vue Temps Réel (<code>profil_temps_reel</code>)</b></div>', unsafe_allow_html=True)
                    if rt_doc:
                        st.write(f"**Segment :** {rt_doc.get('segment_label')} (cluster `{rt_doc.get('cluster_id')}`)")
                        lat_txt = f" · Latence : `{rt_doc['latency_ms'] / 1000:.2f} s`" if rt_doc.get("latency_ms") is not None else ""
                        st.write(f"**Mis à jour :** `{format_ts(rt_doc.get('updated_at'))}`{lat_txt}")
                        s_rows = [
                            {"Indicateur": label, "Valeur": round(float(rt_doc.get(k, 0.0)), 3)}
                            for k, label in FEATURE_LABELS.items()
                        ]
                        st.dataframe(pd.DataFrame(s_rows), hide_index=True, use_container_width=True)
                    else:
                        st.caption("Aucun événement récent dans `profil_temps_reel`.")

                with st.expander("Voir le document JSON fusionné brut"):
                    st.json({k: str(v) if k == "updated_at" else v for k, v in fused_doc.items()})


if refresh_sec is not None:
    @st.fragment(run_every=refresh_sec)
    def live_fragment():
        render_live_dashboard()

    live_fragment()
else:
    render_live_dashboard()

