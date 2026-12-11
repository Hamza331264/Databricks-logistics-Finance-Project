import os
import altair as alt
import pandas as pd
import streamlit as st
from databricks import sql
from databricks.sdk import WorkspaceClient
from databricks.sdk.core import Config

st.set_page_config(page_title="Logistics & Finance", layout="wide")
CAT = os.getenv("UC_CATALOG", "workspace")
KPI = f"{CAT}.logistics_finance.gold_logistics_kpis"
SUP = f"{CAT}.logistics_finance.gold_supplier_scorecard"
cfg = Config()
RED, GREEN, BLUE = "#d64545", "#2e9e6b", "#3b7dd8"


@st.cache_data(ttl=600)
def q(query: str) -> pd.DataFrame:
    with sql.connect(
        server_hostname=cfg.host,
        http_path=f"/sql/1.0/warehouses/{os.environ['DATABRICKS_WAREHOUSE_ID']}",
        credentials_provider=lambda: cfg.authenticate,
    ) as c, c.cursor() as cur:
        cur.execute(query)
        return cur.fetchall_arrow().to_pandas()


def in_list(col, vals):
    return f"{col} IN ({', '.join(repr(str(v)) for v in vals)})"


def bar(df, cat, val, title, signed=True, fmt=",.2f"):
    """Barres horizontales triées ; rouge = dépassement, vert = économie."""
    color = (alt.condition(alt.datum[val] > 0, alt.value(RED), alt.value(GREEN))
             if signed else alt.value(BLUE))
    return (alt.Chart(df, title=title).mark_bar().encode(
        x=alt.X(f"{val}:Q", title=None), y=alt.Y(f"{cat}:N", sort="-x", title=None),
        color=color, tooltip=[cat, alt.Tooltip(val, format=fmt)]).properties(height=280))


# ------------------------------------------------------------------ Filtres
st.title("Pilotage Logistique & Finance — SBU")
sb = st.sidebar
sb.header("Filtres")
years = q(f"SELECT DISTINCT shipment_year y FROM {KPI} ORDER BY 1")["y"].tolist()
all_sites = q(f"SELECT DISTINCT site FROM {KPI} ORDER BY 1")["site"].tolist()
all_modes = q(f"SELECT DISTINCT transport_mode m FROM {KPI} ORDER BY 1")["m"].tolist()
year = sb.selectbox("Année", years, index=len(years) - 1)
sites = sb.multiselect("Sites", all_sites, default=all_sites)
modes = sb.multiselect("Modes de transport", all_modes, default=all_modes)
sb.header("Objectifs")
tol = sb.slider("Tolérance budget (%)", 0.0, 10.0, 3.0, 0.5)
target_ot = sb.slider("Objectif ponctualité (%)", 70, 100, 85)
if not sites or not modes:
    st.warning("Sélectionnez au moins un site et un mode.")
    st.stop()

base = f"{in_list('site', sites)} AND {in_list('transport_mode', modes)}"
W = f"WHERE {base} AND shipment_year = {int(year)}"

# ------------------------------------------------------------------ Données
ky = q(f"""SELECT shipment_year y, SUM(shipments) s, SUM(transport_cost_mad) a, SUM(budget_cost_mad) b,
                  SUM(volume_tons) t, SUM(late_shipments) l, SUM(stockout_shipments) so,
                  SUM(delay_penalty_mad) p, SUM(purchase_cost_mad) pur
           FROM {KPI} WHERE {base} GROUP BY 1""").set_index("y")
if year not in ky.index:
    st.warning("Aucune donnée pour cette sélection.")
    st.stop()


def derive(r):
    return dict(a=r.a, var=r.a - r.b, var_pct=100 * (r.a - r.b) / r.b, cpt=r.a / r.t,
                ot=100 * (1 - r.l / r.s), so=100 * r.so / r.s, pen=r.p, lp=100 * r.a / r.pur)


cur_k = derive(ky.loc[year])
prev_k = derive(ky.loc[year - 1]) if (year - 1) in ky.index else None


def d(key, pct=False):  # variation vs N-1
    if not prev_k:
        return None
    return f"{(cur_k[key] - prev_k[key]):+.1f} pts" if pct else f"{100*(cur_k[key]/prev_k[key]-1):+.1f} % vs N-1"


monthly = q(f"""SELECT month_start, SUM(transport_cost_mad)/1e6 reel, SUM(budget_cost_mad)/1e6 budget,
                       SUM(variance_mad)/1e6 ecart, SUM(volume_tons) t,
                       100*(1-SUM(late_shipments)/SUM(shipments)) on_time,
                       100*SUM(stockout_shipments)/SUM(shipments) stockout
                FROM {KPI} {W} GROUP BY 1 ORDER BY 1""")
monthly["ecart_cumule"] = monthly["ecart"].cumsum()

by_site = q(f"""SELECT site, SUM(variance_mad)/1e6 ecart, 100*SUM(variance_mad)/SUM(budget_cost_mad) ecart_pct
                FROM {KPI} {W} GROUP BY 1""")
by_mode = q(f"""SELECT transport_mode mode, SUM(variance_mad)/1e6 ecart,
                       SUM(transport_cost_mad)/SUM(volume_tons) cout_tonne
                FROM {KPI} {W} GROUP BY 1""")
by_mat = q(f"""SELECT material_category matiere, SUM(variance_mad)/1e6 ecart,
                      100*SUM(variance_mad)/SUM(budget_cost_mad) ecart_pct,
                      100*SUM(transport_cost_mad)/SUM(purchase_cost_mad) logistique_pct_achat,
                      SUM(transport_cost_mad)/1e6 cout
               FROM {KPI} {W} GROUP BY 1""")
cpt_mode = q(f"""SELECT month_start, transport_mode mode, SUM(transport_cost_mad)/SUM(volume_tons) v
                 FROM {KPI} {W} GROUP BY 1,2 ORDER BY 1""").pivot(index="month_start", columns="mode", values="v")
sup = q(f"""SELECT supplier fournisseur, SUM(shipments) expeditions,
                   SUM(on_time_pct*shipments)/SUM(shipments) ponctualite_pct,
                   SUM(stockout_rate_pct*shipments)/SUM(shipments) ruptures_pct,
                   SUM(delay_penalty_mad)/1e3 penalite_kMAD, SUM(volume_tons) tonnes
            FROM {SUP} WHERE {in_list('site', sites)} AND shipment_year = {int(year)}
            GROUP BY 1""").round(2)
sup["statut"] = sup["ponctualite_pct"].apply(lambda v: "⚠️ Sous objectif" if v < target_ot else "✅ OK")

tab1, tab2, tab3, tab4 = st.tabs(["Synthèse", "Coûts & Budget", "Service & Fournisseurs", "Assistant Genie"])

# ------------------------------------------------------------------ 1. Synthèse
with tab1:
    m = st.columns(6)
    m[0].metric("Coût transport (MMAD)", f"{cur_k['a']/1e6:,.1f}", d("a"), delta_color="inverse")
    m[1].metric("Écart vs budget", f"{cur_k['var_pct']:+.1f} %", f"{cur_k['var']/1e6:+.2f} MMAD", delta_color="inverse")
    m[2].metric("MAD / tonne", f"{cur_k['cpt']:,.0f}", d("cpt"), delta_color="inverse")
    m[3].metric("Livraisons à l'heure", f"{cur_k['ot']:.1f} %", d("ot", True))
    m[4].metric("Taux de rupture", f"{cur_k['so']:.1f} %", d("so", True), delta_color="inverse")
    m[5].metric("Coût des retards (MMAD)", f"{cur_k['pen']/1e6:,.2f}", d("pen"), delta_color="inverse")

    # Messages clés automatiques
    st.subheader("Messages clés")
    top_site = by_site.sort_values("ecart", ascending=False).iloc[0]
    top_mat = by_mat.sort_values("ecart", ascending=False).iloc[0]
    worst_m = monthly.sort_values("ecart", ascending=False).iloc[0]
    low_sup = sup[sup["ponctualite_pct"] < target_ot]
    pen_share = 100 * low_sup["penalite_kMAD"].sum() / max(sup["penalite_kMAD"].sum(), 1)
    (st.error if cur_k["var_pct"] > tol else st.success)(
        f"Budget : écart de {cur_k['var_pct']:+.1f} % ({cur_k['var']/1e6:+.2f} MMAD) "
        f"— {'au-dessus' if cur_k['var_pct'] > tol else 'dans'} la tolérance de {tol:.1f} %.")
    st.info(
        f"**Site** le plus en dépassement : {top_site.site} ({top_site.ecart:+.2f} MMAD, {top_site.ecart_pct:+.1f} %).  \n"
        f"**Matière** la plus en dépassement : {top_mat.matiere} ({top_mat.ecart:+.2f} MMAD).  \n"
        f"**Pire mois** : {worst_m.month_start:%B %Y} ({worst_m.ecart:+.2f} MMAD).  \n"
        f"**Fournisseurs** : {len(low_sup)} sur {len(sup)} sont sous l'objectif de {target_ot} % de ponctualité "
        f"et concentrent {pen_share:.0f} % du coût des retards.")

    c1, c2 = st.columns(2)
    c1.subheader("Réel vs Budget (MMAD)")
    c1.line_chart(monthly.set_index("month_start")[["reel", "budget"]])
    c2.subheader("Écart cumulé depuis janvier (MMAD)")
    c2.area_chart(monthly.set_index("month_start")[["ecart_cumule"]])

# ------------------------------------------------------------------ 2. Coûts & Budget
with tab2:
    st.caption("Rouge = dépassement du budget, vert = économie.")
    a, b, c = st.columns(3)
    a.altair_chart(bar(by_site, "site", "ecart", "Écart par site (MMAD)"), use_container_width=True)
    b.altair_chart(bar(by_mode, "mode", "ecart", "Écart par mode (MMAD)"), use_container_width=True)
    c.altair_chart(bar(by_mat.nlargest(8, "ecart"), "matiere", "ecart", "Top 8 matières en dépassement (MMAD)"),
                   use_container_width=True)

    a, b = st.columns(2)
    a.subheader("Coût par tonne par mode (MAD/t)")
    a.line_chart(cpt_mode)
    b.altair_chart(bar(by_mat.nlargest(10, "logistique_pct_achat"), "matiere", "logistique_pct_achat",
                       "Poids de la logistique dans le coût d'achat (%)", signed=False, fmt=",.1f"),
                   use_container_width=True)

    st.subheader("Détail par matière")
    st.dataframe(by_mat.sort_values("ecart", ascending=False).round(2), hide_index=True, use_container_width=True)
    st.download_button("Télécharger l'évolution mensuelle (CSV)", monthly.to_csv(index=False).encode(),
                       f"kpi_mensuels_{year}.csv", "text/csv")

# ------------------------------------------------------------------ 3. Service & Fournisseurs
with tab3:
    a, b = st.columns(2)
    a.subheader("Ponctualité mensuelle (%)")
    mt = monthly.set_index("month_start")[["on_time"]].assign(objectif=target_ot)
    a.line_chart(mt)
    b.subheader("Taux de rupture mensuel (%)")
    b.line_chart(monthly.set_index("month_start")[["stockout"]])

    st.subheader("Matrice de risque fournisseurs")
    st.caption("En bas à gauche = peu ponctuel ; en haut = coût des retards élevé ; taille = volume.")
    sc = (alt.Chart(sup).mark_circle(opacity=0.75).encode(
        x=alt.X("ponctualite_pct:Q", title="Ponctualité (%)", scale=alt.Scale(zero=False)),
        y=alt.Y("penalite_kMAD:Q", title="Coût des retards (kMAD)"),
        size=alt.Size("tonnes:Q", legend=None),
        color=alt.Color("statut:N", scale=alt.Scale(domain=["✅ OK", "⚠️ Sous objectif"], range=[GREEN, RED])),
        tooltip=["fournisseur", "ponctualite_pct", "penalite_kMAD", "expeditions"]).properties(height=340))
    st.altair_chart(sc, use_container_width=True)

    st.subheader("Fournisseurs à surveiller")
    st.dataframe(sup.sort_values("penalite_kMAD", ascending=False).head(10), hide_index=True,
                 use_container_width=True,
                 column_config={"ponctualite_pct": st.column_config.ProgressColumn(
                     "Ponctualité %", min_value=0, max_value=100, format="%.1f")})

# ------------------------------------------------------------------ 4. Genie
with tab4:
    st.caption("Exemples : « Quel site dépasse le plus son budget ? », « Top 5 fournisseurs par coût des retards », "
               "« Évolution mensuelle du coût par tonne routier »")
    w = WorkspaceClient()
    space = os.environ["GENIE_SPACE_ID"]
    st.session_state.setdefault("msgs", [])
    st.session_state.setdefault("conv", None)


    def show(kind, content):
        if kind == "df":
            st.dataframe(content, use_container_width=True)
        elif kind == "sql":
            st.code(content, "sql")
        else:
            st.write(content)


    def ask(text):
        """Envoie la question à Genie ; en cas d'échec, remonte le vrai message d'erreur."""
        if st.session_state.conv is None:
            wait = w.genie.start_conversation(space, text)
            st.session_state.conv = wait.response.conversation_id
        else:
            wait = w.genie.create_message(space, st.session_state.conv, text)
        conv, mid = st.session_state.conv, wait.response.message_id
        try:
            return wait.result()
        except Exception:
            m = w.genie.get_message(space, conv, mid)
            st.session_state.conv = None  # repartir d'une conversation propre
            err = m.error.error if (m.error and getattr(m.error, "error", None)) else str(m.error or m.status)
            raise RuntimeError(err)


    for role, kind, content in st.session_state.msgs:
        with st.chat_message(role):
            show(kind, content)

    if prompt := st.chat_input("Votre question..."):
        st.session_state.msgs.append(("user", "text", prompt))
        with st.chat_message("user"):
            st.write(prompt)
        with st.chat_message("assistant"):
            try:
                with st.spinner("Genie analyse..."):
                    msg = ask(prompt)
                    out = []
                    for att in msg.attachments or []:
                        if att.text:
                            out.append(("assistant", "text", att.text.content))
                        if att.query:
                            out.append(("assistant", "sql", att.query.query))
                            # Compatible avec les anciennes et nouvelles versions du SDK
                            fn = (getattr(w.genie, "get_message_attachment_query_result", None)
                                  or w.genie.get_message_query_result_by_attachment)
                            r = fn(space, msg.conversation_id, msg.id, att.attachment_id)
                            sr = r.statement_response
                            cols = [c.name for c in sr.manifest.schema.columns]
                            out.append(("assistant", "df",
                                        pd.DataFrame(sr.result.data_array or [], columns=cols)))
                for role, kind, content in out or [("assistant", "text", "Pas de réponse, reformulez.")]:
                    st.session_state.msgs.append((role, kind, content))
                    show(kind, content)
            except Exception as e:
                st.error(f"Genie n'a pas pu répondre : {e}")