from __future__ import annotations

import io
import os

import pandas as pd
import plotly.express as px
import requests
import streamlit as st

from metrics import STATE_ABBREVIATIONS, STATE_NAMES

WEBHDFS_URL = os.getenv("WEBHDFS_URL", "http://namenode:9870").rstrip("/")
HDFS_USER = os.getenv("HADOOP_USER_NAME", "hadoop")
DATA_PROFILE = os.getenv("DATA_PROFILE", "small")
EXPORT_ROOT = "/datalake/gold/analytics/export"

st.set_page_config(page_title="Census · Analytics", page_icon="📊", layout="wide")


@st.cache_data(ttl=120, show_spinner="Lecture des tables Gold dans HDFS…")
def load_table(name: str) -> pd.DataFrame:
    directory = f"{EXPORT_ROOT}/{name}"
    listing_url = f"{WEBHDFS_URL}/webhdfs/v1{directory}"
    listing = requests.get(listing_url, params={"op": "LISTSTATUS", "user.name": HDFS_USER}, timeout=20)
    listing.raise_for_status()
    statuses = listing.json().get("FileStatuses", {}).get("FileStatus", [])
    parts = [item["pathSuffix"] for item in statuses if item["pathSuffix"].startswith("part-")
             and item["pathSuffix"].endswith(".csv")]
    if not parts:
        raise FileNotFoundError(f"Aucun CSV exporté pour {name} dans HDFS.")
    content = requests.get(
        f"{WEBHDFS_URL}/webhdfs/v1{directory}/{parts[0]}",
        params={"op": "OPEN", "user.name": HDFS_USER}, timeout=90,
    )
    content.raise_for_status()
    return pd.read_csv(io.BytesIO(content.content))


def state_frame(frame: pd.DataFrame) -> pd.DataFrame:
    result = frame.copy()
    result["state"] = result["state"].astype(str).str.zfill(2)
    result["state_name"] = result["state"].map(STATE_NAMES).fillna(result["state"])
    return result


def pct(value: object, digits: int = 1) -> str:
    try:
        number = float(value)
        return f"{number:.{digits}%}" if pd.notna(number) else "—"
    except (TypeError, ValueError):
        return "—"


def money(value: object) -> str:
    try:
        number = float(value)
        return "US$" + f"{number:,.0f}" if pd.notna(number) else "—"
    except (TypeError, ValueError):
        return "—"


def show_overview(states: pd.DataFrame, counties: pd.DataFrame, quality: pd.DataFrame) -> None:
    st.title("Population et inégalités aux États-Unis")
    st.caption("Exploration des estimations pondérées ACS PUMS, de l’économie des comtés et des profils appris par Spark MLlib.")
    population = pd.to_numeric(states.get("population_estimate"), errors="coerce").sum()
    poverty = pd.to_numeric(states.get("poverty_rate"), errors="coerce")
    weights = pd.to_numeric(states.get("population_estimate"), errors="coerce")
    national_poverty = (poverty * weights).sum() / weights[poverty.notna()].sum() if weights[poverty.notna()].sum() else float("nan")
    gap = pd.to_numeric(states.get("gender_wage_gap"), errors="coerce").dropna()
    acs_counties = int(pd.to_numeric(counties.get("acs_year"), errors="coerce").notna().sum())
    k1, k2, k3, k4 = st.columns(4)
    k1.metric("Population estimée par les poids PUMS", f"{population:,.0f}")
    k2.metric("Taux de pauvreté PUMS pondéré", pct(national_poverty))
    k3.metric("Écart salarial moyen femmes/hommes", pct(gap.mean() if len(gap) else None))
    k4.metric("Comtés analysés", f"{len(counties):,}", f"{acs_counties:,} avec ACS county" if acs_counties else "population + économie CBP")

    states = state_frame(states)
    states["abbr"] = states["state_name"].map(STATE_ABBREVIATIONS)
    map_data = states.dropna(subset=["abbr", "poverty_rate"])
    st.subheader("Pauvreté pondérée par État")
    if not map_data.empty:
        fig = px.choropleth(
            map_data, locations="abbr", locationmode="USA-states", scope="usa",
            color="poverty_rate", color_continuous_scale="YlOrRd",
            hover_name="state_name", hover_data={"poverty_rate": ":.1%", "population_estimate": ":,.0f", "abbr": False},
            labels={"poverty_rate": "Part sous le seuil de pauvreté", "population_estimate": "Population estimée"},
        )
        fig.update_layout(margin={"l": 0, "r": 0, "t": 10, "b": 0}, geo_bgcolor="rgba(0,0,0,0)")
        st.plotly_chart(fig, use_container_width=True)
    else:
        st.info("Pas encore de résultats PUMS Gold. Lancez le profil analytics après l’ingestion.")

    left, right = st.columns(2)
    with left:
        ranked = states.dropna(subset=["poverty_rate"]).sort_values("poverty_rate", ascending=False).head(10)
        fig = px.bar(ranked, x="poverty_rate", y="state_name", orientation="h", title="10 taux de pauvreté les plus élevés",
                     labels={"poverty_rate": "Taux pondéré", "state_name": "État"}, color="poverty_rate", color_continuous_scale="YlOrRd")
        fig.update_layout(yaxis={"categoryorder": "total ascending"}, coloraxis_showscale=False)
        st.plotly_chart(fig, use_container_width=True)
    with right:
        fig = px.scatter(states, x="median_income", y="poverty_rate", size="population_estimate", color="gender_wage_gap",
                         hover_name="state_name", color_continuous_scale="RdBu_r",
                         labels={"median_income": "Revenu individuel médian (PUMS, non pondéré)",
                                 "poverty_rate": "Pauvreté (pondérée)", "gender_wage_gap": "Écart salarial femmes/hommes"},
                         title="Revenu et pauvreté par État")
        st.plotly_chart(fig, use_container_width=True)

    with st.expander("Périmètre et qualité des données"):
        st.write(f"Profil demandé : **{DATA_PROFILE}**. Les taux et moyennes PUMS utilisent les poids d’enquête (PWGTP/WGTP) ; les médianes affichées sont calculées sur les lignes de l’échantillon sans pondération.")
        st.write("Les PUMS décrivent des personnes et ménages par État, pas par comté. Les profils de comté combinent les estimations de population et County Business Patterns. Les indicateurs de pauvreté/composition ACS au comté apparaissent si le producteur API ACS a été exécuté avec une clé Census.")
        st.dataframe(quality, hide_index=True, use_container_width=True)


def show_states(states: pd.DataFrame, races: pd.DataFrame, ages: pd.DataFrame, incomes: pd.DataFrame) -> None:
    st.title("Inégalités et profils de population par État")
    states = state_frame(states)
    names = sorted(states["state_name"].dropna().unique())
    selected = st.multiselect("États à comparer", names, default=names[: min(6, len(names))])
    view = states[states["state_name"].isin(selected)]
    if view.empty:
        st.info("Sélectionnez un ou plusieurs États.")
        return
    metric_labels = {
        "poverty_rate": "Pauvreté", "uninsured_rate": "Sans assurance maladie", "disability_rate": "Handicap",
        "bachelors_plus_rate": "Diplôme universitaire (25+)", "employment_rate": "Emploi dans la population active",
        "gender_wage_gap": "Écart salarial femmes/hommes", "rent_burden_over_30_share": "Charge locative > 30 %",
        "owner_occupied_share": "Logements occupés par leur propriétaire",
    }
    chosen = st.selectbox("Indicateur à comparer", list(metric_labels), format_func=metric_labels.get)
    fig = px.bar(view.sort_values(chosen), x=chosen, y="state_name", orientation="h", color=chosen,
                 color_continuous_scale="Tealrose", title=metric_labels[chosen],
                 labels={chosen: "Part pondérée", "state_name": "État"})
    fig.update_layout(yaxis={"categoryorder": "total ascending"}, coloraxis_showscale=False)
    st.plotly_chart(fig, use_container_width=True)

    detail = view[["state_name", "population_sample", "population_estimate", "median_income", "income_p90_p10_ratio",
                   "poverty_rate", "uninsured_rate", "gender_wage_gap", "median_rent_burden", "median_home_value"]].copy()
    detail.columns = ["État", "Lignes PUMS", "Population estimée", "Revenu médian échantillon", "Ratio P90/P10 échantillon",
                      "Pauvreté", "Sans assurance", "Écart salarial", "Charge locative médiane", "Valeur logement médiane"]
    st.dataframe(detail, hide_index=True, use_container_width=True)

    race = state_frame(races)
    age = state_frame(ages)
    income = state_frame(incomes)
    if len(selected) == 1:
        state_name = selected[0]
        c1, c2 = st.columns(2)
        with c1:
            subset = race[race["state_name"] == state_name]
            st.subheader(f"Composition et revenus — {state_name}")
            fig = px.bar(subset.sort_values("population_share", ascending=False), x="race_group", y="population_share",
                         color="poverty_rate", color_continuous_scale="YlOrRd", labels={"race_group": "Groupe", "population_share": "Part pondérée"})
            st.plotly_chart(fig, use_container_width=True)
        with c2:
            age_rows = age[age["state_name"] == state_name]
            fig = px.pie(age_rows, names="age_group", values="population_estimate", hole=0.45,
                         title=f"Répartition estimée par âge — {state_name}")
            st.plotly_chart(fig, use_container_width=True)
        income_rows = income[income["state_name"] == state_name]
        fig = px.bar(income_rows, x="income_band", y="population_estimate", title=f"Revenu individuel pondéré — {state_name}",
                     labels={"income_band": "Revenu annuel", "population_estimate": "Population estimée par PWGTP"})
        st.plotly_chart(fig, use_container_width=True)
    else:
        st.caption("Choisissez un seul État pour afficher ses répartitions par origine, âge et tranche de revenu.")


def show_counties(counties: pd.DataFrame, clusters: pd.DataFrame) -> None:
    st.title("Explorateur des comtés")
    data = counties.copy()
    data["state_fips"] = data["state_fips"].astype(str).str.zfill(2)
    data["state_name"] = data["state_fips"].map(STATE_NAMES).fillna(data["state_fips"])
    data["county_label"] = data["county_name"].fillna(data["geoid"].astype(str)) + ", " + data["state_name"]
    state_options = sorted(data["state_name"].unique())
    chosen_states = st.multiselect("États", state_options, default=state_options)
    min_population = st.number_input("Population minimale", min_value=0, value=0, step=10000)
    view = data[data["state_name"].isin(chosen_states) & (data["population"] >= min_population)].copy()
    if "cluster_id" in clusters:
        model = clusters[["geoid", "cluster_id"]].drop_duplicates("geoid")
        view = view.merge(model, on="geoid", how="left")
    if view.empty:
        st.info("Aucun comté ne correspond aux filtres.")
        return

    c1, c2 = st.columns(2)
    with c1:
        fig = px.scatter(view, x="population", y="jobs_per_1000_people", color="cluster_id" if "cluster_id" in view else "state_name",
                         size="establishments", hover_name="county_label", hover_data={"geoid": True, "jobs": ":,.0f",
                         "establishments": ":,.0f", "population": ":,.0f"}, log_x=True,
                         labels={"population": "Population (échelle log)", "jobs_per_1000_people": "Emplois / 1 000 habitants",
                                 "cluster_id": "Grappe ML"}, title="Densité d’emploi et population")
        st.plotly_chart(fig, use_container_width=True)
    with c2:
        if view["acs_poverty_rate"].notna().any():
            fig = px.scatter(view.dropna(subset=["acs_poverty_rate"]), x="median_household_income_acs", y="acs_poverty_rate",
                             color="cluster_id" if "cluster_id" in view else "state_name", size="population",
                             hover_name="county_label", labels={"median_household_income_acs": "Revenu médian ménage ACS",
                             "acs_poverty_rate": "Pauvreté ACS", "cluster_id": "Grappe ML"}, title="Revenu médian et pauvreté ACS")
            st.plotly_chart(fig, use_container_width=True)
        else:
            fig = px.scatter(view, x="establishments_per_1000_people", y="payroll_per_job_thousand_dollars",
                             color="cluster_id" if "cluster_id" in view else "state_name", size="population",
                             hover_name="county_label", labels={"establishments_per_1000_people": "Établissements / 1 000 habitants",
                             "payroll_per_job_thousand_dollars": "Masse salariale annuelle / emploi (milliers $)",
                             "cluster_id": "Grappe ML"}, title="Densité d’entreprises et rémunération")
            st.plotly_chart(fig, use_container_width=True)

    columns = ["geoid", "county_label", "population", "jobs", "establishments", "jobs_per_1000_people",
               "establishments_per_1000_people", "payroll_per_job_thousand_dollars", "acs_year", "acs_poverty_rate", "gini_index", "cluster_id"]
    columns = [column for column in columns if column in view]
    st.dataframe(view[columns].sort_values("population", ascending=False), hide_index=True, use_container_width=True)
    if not view["acs_year"].notna().any():
        st.info("Pauvreté, Gini et revenus ACS ne sont pas présents au niveau comté. Ajoutez une clé CENSUS_API_KEY et lancez le profil api, puis relancez le job analytics.")


def show_model(profiles: pd.DataFrame, evaluation: pd.DataFrame, clusters: pd.DataFrame) -> None:
    st.title("Machine Learning — profils économiques des comtés")
    silhouette_row = evaluation[evaluation["metric"] == "silhouette_squared_euclidean"]
    silhouette = float(silhouette_row.iloc[0]["value"]) if not silhouette_row.empty else float("nan")
    k_row = evaluation[evaluation["metric"] == "clusters_k"]
    k = int(k_row.iloc[0]["value"]) if not k_row.empty else profiles["cluster_id"].nunique()
    c1, c2, c3 = st.columns(3)
    c1.metric("Algorithme", "KMeans · Spark MLlib")
    c2.metric("Nombre de grappes", str(k))
    c3.metric("Silhouette (distance euclidienne au carré)", f"{silhouette:.3f}" if pd.notna(silhouette) else "—")
    st.write("Le modèle regroupe les comtés selon la population, les emplois et établissements par habitant et la masse salariale par emploi. Les variables de volume sont transformées par log(1+x), puis standardisées. Les grappes décrivent des profils statistiques ; elles ne prédisent pas la pauvreté et ne démontrent pas de causalité.")
    fig = px.scatter(profiles, x="mean_establishments_per_1000", y="mean_jobs_per_1000", size="county_count",
                     color="cluster_id", hover_data=["mean_population", "mean_payroll_per_job_thousand_dollars",
                     "mean_acs_poverty_rate"], labels={"mean_establishments_per_1000": "Établissements / 1 000 habitants",
                     "mean_jobs_per_1000": "Emplois / 1 000 habitants", "cluster_id": "Grappe",
                     "county_count": "Nombre de comtés"}, title="Centres de profils économiques")
    st.plotly_chart(fig, use_container_width=True)
    st.subheader("Profil moyen des grappes")
    st.dataframe(profiles.sort_values("cluster_id"), hide_index=True, use_container_width=True)
    st.subheader("Évaluation et paramètres enregistrés")
    st.dataframe(evaluation, hide_index=True, use_container_width=True)
    st.caption(f"Le modèle entraîné est conservé dans HDFS sous /datalake/gold/analytics/models/county_kmeans. Affectations disponibles pour {len(clusters):,} comtés.")


def main() -> None:
    st.sidebar.title("Census Analytics")
    st.sidebar.caption(f"Profil de données : **{DATA_PROFILE}**")
    page = st.sidebar.radio("Explorer", ["Vue d’ensemble", "États et inégalités", "Comtés", "Machine Learning"])
    try:
        states = load_table("states")
        counties = load_table("counties")
        races = load_table("race_groups")
        ages = load_table("age_groups")
        incomes = load_table("income_bands")
        clusters = load_table("county_clusters")
        profiles = load_table("cluster_profiles")
        evaluation = load_table("model_evaluation")
        quality = load_table("data_quality")
    except (requests.RequestException, FileNotFoundError, ValueError, KeyError) as exc:
        st.error(f"Impossible de lire les tables Gold dans HDFS : {exc}")
        st.info("Vérifiez HDFS et exécutez docker compose --profile analytics up -d --build.")
        st.stop()

    if page == "Vue d’ensemble":
        show_overview(states, counties, quality)
    elif page == "États et inégalités":
        show_states(states, races, ages, incomes)
    elif page == "Comtés":
        show_counties(counties, clusters)
    else:
        show_model(profiles, evaluation, clusters)


if __name__ == "__main__":
    main()
