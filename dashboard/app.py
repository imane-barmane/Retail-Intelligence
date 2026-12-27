from pathlib import Path
from html import escape

import pandas as pd
import plotly.express as px
import streamlit as st

from data import ROOT, COLS, read, filter_rows, metrics, aggregate


# ============================================================
# CONFIGURATION
# ============================================================

st.set_page_config(
    page_title="Retail Intelligence",
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="expanded"
)

PRIMARY = "#2563EB"
SECONDARY = "#0EA5E9"
SUCCESS = "#10B981"
WARNING = "#F59E0B"
DANGER = "#EF4444"
PURPLE = "#8B5CF6"
NAVY = "#0F172A"
MUTED = "#64748B"

PALETTE = [
    PRIMARY,
    SUCCESS,
    WARNING,
    PURPLE,
    SECONDARY,
    DANGER
]


# ============================================================
# DESIGN GLOBAL
# ============================================================

st.markdown("""
<style>

.stApp {
    background-color: #F4F7FB;
}

.block-container {
    max-width: 1700px;
    padding-top: 2rem;
    padding-bottom: 3rem;
    padding-left: 2.5rem;
    padding-right: 2.5rem;
}

[data-testid="stHeader"] {
    background: transparent;
}

[data-testid="stSidebar"] {
    background: #0F172A;
    border-right: 1px solid #1E293B;
}

[data-testid="stSidebar"] p,
[data-testid="stSidebar"] label,
[data-testid="stSidebar"] h1,
[data-testid="stSidebar"] h2,
[data-testid="stSidebar"] h3,
[data-testid="stSidebar"] small {
    color: #E2E8F0;
}

[data-testid="stSidebar"] [data-baseweb="select"] {
    color: #0F172A;
}

[data-testid="stSidebar"] [data-baseweb="select"] p,
[data-testid="stSidebar"] [data-baseweb="input"] input {
    color: #0F172A;
}

[data-testid="stSidebar"] [role="radiogroup"] {
    gap: 8px;
}

[data-testid="stSidebar"] [role="radiogroup"] label {
    padding: 10px 12px;
    border-radius: 9px;
    transition: background 0.2s ease;
}

[data-testid="stSidebar"] [role="radiogroup"] label:hover {
    background: #1E293B;
}

[data-testid="stSidebar"] [role="radiogroup"] label:has(
    input:checked
) {
    background: #2563EB;
}

.brand {
    padding: 10px 0 22px 0;
}

.brand-icon {
    display: inline-flex;
    justify-content: center;
    align-items: center;
    background: #2563EB;
    width: 44px;
    height: 44px;
    border-radius: 12px;
    font-size: 24px;
    margin-bottom: 12px;
}

.brand-title {
    color: white;
    font-size: 23px;
    font-weight: 800;
    letter-spacing: -1px;
}

.brand-subtitle {
    color: #94A3B8;
    font-size: 10px;
    letter-spacing: 2px;
    margin-top: 5px;
}

.page-header {
    margin-bottom: 24px;
}

.page-eyebrow {
    color: #2563EB;
    font-size: 11px;
    font-weight: 700;
    letter-spacing: 2px;
    text-transform: uppercase;
    margin-bottom: 8px;
}

.page-title {
    color: #0F172A;
    font-size: 34px;
    font-weight: 800;
    letter-spacing: -1.3px;
    line-height: 1.2;
}

.page-description {
    color: #64748B;
    font-size: 14px;
    margin-top: 8px;
}

.kpi-card {
    background: #FFFFFF;
    border: 1px solid #E2E8F0;
    border-radius: 16px;
    padding: 20px;
    min-height: 150px;
    margin-bottom: 14px;
    box-shadow: 0 4px 18px rgba(15, 23, 42, 0.035);
    transition: transform 0.2s ease,
                box-shadow 0.2s ease;
}

.kpi-card:hover {
    transform: translateY(-3px);
    box-shadow: 0 8px 24px rgba(15, 23, 42, 0.08);
}

.kpi-icon {
    width: 40px;
    height: 40px;
    display: flex;
    align-items: center;
    justify-content: center;
    border-radius: 11px;
    font-size: 19px;
    margin-bottom: 12px;
}

.kpi-label {
    color: #64748B;
    font-size: 12px;
    font-weight: 600;
}

.kpi-value {
    color: #0F172A;
    font-size: clamp(20px, 2vw, 29px);
    font-weight: 800;
    letter-spacing: -0.8px;
    margin-top: 5px;
    overflow-wrap: anywhere;
}

.kpi-description {
    color: #94A3B8;
    font-size: 11px;
    margin-top: 6px;
}

.section-title {
    color: #0F172A;
    font-size: 19px;
    font-weight: 750;
    margin-top: 25px;
    margin-bottom: 4px;
}

.section-description {
    color: #64748B;
    font-size: 13px;
    margin-bottom: 16px;
}

.info-banner {
    background: #EFF6FF;
    border: 1px solid #DBEAFE;
    border-left: 4px solid #2563EB;
    border-radius: 10px;
    padding: 14px 18px;
    color: #1E40AF;
    font-size: 13px;
    margin-bottom: 20px;
}

[data-testid="stPlotlyChart"] {
    background: #FFFFFF;
    border: 1px solid #E2E8F0;
    border-radius: 16px;
    padding: 10px;
    margin-bottom: 10px;
    box-shadow: 0 4px 15px rgba(15, 23, 42, 0.025);
}

[data-testid="stDataFrame"] {
    border: 1px solid #E2E8F0;
    border-radius: 12px;
    overflow: hidden;
}

[data-testid="stMetric"] {
    background: white;
    border: 1px solid #E2E8F0;
    border-radius: 12px;
    padding: 18px;
}

[data-testid="stExpander"] {
    background: white;
    border: 1px solid #E2E8F0;
    border-radius: 12px;
}

.stButton > button,
.stDownloadButton > button {
    border-radius: 9px;
    font-weight: 600;
    transition: all 0.2s ease;
}

.stDownloadButton > button:hover {
    border-color: #2563EB;
    color: #2563EB;
}

.status-panel {
    background: white;
    border: 1px solid #E2E8F0;
    border-radius: 14px;
    padding: 20px;
    margin-bottom: 20px;
}

.status-dot {
    display: inline-block;
    width: 10px;
    height: 10px;
    background: #F59E0B;
    border-radius: 50%;
    margin-right: 8px;
}

.status-title {
    color: #0F172A;
    font-size: 15px;
    font-weight: 700;
}

.status-text {
    color: #64748B;
    font-size: 13px;
    margin-top: 8px;
}

.pipeline-step {
    background: white;
    border: 1px solid #E2E8F0;
    border-radius: 12px;
    padding: 18px 10px;
    text-align: center;
    min-height: 115px;
}

.pipeline-icon {
    font-size: 25px;
    margin-bottom: 8px;
}

.pipeline-title {
    color: #0F172A;
    font-size: 13px;
    font-weight: 700;
}

.pipeline-description {
    color: #64748B;
    font-size: 11px;
    margin-top: 5px;
}

.footer {
    color: #94A3B8;
    font-size: 11px;
    text-align: center;
    border-top: 1px solid #E2E8F0;
    padding-top: 20px;
    margin-top: 35px;
}

@media (max-width: 768px) {
    .block-container {
        padding-left: 1rem;
        padding-right: 1rem;
    }

    .page-title {
        font-size: 26px;
    }

    .kpi-value {
        font-size: 23px;
    }
}

footer {
    visibility: hidden;
}

</style>
""", unsafe_allow_html=True)


# ============================================================
# CHARGEMENT DES DONNÉES
# ============================================================

@st.cache_data(show_spinner="Chargement des données…")
def load(path, columns=None):
    return read(path, columns)


# ============================================================
# COMPOSANTS RÉUTILISABLES
# ============================================================

def money(value):
    return f"{float(value):,.2f} £"


def number(value):
    return f"{int(value):,}".replace(",", " ")


def compact_money(value):
    value = float(value)

    if abs(value) >= 1_000_000:
        return f"{value / 1_000_000:.2f} M£"

    if abs(value) >= 1_000:
        return f"{value / 1_000:.1f} K£"

    return f"{value:.2f} £"


def page_header(category, title, description):
    st.markdown(
        f"""
        <div class="page-header">
            <div class="page-eyebrow">
                {escape(category)}
            </div>
            <div class="page-title">
                {escape(title)}
            </div>
            <div class="page-description">
                {escape(description)}
            </div>
        </div>
        """,
        unsafe_allow_html=True
    )


def section(title, description=""):
    st.markdown(
        f"""
        <div class="section-title">
            {escape(title)}
        </div>
        <div class="section-description">
            {escape(description)}
        </div>
        """,
        unsafe_allow_html=True
    )


def banner(message):
    st.markdown(
        f"""
        <div class="info-banner">
            {escape(message)}
        </div>
        """,
        unsafe_allow_html=True
    )


def kpi_card(
    label,
    value,
    icon="📊",
    color=PRIMARY,
    description=""
):
    st.markdown(
        f"""
        <div class="kpi-card">
            <div class="kpi-icon"
                 style="background:{color}18;color:{color};">
                {escape(icon)}
            </div>
            <div class="kpi-label">
                {escape(str(label))}
            </div>
            <div class="kpi-value">
                {escape(str(value))}
            </div>
            <div class="kpi-description">
                {escape(str(description))}
            </div>
        </div>
        """,
        unsafe_allow_html=True
    )


def pipeline_step(icon, title, description):
    st.markdown(
        f"""
        <div class="pipeline-step">
            <div class="pipeline-icon">
                {escape(icon)}
            </div>
            <div class="pipeline-title">
                {escape(title)}
            </div>
            <div class="pipeline-description">
                {escape(description)}
            </div>
        </div>
        """,
        unsafe_allow_html=True
    )


def chart(fig, height=380):

    fig.update_layout(
        template="plotly_white",
        paper_bgcolor="#FFFFFF",
        plot_bgcolor="#FFFFFF",

        font=dict(
            family="Arial, sans-serif",
            size=12,
            color=MUTED
        ),

        title=dict(
            font=dict(
                size=16,
                color=NAVY
            ),
            x=0.03,
            xanchor="left"
        ),

        colorway=PALETTE,
        height=height,

        margin=dict(
            l=25,
            r=25,
            t=60,
            b=45
        ),

        hoverlabel=dict(
            bgcolor=NAVY,
            font_color="#FFFFFF",
            font_size=12
        ),

        legend=dict(
            orientation="h",
            y=-0.18,
            x=0
        )
    )

    fig.update_xaxes(
        showgrid=False,
        zeroline=False,
        automargin=True
    )

    fig.update_yaxes(
        gridcolor="#E8EDF4",
        zeroline=False,
        automargin=True
    )

    st.plotly_chart(
        fig,
        use_container_width=True,
        theme=None,
        config={
            "displaylogo": False,
            "responsive": True
        }
    )


def table(df, key, height=350):

    st.dataframe(
        df,
        use_container_width=True,
        hide_index=True,
        height=height
    )

    st.download_button(
        label="⬇ Exporter en CSV",
        data=df.to_csv(index=False).encode("utf-8"),
        file_name=f"{key}.csv",
        mime="text/csv",
        key=key
    )


def footer():
    st.markdown("""
        <div class="footer">
            RETAIL INTELLIGENCE · BIG DATA ANALYTICS
            <br>
            Apache Spark · Parquet · MLlib · Streamlit
        </div>
    """, unsafe_allow_html=True)


# ============================================================
# SIDEBAR ET NAVIGATION
# ============================================================

with st.sidebar:

    st.markdown("""
        <div class="brand">
            <div class="brand-icon">📊</div>
            <div class="brand-title">Retail Intelligence</div>
            <div class="brand-subtitle">
                BUSINESS ANALYTICS
            </div>
        </div>
    """, unsafe_allow_html=True)

    st.caption("ESPACE DE TRAVAIL")

    pages = {
        "📊  Vue générale": "Vue générale",
        "📈  Ventes & produits": "Ventes & produits",
        "👥  Segmentation clients": "Segmentation clients",
        "⚡  Temps réel": "Temps réel",
        "🗂️  Explorateur & pipeline": "Explorateur & pipeline"
    }

    navigation = st.radio(
        "Navigation",
        list(pages.keys()),
        label_visibility="collapsed"
    )

    page = pages[navigation]

    st.divider()

    st.caption("SOURCE DE DONNÉES")
    st.markdown("**Online Retail II**")
    st.caption("2009 – 2011 · GBP")


# ============================================================
# PAGES HISTORIQUES
# ============================================================

try:

    if page in ("Vue générale", "Ventes & produits"):

        sales = load(
            "data/processed/sales",
            COLS
        )

        returns = load(
            "data/processed/returns",
            COLS
        )

        with st.sidebar:

            st.divider()
            st.caption("FILTRES D'ANALYSE")

            min_date = pd.Timestamp("2009-12-01").date()
            max_date = pd.Timestamp("2011-12-09").date()

            dates = st.date_input(
                "Période",
                (min_date, max_date),
                min_value=min_date,
                max_value=max_date
            )

            countries = st.multiselect(
                "Marchés géographiques",
                sorted(sales.country.dropna().unique()),
                placeholder="Tous les pays"
            )

            products = st.multiselect(
                "Codes produits",
                sorted(sales.stock_code.dropna().unique()),
                placeholder="Tous les produits"
            )

        if len(dates) != 2:
            st.info("Sélectionnez les deux dates.")
            st.stop()

        s = filter_rows(
            sales,
            dates,
            countries,
            products
        )

        r = filter_rows(
            returns,
            dates,
            countries,
            products
        )

        m = metrics(s, r)

        if page == "Vue générale":

            page_header(
                "Executive overview",
                "Vue d'ensemble",
                "Pilotez la performance commerciale "
                "et explorez les principaux indicateurs."
            )

        else:

            page_header(
                "Sales intelligence",
                "Analyse des ventes",
                "Identifiez les marchés performants, "
                "les produits stratégiques et les retours."
            )

        banner(
            "Données historiques · Décembre 2011 incomplet "
            "· Devise GBP · Ventes anonymes incluses"
        )

        section(
            "Indicateurs clés de performance",
            "Résultats calculés sur le périmètre sélectionné."
        )

        kpis = [
            (
                "Ventes brutes",
                compact_money(m["gross"]),
                "💰",
                PRIMARY,
                "Montant total des ventes"
            ),
            (
                "CA net commercial",
                compact_money(m["net"]),
                "📈",
                SUCCESS,
                "Ventes après retours"
            ),
            (
                "Commandes",
                number(m["orders"]),
                "🛒",
                PURPLE,
                "Factures distinctes"
            ),
            (
                "Clients acheteurs",
                number(m["customers"]),
                "👥",
                SECONDARY,
                "Clients identifiés"
            ),
            (
                "Panier moyen",
                money(m["basket"]),
                "🛍️",
                WARNING,
                "Valeur moyenne par commande"
            ),
            (
                "Pays",
                number(m["countries"]),
                "🌍",
                PRIMARY,
                "Marchés avec ventes"
            )
        ]

        columns = st.columns(3)

        for i, item in enumerate(kpis):
            with columns[i % 3]:
                kpi_card(*item)

        if s.empty:
            st.info("Aucune vente sur ce périmètre.")
            st.stop()

        monthly = (
            aggregate(s, "year_month")
            .sort_values("year_month")
        )

        country = (
            aggregate(s, "country")
            .sort_values("ventes", ascending=False)
        )

        product = aggregate(
            s,
            "stock_code"
        ).merge(
            load("data/processed/products"),
            on="stock_code",
            how="left"
        )

        product["libelle"] = (
            product.catalog_description
            .fillna(product.stock_code)
            .astype(str)
            + " · "
            + product.stock_code.astype(str)
        )

        # ----------------------------------------------------
        # ÉVOLUTION TEMPORELLE
        # ----------------------------------------------------

        section(
            "Dynamique commerciale",
            "Évolution des ventes sur la période sélectionnée."
        )

        fig = px.area(
            monthly,
            x="year_month",
            y="ventes",
            title="Évolution mensuelle des ventes",
            color_discrete_sequence=[PRIMARY],
            labels={
                "year_month": "Mois",
                "ventes": "Ventes (GBP)"
            }
        )

        fig.update_traces(
            line=dict(
                color=PRIMARY,
                width=3
            ),
            fillcolor="rgba(37, 99, 235, 0.12)",
            hovertemplate=(
                "<b>%{x}</b><br>"
                "Ventes : %{y:,.2f} £"
                "<extra></extra>"
            )
        )

        chart(fig, height=400)

        # ----------------------------------------------------
        # TOP MARCHÉS ET PRODUITS
        # ----------------------------------------------------

        section(
            "Performance des marchés et produits",
            "Classement des principaux contributeurs aux ventes."
        )

        a, b = st.columns(2)

        with a:

            top_country = (
                country.head(10)
                .sort_values("ventes")
            )

            fig = px.bar(
                top_country,
                x="ventes",
                y="country",
                orientation="h",
                title="Top 10 marchés",
                color="ventes",
                color_continuous_scale=[
                    "#BFDBFE",
                    PRIMARY
                ],
                labels={
                    "country": "Pays",
                    "ventes": "Ventes (GBP)"
                }
            )

            fig.update_layout(
                coloraxis_showscale=False
            )

            fig.update_traces(
                hovertemplate=(
                    "<b>%{y}</b><br>"
                    "%{x:,.2f} £"
                    "<extra></extra>"
                )
            )

            chart(fig, height=420)

        with b:

            top_product = (
                product.nlargest(10, "ventes")
                .sort_values("ventes")
                .copy()
            )

            top_product["label_court"] = (
                top_product["libelle"].str.slice(0, 35)
            )

            fig = px.bar(
                top_product,
                x="ventes",
                y="label_court",
                orientation="h",
                title="Top 10 produits",
                color="ventes",
                color_continuous_scale=[
                    "#A7F3D0",
                    SUCCESS
                ],
                hover_name="libelle",
                labels={
                    "label_court": "Produit",
                    "ventes": "Ventes (GBP)"
                }
            )

            fig.update_layout(
                coloraxis_showscale=False
            )

            chart(fig, height=420)

        # ====================================================
        # PAGE VUE GÉNÉRALE
        # ====================================================

        if page == "Vue générale":

            section(
                "Répartition commerciale",
                "Distribution géographique et contribution "
                "des principaux marchés."
            )

            a, b = st.columns([1.4, 1])

            with a:

                fig = px.choropleth(
                    country,
                    locations="country",
                    locationmode="country names",
                    color="ventes",
                    hover_name="country",
                    title="Présence commerciale internationale",
                    color_continuous_scale="Blues",
                    labels={
                        "ventes": "Ventes (GBP)"
                    }
                )

                fig.update_geos(
                    showframe=False,
                    showcoastlines=True,
                    coastlinecolor="#CBD5E1",
                    showland=True,
                    landcolor="#F1F5F9",
                    projection_type="natural earth"
                )

                chart(fig, height=390)

            with b:

                top = country.head(5).copy()

                remaining = (
                    country["ventes"].sum()
                    - top["ventes"].sum()
                )

                if remaining > 0:

                    top = pd.concat(
                        [
                            top,
                            pd.DataFrame({
                                "country": ["Autres marchés"],
                                "ventes": [remaining]
                            })
                        ],
                        ignore_index=True
                    )

                fig = px.pie(
                    top,
                    names="country",
                    values="ventes",
                    hole=0.65,
                    title="Contribution aux ventes",
                    color_discrete_sequence=PALETTE
                )

                fig.update_traces(
                    textposition="inside",
                    textinfo="percent"
                )

                chart(fig, height=390)

            with st.expander(
                "📁 Tables décisionnelles Spark SQL"
            ):

                st.caption(
                    "Historique complet — "
                    "indépendant des filtres actifs."
                )

                names = [
                    "sales_summary",
                    "monthly_sales",
                    "country_sales",
                    "product_sales",
                    "top_products_by_country",
                    "top_customers"
                ]

                selected_table = st.selectbox(
                    "Table analytique",
                    names
                )

                table(
                    load(
                        "data/analytics/"
                        + selected_table
                    ),
                    "spark_" + selected_table
                )

        # ====================================================
        # PAGE VENTES ET PRODUITS
        # ====================================================

        else:

            section(
                "Analyse géographique",
                "Distribution des ventes par marché."
            )

            fig = px.choropleth(
                country,
                locations="country",
                locationmode="country names",
                color="ventes",
                title="Cartographie des ventes",
                color_continuous_scale="Blues",
                labels={
                    "ventes": "Ventes (GBP)"
                }
            )

            fig.update_geos(
                showframe=False,
                showland=True,
                landcolor="#F1F5F9",
                projection_type="natural earth"
            )

            chart(fig, height=480)

            # ------------------------------------------------
            # SAISONNALITÉ
            # ------------------------------------------------

            section(
                "Saisonnalité des ventes",
                "Comparaison des performances mensuelles "
                "entre les années disponibles."
            )

            heatmap_data = monthly.copy()

            heatmap_data["date"] = pd.to_datetime(
                heatmap_data["year_month"].astype(str),
                errors="coerce"
            )

            heatmap_data = heatmap_data.dropna(
                subset=["date"]
            )

            if not heatmap_data.empty:

                heatmap_data["annee"] = (
                    heatmap_data["date"].dt.year
                )

                heatmap_data["mois"] = (
                    heatmap_data["date"].dt.month
                )

                heatmap_data["ventes"] = (
                    heatmap_data["ventes"].astype(float)
                )

                pivot = heatmap_data.pivot_table(
                    index="annee",
                    columns="mois",
                    values="ventes",
                    aggfunc="sum"
                ).reindex(
                    columns=range(1, 13)
                )

                fig = px.imshow(
                    pivot,
                    x=[
                        "Jan", "Fév", "Mar", "Avr",
                        "Mai", "Juin", "Juil", "Août",
                        "Sept", "Oct", "Nov", "Déc"
                    ],
                    y=pivot.index.astype(str),
                    aspect="auto",
                    color_continuous_scale="Blues",
                    title="Heatmap mensuelle du chiffre d'affaires",
                    labels={
                        "x": "Mois",
                        "y": "Année",
                        "color": "GBP"
                    }
                )

                chart(fig, height=320)

            # ------------------------------------------------
            # QUANTITÉS ET RETOURS
            # ------------------------------------------------

            section(
                "Volumes et rentabilité commerciale",
                "Analyse des unités vendues et des retours."
            )

            a, b = st.columns(2)

            with a:

                units = (
                    product.nlargest(10, "quantite")
                    .sort_values("quantite")
                    .copy()
                )

                units["label_court"] = (
                    units["libelle"].str.slice(0, 35)
                )

                fig = px.bar(
                    units,
                    x="quantite",
                    y="label_court",
                    orientation="h",
                    title="Top produits par unités vendues",
                    color_discrete_sequence=[SECONDARY],
                    hover_name="libelle",
                    labels={
                        "quantite": "Unités",
                        "label_court": "Produit"
                    }
                )

                chart(fig, height=420)

            with b:

                comparison = pd.DataFrame({
                    "type": [
                        "Ventes brutes",
                        "Retours signés",
                        "CA net"
                    ],
                    "GBP": [
                        float(m["gross"]),
                        float(r.amount.sum()),
                        float(m["net"])
                    ]
                })

                fig = px.bar(
                    comparison,
                    x="type",
                    y="GBP",
                    color="type",
                    title="Ventes, retours et chiffre d'affaires net",
                    color_discrete_map={
                        "Ventes brutes": PRIMARY,
                        "Retours signés": DANGER,
                        "CA net": SUCCESS
                    },
                    labels={
                        "type": "",
                        "GBP": "Montant (GBP)"
                    }
                )

                fig.update_layout(
                    showlegend=False
                )

                chart(fig, height=420)

            section(
                "Catalogue analytique",
                "Consultez et exportez les performances "
                "détaillées des produits."
            )

            table(
                product.sort_values(
                    "ventes",
                    ascending=False
                ),
                "produits_filtres"
            )

            ranked = (
                s.groupby(
                    ["country", "stock_code"]
                )
                .agg(
                    quantite=("quantity", "sum"),
                    montant=("amount", "sum")
                )
                .reset_index()
                .sort_values(
                    [
                        "country",
                        "quantite",
                        "stock_code"
                    ],
                    ascending=[True, False, True]
                )
                .groupby("country")
                .head(5)
            )

            section(
                "Top 5 produits par pays",
                "Classement selon les quantités vendues."
            )

            table(
                ranked,
                "top_pays"
            )

    # ========================================================
    # PAGE SEGMENTATION CLIENTS
    # ========================================================

    elif page == "Segmentation clients":

        page_header(
            "Customer intelligence",
            "Segmentation clients",
            "Comprenez les comportements d'achat "
            "grâce au modèle RFM et à Spark MLlib."
        )

        clients = load(
            "machine_learning/resultats/segments_clients"
        )

        profiles = load(
            "machine_learning/resultats/profil_segments"
        )

        banner(
            "Segmentation historique RFM + K-means "
            "· Indépendante des filtres de ventes."
        )

        a, b, c = st.columns(3)

        with a:

            kpi_card(
                "Clients segmentés",
                number(len(clients)),
                "👥",
                PRIMARY,
                "Population du modèle"
            )

        with b:

            kpi_card(
                "Segments identifiés",
                number(clients.segment.nunique()),
                "🎯",
                PURPLE,
                "Clusters K-means"
            )

        with c:

            kpi_card(
                "Caractéristiques RFM",
                "3",
                "🧠",
                SUCCESS,
                "Recency · Frequency · Monetary"
            )

        segment_colors = {
            "Champions": "#10B981",
            "À risque": "#F59E0B",
            "A risque": "#F59E0B",
            "Nouveaux": "#2563EB",
            "Perdus": "#EF4444"
        }

        section(
            "Profil des segments",
            "Répartition des clients selon leur comportement."
        )

        segment_columns = st.columns(
            max(1, min(len(profiles), 4))
        )

        for i, (_, row) in enumerate(
            profiles.iterrows()
        ):

            name = str(row["nom_segment"])

            count = int(row["nb_clients"])

            percentage = (
                count / len(clients) * 100
                if len(clients)
                else 0
            )

            color = segment_colors.get(
                name,
                PRIMARY
            )

            with segment_columns[
                i % len(segment_columns)
            ]:

                kpi_card(
                    name,
                    number(count),
                    "👤",
                    color,
                    f"{percentage:.1f}% des clients"
                )

        a, b = st.columns(2)

        with a:

            fig = px.pie(
                profiles,
                names="nom_segment",
                values="nb_clients",
                hole=0.65,
                title="Répartition des segments",
                color="nom_segment",
                color_discrete_map=segment_colors
            )

            fig.update_traces(
                textposition="inside",
                textinfo="percent"
            )

            chart(fig, height=400)

        with b:

            profile_plot = profiles.assign(
                monetary_moy=profiles[
                    "monetary_moy"
                ].astype(float)
            )

            fig = px.bar(
                profile_plot,
                x="nom_segment",
                y="monetary_moy",
                color="nom_segment",
                title="Dépenses moyennes par segment",
                color_discrete_map=segment_colors,
                labels={
                    "nom_segment": "Segment",
                    "monetary_moy": "Montant moyen (GBP)"
                }
            )

            fig.update_layout(
                showlegend=False
            )

            chart(fig, height=400)

        # ----------------------------------------------------
        # CLUSTERING INTERACTIF
        # ----------------------------------------------------

        section(
            "Visualisation du clustering",
            "Explorez les trois dimensions du modèle RFM."
        )

        available_segments = sorted(
            clients.nom_segment.dropna().unique()
        )

        selected = st.multiselect(
            "Segments à afficher",
            available_segments,
            default=available_segments
        )

        view = clients[
            clients.nom_segment.isin(selected)
        ].copy()

        for column in [
            "recency",
            "frequency",
            "monetary"
        ]:

            view[column] = view[column].astype(float)

        if view.empty:

            st.info(
                "Sélectionnez au moins un segment."
            )

        else:

            fig = px.scatter_3d(
                view,
                x="recency",
                y="frequency",
                z="monetary",
                color="nom_segment",
                opacity=0.65,
                title="Clustering RFM — Vue 3D",
                color_discrete_map=segment_colors,
                labels={
                    "recency": "Récence (jours)",
                    "frequency": "Fréquence",
                    "monetary": "Montant (GBP)",
                    "nom_segment": "Segment"
                }
            )

            fig.update_traces(
                marker=dict(size=4)
            )

            fig.update_layout(
                scene=dict(
                    xaxis=dict(
                        backgroundcolor="#F8FAFC",
                        gridcolor="#E2E8F0"
                    ),
                    yaxis=dict(
                        backgroundcolor="#F8FAFC",
                        gridcolor="#E2E8F0"
                    ),
                    zaxis=dict(
                        backgroundcolor="#F8FAFC",
                        gridcolor="#E2E8F0"
                    )
                )
            )

            chart(fig, height=600)

            a, b = st.columns(2)

            with a:

                fig = px.box(
                    view,
                    x="nom_segment",
                    y="recency",
                    color="nom_segment",
                    title="Distribution de la récence",
                    color_discrete_map=segment_colors,
                    labels={
                        "nom_segment": "Segment",
                        "recency": "Jours"
                    }
                )

                fig.update_layout(
                    showlegend=False
                )

                chart(fig, height=360)

            with b:

                fig = px.box(
                    view,
                    x="nom_segment",
                    y="frequency",
                    color="nom_segment",
                    title="Distribution de la fréquence",
                    color_discrete_map=segment_colors,
                    labels={
                        "nom_segment": "Segment",
                        "frequency": "Fréquence"
                    }
                )

                fig.update_layout(
                    showlegend=False
                )

                chart(fig, height=360)

        # ----------------------------------------------------
        # RECOMMANDATIONS COMMERCIALES
        # ----------------------------------------------------

        section(
            "Pistes d'actions commerciales",
            "Recommandations générales à adapter "
            "aux profils RFM observés."
        )

        strategies = [
            (
                "Champions",
                "⭐",
                SUCCESS,
                "Fidélisation",
                "Proposer des avantages exclusifs "
                "et des programmes de fidélité."
            ),
            (
                "À risque",
                "⚠️",
                WARNING,
                "Réactivation",
                "Étudier des campagnes personnalisées "
                "pour encourager le retour."
            ),
            (
                "Nouveaux",
                "🌱",
                PRIMARY,
                "Engagement",
                "Accompagner les nouveaux clients "
                "vers un deuxième achat."
            ),
            (
                "Perdus",
                "🔄",
                DANGER,
                "Reconquête",
                "Évaluer des campagnes de reconquête "
                "et leur coût."
            )
        ]

        cols = st.columns(2)

        for i, strategy in enumerate(strategies):

            name, icon, color, title, desc = strategy

            with cols[i % 2]:

                kpi_card(
                    name,
                    title,
                    icon,
                    color,
                    desc
                )

        section(
            "Données de segmentation",
            "Résultats du pipeline Machine Learning."
        )

        tab1, tab2, tab3 = st.tabs([
            "Profils RFM",
            "Clients segmentés",
            "Méthodologie"
        ])

        with tab1:

            table(
                profiles,
                "profils_rfm"
            )

        with tab2:

            table(
                view,
                "clients_rfm"
            )

        with tab3:

            path = (
                ROOT
                / "machine_learning"
                / "README.md"
            )

            if path.exists():

                st.markdown(
                    path.read_text(
                        encoding="utf-8"
                    )
                )

            else:

                st.info(
                    "Documentation ML non disponible."
                )

    # ========================================================
    # PAGE TEMPS RÉEL
    # ========================================================

    elif page == "Temps réel":

        page_header(
            "Real-time analytics",
            "Monitoring en temps réel",
            "Suivi des transactions et des indicateurs "
            "issus de Spark Structured Streaming."
        )

        def read_stream():
            """Lit les lots terminés, un par ligne, sans cache Streamlit."""
            batches = []

            # _SUCCESS est écrit par Spark à la fin d'un lot.
            for marker in (
                ROOT / "data/streaming/output/batches"
            ).glob("batch_id=*/_SUCCESS"):

                try:
                    batch = pd.concat([
                        pd.read_parquet(path)
                        for path in marker.parent.glob("*.parquet")
                    ])
                except (OSError, ValueError):
                    # Lot en cours de réécriture : lu à la prochaine actualisation.
                    continue

                batch["lot"] = int(marker.parent.name.split("=")[1])
                batches.append(batch)

            if not batches:
                return None

            return pd.concat(batches).sort_values("lot")

        def status_panel(color, title, text):

            st.markdown(
                f"""
                <div class="status-panel">
                    <div class="status-title">
                        <span class="status-dot"
                              style="background:{color};"></span>
                        {escape(title)}
                    </div>
                    <div class="status-text">
                        {escape(text)}
                    </div>
                </div>
                """,
                unsafe_allow_html=True
            )

        # Seul ce fragment est relancé toutes les 5 secondes.
        @st.fragment(run_every="5s")
        def live_indicators():

            batches = read_stream()

            if batches is None:

                status_panel(
                    WARNING,
                    "En attente du flux Streaming",
                    "Aucun lot traité pour le moment. "
                    "Aucune donnée fictive n'est affichée."
                )

                revenue = orders = units = "—"

            else:

                # Spark enregistre l'heure en UTC, affichée ici en heure locale.
                last = (
                    batches.traite_le.max()
                    .tz_localize("UTC")
                    .to_pydatetime()
                    .astimezone()
                )

                age = (
                    pd.Timestamp.now(tz="UTC") - last
                ).total_seconds()

                start = batches.date_min.min()
                end = batches.date_max.max()

                # Un lot entièrement invalide n'a pas de période.
                if pd.isna(start) or pd.isna(end):
                    period = "période indisponible"
                else:
                    period = (
                        f"ventes du {start:%d/%m/%Y %H:%M} "
                        f"au {end:%d/%m/%Y %H:%M}"
                    )

                status_panel(
                    SUCCESS if age < 30 else WARNING,
                    "Flux actif" if age < 30 else "Flux en pause",
                    f"Dernier lot traité le {last:%d/%m/%Y à %H:%M:%S} · "
                    f"Lots traités : {number(len(batches))} · {period}"
                )

                revenue = money(batches.chiffre_affaires.sum())
                orders = number(batches.nb_transactions.sum())
                units = number(batches.quantites_vendues.sum())

            section(
                "Indicateurs du flux",
                "Cumul de tous les lots traités, actualisé toutes les 5 secondes."
            )

            a, b, c = st.columns(3)

            with a:

                kpi_card(
                    "CA du flux",
                    revenue,
                    "💰",
                    PRIMARY,
                    "Chiffre d'affaires en temps réel"
                )

            with b:

                kpi_card(
                    "Transactions",
                    orders,
                    "⚡",
                    SUCCESS,
                    "Transactions traitées"
                )

            with c:

                kpi_card(
                    "Unités vendues",
                    units,
                    "📦",
                    PURPLE,
                    "Quantités du flux"
                )

            if batches is None:
                return

            section(
                "Activité du flux",
                "Chiffre d'affaires de chaque lot traité par Spark."
            )

            fig = px.area(
                batches.assign(
                    ca=batches.chiffre_affaires.astype(float)
                ),
                x="lot",
                y="ca",
                markers=True,
                title="Chiffre d'affaires par lot",
                color_discrete_sequence=[PRIMARY],
                labels={
                    "lot": "Lot",
                    "ca": "Chiffre d'affaires (GBP)"
                }
            )

            fig.update_traces(
                line=dict(
                    color=PRIMARY,
                    width=3
                ),
                fillcolor="rgba(37, 99, 235, 0.12)",
                hovertemplate=(
                    "<b>Lot %{x}</b><br>"
                    "CA : %{y:,.2f} £"
                    "<extra></extra>"
                )
            )

            fig.update_xaxes(tickformat="d")

            chart(fig, height=360)

            section(
                "Qualité du flux",
                "Lignes reçues = vente + retour + autres + invalides."
            )

            quality = [
                ("Reçues", "lignes_recues"),
                ("Vente", "lignes_vente"),
                ("Retour", "lignes_retour"),
                ("Autres", "lignes_autres"),
                ("Invalides", "lignes_invalides")
            ]

            for col, (label, column) in zip(
                st.columns(len(quality)),
                quality
            ):

                col.metric(label, number(batches[column].sum()))

        live_indicators()

        section(
            "Architecture Streaming",
            "Pipeline du flux, du fichier JSON au dashboard."
        )

        steps = [
            ("📄", "JSON", "Source des événements"),
            ("⚡", "Spark", "Structured Streaming"),
            ("⚙️", "Agrégation", "Calcul des KPI"),
            ("💾", "Checkpoint", "Reprise du traitement"),
            ("📊", "Dashboard", "Visualisation")
        ]

        cols = st.columns(len(steps))

        for col, step in zip(cols, steps):

            with col:

                pipeline_step(*step)

        banner(
            "Les indicateurs Streaming sont conservés "
            "séparément des données historiques."
        )

    # ========================================================
    # PAGE EXPLORATEUR ET PIPELINE
    # ========================================================

    else:

        page_header(
            "Data engineering",
            "Explorateur de données",
            "Explorez les transactions nettoyées "
            "et l'architecture du pipeline Big Data."
        )

        section(
            "Architecture du projet",
            "Du dataset brut à la restitution décisionnelle."
        )

        steps = [
            ("📂", "Ingestion", "Online Retail II"),
            ("⚙️", "Spark ETL", "Nettoyage"),
            ("💾", "Parquet", "Stockage"),
            ("🧠", "Spark MLlib", "Segmentation"),
            ("📊", "Streamlit", "Visualisation")
        ]

        cols = st.columns(len(steps))

        for col, step in zip(cols, steps):

            with col:

                pipeline_step(*step)

        with st.expander(
            "📚 Qualité et dictionnaire des données"
        ):

            path = (
                ROOT
                / "data"
                / "processed"
                / "README.md"
            )

            if path.exists():

                st.markdown(
                    path.read_text(
                        encoding="utf-8"
                    )
                )

            else:

                st.info(
                    "Documentation non disponible."
                )

        section(
            "Exploration des transactions",
            "Recherche, consultation et export des données."
        )

        df = load(
            "data/processed/transactions_clean",
            COLS
        )

        total_rows = len(df)

        a, b = st.columns([3, 1])

        with a:

            query = st.text_input(
                "Rechercher une transaction",
                placeholder=(
                    "Facture, produit, description, pays…"
                )
            )

        with b:

            size = st.selectbox(
                "Lignes par page",
                [50, 100, 250, 500]
            )

        if query:

            mask = pd.Series(
                False,
                index=df.index
            )

            for column in [
                "invoice",
                "stock_code",
                "description",
                "country"
            ]:

                mask |= (
                    df[column]
                    .astype("string")
                    .str.contains(
                        query,
                        case=False,
                        regex=False,
                        na=False
                    )
                )

            df = df[mask]

        a, b, c = st.columns(3)

        with a:

            kpi_card(
                "Transactions nettoyées",
                number(total_rows),
                "🗂️",
                PRIMARY,
                "Dataset complet"
            )

        with b:

            kpi_card(
                "Résultats disponibles",
                number(len(df)),
                "🔎",
                SUCCESS,
                "Après recherche"
            )

        with c:

            kpi_card(
                "Colonnes",
                number(len(df.columns)),
                "📋",
                PURPLE,
                "Attributs chargés"
            )

        n = max(
            1,
            (len(df) + size - 1) // size
        )

        p = st.number_input(
            "Page",
            min_value=1,
            max_value=n,
            value=1,
            step=1
        )

        start = (int(p) - 1) * size
        end = min(start + size, len(df))

        if len(df):

            st.caption(
                f"Affichage des lignes "
                f"{number(start + 1)} à {number(end)} "
                f"sur {number(len(df))}"
            )

        else:

            st.caption("Aucun résultat.")

        table(
            df.iloc[start:end],
            "transactions_page",
            height=500
        )

        if st.checkbox(
            "Préparer l'export complet des résultats filtrés"
        ):

            st.download_button(
                label="⬇ Télécharger toutes les lignes",
                data=df.to_csv(
                    index=False
                ).encode("utf-8"),
                file_name="transactions_filtrees.csv",
                mime="text/csv"
            )

except (
    FileNotFoundError,
    ImportError,
    ValueError,
    KeyError,
    OSError
) as exc:

    st.error(
        f"Impossible de charger cette vue : {exc}"
    )

footer()
