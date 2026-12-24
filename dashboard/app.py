from pathlib import Path
import json
import pandas as pd
import plotly.express as px
import streamlit as st
from data import ROOT, COLS, read, filter_rows, metrics, aggregate

st.set_page_config(page_title='Retail Intelligence', page_icon='📊', layout='wide')
st.markdown('''<style>
.block-container{padding-top:2rem;max-width:1500px} [data-testid="stMetric"]{background:#fff;border:1px solid #dce5ed;border-radius:12px;padding:16px;box-shadow:0 3px 12px #16324a08} [data-testid="stSidebar"]{background:#edf4f8} h1,h2,h3{letter-spacing:-.025em} </style>''', unsafe_allow_html=True)
@st.cache_data(show_spinner='Chargement des données…')
def load(path, columns=None):
    return read(path, columns)

def chart(fig):
    fig.update_layout(template='plotly_white', margin=dict(l=15,r=15,t=35,b=15), colorway=['#087f8c','#5279b5','#e5a34b','#8293a5'])
    st.plotly_chart(fig, use_container_width=True)

def table(df, key):
    st.dataframe(df, use_container_width=True, hide_index=True)
    st.download_button('Exporter CSV', df.to_csv(index=False).encode('utf-8'), key+'.csv', 'text/csv', key=key)

def money(v): return f'{v:,.2f} £'

st.sidebar.title('Retail Intelligence')
st.sidebar.caption('BIG DATA / BUSINESS ANALYTICS')
page=st.sidebar.radio('Navigation', ['Vue générale','Ventes & produits','Segmentation clients','Temps réel','Explorateur & pipeline'])
st.sidebar.caption('Online Retail II · 2009–2011 · GBP')
st.title(page)
try:
    if page in ('Vue générale','Ventes & produits'):
        sales=load('data/processed/sales', COLS)
        returns=load('data/processed/returns', COLS)
        dates=st.sidebar.date_input('Période', (pd.Timestamp('2009-12-01').date(),pd.Timestamp('2011-12-09').date()), min_value=pd.Timestamp('2009-12-01').date(), max_value=pd.Timestamp('2011-12-09').date())
        countries=st.sidebar.multiselect('Pays', sorted(sales.country.dropna().unique()))
        products=st.sidebar.multiselect('Codes produits', sorted(sales.stock_code.dropna().unique()))
        if len(dates)!=2: st.info('Sélectionnez les deux dates.'); st.stop()
        s=filter_rows(sales,dates,countries,products); r=filter_rows(returns,dates,countries,products)
        st.caption('Historique uniquement · Décembre 2011 incomplet · Ventes anonymes incluses')
        m=metrics(s,r)
        for col,(label,val) in zip(st.columns(3), [('Ventes brutes',money(m['gross'])),('CA net commercial',money(m['net'])),('Commandes',f"{m['orders']:,}")]): col.metric(label,val)
        for col,(label,val) in zip(st.columns(3), [('Clients acheteurs',f"{m['customers']:,}"),('Panier moyen',money(m['basket'])),('Pays',m['countries'])]): col.metric(label,val)
        if s.empty: st.info('Aucune vente sur ce périmètre.'); st.stop()
        monthly=aggregate(s,'year_month').sort_values('year_month')
        chart(px.line(monthly,x='year_month',y='ventes',markers=True,title='Évolution mensuelle des ventes (GBP)'))
        a,b=st.columns(2)
        country=aggregate(s,'country').sort_values('ventes',ascending=False)
        product=aggregate(s,'stock_code').merge(load('data/processed/products'),on='stock_code',how='left')
        product['libelle']=product.catalog_description.fillna(product.stock_code)+' · '+product.stock_code
        with a: chart(px.bar(country.head(10).sort_values('ventes'),x='ventes',y='country',orientation='h',title='Top 10 marchés'))
        with b: chart(px.bar(product.nlargest(10,'ventes').sort_values('ventes'),x='ventes',y='libelle',orientation='h',title='Top 10 produits par ventes'))
        if page=='Ventes & produits':
            chart(px.choropleth(country,locations='country',locationmode='country names',color='ventes',title='Ventes par pays (GBP)'))
            chart(px.bar(product.nlargest(10,'quantite').sort_values('quantite'),x='quantite',y='libelle',orientation='h',title='Top produits par unités'))
            chart(px.bar(pd.DataFrame({'type':['Ventes','Retours signés','Net'],'GBP':[float(m['gross']),float(r.amount.sum()),float(m['net'])]}),x='type',y='GBP'))
            table(product.sort_values('ventes',ascending=False),'produits_filtres')
            ranked=s.groupby(['country','stock_code']).agg(quantite=('quantity','sum'),montant=('amount','sum')).reset_index().sort_values(['country','quantite','stock_code'],ascending=[True,False,True]).groupby('country').head(5)
            st.subheader('Top 5 produits par pays'); table(ranked,'top_pays')
        else:
            with st.expander('Exports Spark SQL de référence (historique complet, non filtré)'):
                for name in ['sales_summary','monthly_sales','country_sales','product_sales','top_products_by_country','top_customers']:
                    st.write(name); st.dataframe(load('data/analytics/'+name),hide_index=True)
    elif page=='Segmentation clients':
        clients=load('machine_learning/resultats/segments_clients'); profiles=load('machine_learning/resultats/profil_segments')
        st.caption('RFM + K-means · segmentation historique, indépendante des filtres de ventes')
        st.metric('Clients segmentés',len(clients)); st.metric('Segments',clients.segment.nunique())
        a,b=st.columns(2)
        with a: chart(px.pie(profiles,names='nom_segment',values='nb_clients',hole=.55,title='Répartition des clients'))
        with b: chart(px.bar(profiles.assign(monetary_moy=profiles.monetary_moy.astype(float)),x='nom_segment',y='monetary_moy',title='Dépenses moyennes (GBP)'))
        selected=st.multiselect('Segments',sorted(clients.nom_segment.unique()),default=sorted(clients.nom_segment.unique()))
        view=clients[clients.nom_segment.isin(selected)].copy()
        for c in ['recency','frequency','monetary']: view[c]=view[c].astype(float)
        chart(px.scatter_3d(view,x='recency',y='frequency',z='monetary',color='nom_segment',opacity=.65,title='Clustering RFM'))
        table(profiles,'profils_rfm'); table(view,'clients_rfm')
        with st.expander('Évaluation et méthodologie du modèle'): st.markdown((ROOT/'machine_learning/README.md').read_text(encoding='utf-8'))
    elif page=='Temps réel':
        st.info('En attente de l’intégration du module Structured Streaming. Aucun flux fictif affiché.')
        for col,label in zip(st.columns(3),['CA du flux','Transactions','Unités vendues']): col.metric(label,'—')
        st.markdown('**Architecture prévue :** JSON → Spark Structured Streaming → agrégats + checkpoint → dashboard.')
        st.caption('Les résultats du flux resteront séparés de l’historique. Le contrat de sortie doit être validé avec la responsable Streaming.')
    else:
        st.markdown('**Pipeline :** ingestion → nettoyage Spark → Parquet → Spark SQL / RFM → Streamlit.')
        with st.expander('Qualité et dictionnaire des données'): st.markdown((ROOT/'data/processed/README.md').read_text(encoding='utf-8'))
        df=load('data/processed/transactions_clean',COLS)
        query=st.text_input('Recherche par facture, produit ou pays')
        if query:
            mask=pd.Series(False,index=df.index)
            for c in ['invoice','stock_code','description','country']: mask |= df[c].astype('string').str.contains(query,case=False,regex=False,na=False)
            df=df[mask]
        st.metric('Lignes disponibles',len(df)); size=st.selectbox('Lignes par page',[50,100,250]); n=max(1,(len(df)+size-1)//size)
        p=st.number_input('Page',1,n,1); table(df.iloc[(p-1)*size:p*size],'transactions_page')
        if st.checkbox('Préparer export complet des résultats filtrés'): st.download_button('Télécharger toutes les lignes filtrées',df.to_csv(index=False).encode('utf-8'),'transactions_filtrees.csv','text/csv')
except (FileNotFoundError, ImportError, ValueError, KeyError, OSError) as exc:
    st.error(f'Impossible de charger cette vue : {exc}')
