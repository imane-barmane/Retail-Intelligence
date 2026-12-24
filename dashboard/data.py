"""Historical analytics, independent of Spark and Streamlit."""
from pathlib import Path
import pandas as pd
ROOT = Path(__file__).resolve().parents[1]
COLS = ['invoice','stock_code','description','quantity','customer_id','country','amount','transaction_date','year_month']

def read(relative, columns=None):
    return pd.read_parquet(ROOT / relative, columns=columns, engine='pyarrow')

def filter_rows(df, dates, countries=(), products=()):
    d = pd.to_datetime(df.transaction_date)
    mask = d.between(pd.Timestamp(dates[0]), pd.Timestamp(dates[1]))
    if countries: mask &= df.country.isin(countries)
    if products: mask &= df.stock_code.isin(products)
    return df.loc[mask]

def metrics(sales, returns):
    gross = sales.amount.sum()
    orders = sales.invoice.nunique()
    return dict(gross=gross, net=gross+returns.amount.sum(), orders=orders,
                customers=sales.customer_id.nunique(), basket=gross/orders if orders else 0,
                countries=sales.country.nunique())

def aggregate(df, key):
    result = df.groupby(key, dropna=False).agg(ventes=('amount','sum'), quantite=('quantity','sum'), commandes=('invoice','nunique')).reset_index()
    result['ventes'] = result.ventes.astype(float)
    return result
