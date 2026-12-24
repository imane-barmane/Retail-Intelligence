from decimal import Decimal
import pandas as pd
from data import filter_rows, metrics, aggregate

def fixture():
    return pd.DataFrame({'invoice':['A','A','B'],'customer_id':['1','1',None],'country':['UK','UK','FR'],'stock_code':['X','Y','X'],'transaction_date':['2011-01-01']*3,'amount':[Decimal('10'),Decimal('20'),Decimal('5')],'quantity':[1,2,1]})

def test_metrics():
    s=fixture(); r=s.iloc[:1].copy(); r['amount']=[Decimal('-2')]
    m=metrics(s,r); assert m['gross']==35 and m['net']==33 and m['orders']==2 and m['customers']==1

def test_filter():
    s=filter_rows(fixture(),('2011-01-01','2011-01-01'),['UK'],['X']); assert len(s)==1

def test_empty():
    s=fixture().iloc[:0]; assert metrics(s,s)['basket']==0

def test_aggregate():
    assert aggregate(fixture(),'country').ventes.sum()==35
