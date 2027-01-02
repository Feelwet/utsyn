"""Fetch only openly reusable official series, never licensed Baltic data."""
import csv, datetime, io, json, math, urllib.request, concurrent.futures, subprocess
from pathlib import Path
SERIES={'BRENT':'DCOILBRENTEU','HH':'DHHNGSP','USDNOK':'DEXNOUS','US10Y':'DGS10','NOKRATE':'NOKRATE','SEA_PPI':'PCU4831114831115','SALMON':'SALMON'}
def load_one(item):
    code,code2=item
    try:
        if code=='SALMON':
            url='https://data.ssb.no/api/v0/no/table/03024'
            with urllib.request.urlopen(url,timeout=20) as f: meta=json.load(f)
            weeks=[x for x in next(v for v in meta['variables'] if v['code']=='Tid')['values'] if x[:4]>='2024']
            query={'query':[{'code':'VareGrupper2','selection':{'filter':'item','values':['01']}},{'code':'ContentsCode','selection':{'filter':'item','values':['Kilopris']}},{'code':'Tid','selection':{'filter':'item','values':weeks}}],'response':{'format':'json-stat2'}}
            req=urllib.request.Request(url,data=json.dumps(query).encode(),headers={'Content-Type':'application/json'},method='POST')
            with urllib.request.urlopen(req,timeout=20) as f: result=json.load(f)
            assert result['id']==['VareGrupper2','ContentsCode','Tid'] and result['size'][:2]==[1,1]
            points=[]
            for week,i in result['dimension']['Tid']['category']['index'].items():
                if result['value'][i] is not None:
                    dt=datetime.date.fromisocalendar(int(week[:4]),int(week[-2:]),7)
                    points.append([dt.isoformat(),float(result['value'][i])])
            assert len(points)>20
            return code,{'points':sorted(points),'checkedAt':datetime.datetime.now(datetime.timezone.utc).isoformat()}
        if code=='NOKRATE':
            url='https://data.norges-bank.no/api/data/IR/B.KPRA.SD.R?format=csv&startPeriod=2024-01-01&locale=en'
            delim=';'; date_key='TIME_PERIOD'; value_key='OBS_VALUE'
        else:
            url='https://fred.stlouisfed.org/graph/fredgraph.csv?id='+code2+'&cosd=2024-01-01'
            delim=',';date_key='observation_date';value_key=code2
        if code=='NOKRATE':
            with urllib.request.urlopen(url,timeout=22) as f: raw=f.read(2000001)
        else:
            raw=subprocess.run(['curl','-fsSL','--max-time','22',url],capture_output=True,check=True,timeout=25).stdout
        if len(raw)>2000000: raise ValueError('oversize')
        points={}
        for row in csv.DictReader(io.StringIO(raw.decode('utf-8-sig')),delimiter=delim):
            try:
                date=datetime.date.fromisoformat(row[date_key]); v=float(row[value_key])
                if date<=datetime.date.today() and math.isfinite(v):points[date.isoformat()]=v
            except (ValueError,KeyError,TypeError):continue
        if len(points)<20:raise ValueError('insufficient observations')
        return code, {'points':sorted(points.items()),'checkedAt':datetime.datetime.now(datetime.timezone.utc).isoformat()}
    except Exception as ex:
        print('Market driver unavailable:',code,type(ex).__name__)
        return code,{'points':[],'error':'Kunne ikke hente verifiserte data'}
def build(path):
    with concurrent.futures.ThreadPoolExecutor(max_workers=5) as pool:
        data=dict(pool.map(load_one,SERIES.items()))
    seed=json.loads(Path('drivers-seed.json').read_text())
    for k,s in seed.items():
        if not data.get(k,{}).get('points') or data[k]['points'][-1][0]<s['points'][-1][0]:
            data[k]={**s,'fallback':True}
    Path(path).write_text(json.dumps(data,separators=(',',':')),encoding='utf-8')
if __name__=='__main__':build('drivers-series.json')
