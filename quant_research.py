#!/usr/bin/env python3
"""Utsyn Quant Lab v1.0: offline research only, no order endpoints.
Download Tardis free first-of-month files separately; never redistribute raw.
Fixed v1 pilot rules: 1s observation grid, 15s decision grid, 1s latency,
12s decision-to-exit, 5s passive order TTL, no UTC hourly funding crossing.
Separate $1000 synthetic capital / coin / strategy, $50 entry notional, no compounding.
"""
import argparse, hashlib, json
from pathlib import Path
import pandas as pd
import numpy as np
VERSION='quant-proxy-1.0'

def read(path, cols):
    x=pd.read_csv(path,compression='gzip',usecols=cols)
    return x.sort_values('local_timestamp',kind='stable').reset_index(drop=True)
def align(df, grid, cols):
    ts=df.local_timestamp.to_numpy(dtype=np.int64)
    idx=np.searchsorted(ts,grid,side='right')-1
    safe=np.maximum(idx,0)
    fresh=(idx>=0)&(grid-ts[safe]<=2_000_000)
    out={k:df[k].to_numpy(dtype=float)[safe] for k in cols}
    for a in out.values(): a[~fresh]=np.nan
    return out,fresh
def stats(pnls, gross, notionals, unresolved, candidates, eligible, rejected):
    p=np.array(pnls,float); g=np.array(gross,float); n=np.array(notionals,float); eq=np.r_[1000,1000+np.cumsum(p)]
    pf=(p[p>0].sum()/(-p[p<0].sum())) if np.any(p<0) else None
    total=n.sum()
    return dict(trades=len(p),signals=candidates,eligible=eligible,unresolved=unresolved,rejected=rejected,
      returnPct=round(float(p.sum()/10),6),netUsd=round(float(p.sum()),6),
      grossUsd=round(float(g.sum()),6),turnoverUsd=round(float(total),4),
      winPct=round(float((p>0).mean()*100),4) if len(p) else None,
      profitFactor=round(float(pf),5) if pf is not None else None,
      realizedDDPct=round(float(((1-eq/np.maximum.accumulate(eq)).max())*100),5),
      netEdgeBps=round(float(p.sum()/total*10000),6) if total else None,
      extra2bpsReturnPct=round(float((p.sum()-total*.0002)/10),6))
def run(root,day,coin,window=None,prefix_override=None):
    prefix=prefix_override or f'{day}-{coin}'
    bfile=root/f'{prefix}-hyperliquid-book_snapshot_5.gz'
    rfile=root/f'{prefix}-binance-futures-quotes.gz'
    tfile=root/f'{prefix}-hyperliquid-trades.gz'
    bcols=[f'{side}[{k}].{field}' for side in ['asks','bids'] for k in range(5) for field in ['price','amount']]
    b=read(bfile,['local_timestamp']+bcols)
    r=read(rfile,['local_timestamp','bid_price','ask_price'])
    tr=read(tfile,['local_timestamp','timestamp','side','price','amount'])
    start=int(pd.Timestamp(day,tz='UTC').timestamp()*1e6)
    if window is None: end=start+86_400_000_000
    else: start,end=window
    grid=np.arange(start,end,1_000_000,dtype=np.int64)
    book,fresh=align(b,grid,bcols); ref,rfresh=align(r,grid,['bid_price','ask_price'])
    bid,ask=book['bids[0].price'],book['asks[0].price']
    ba,aa=book['bids[0].amount'],book['asks[0].amount']
    bsum=sum(book[f'bids[{k}].amount'] for k in range(5)); asum=sum(book[f'asks[{k}].amount'] for k in range(5))
    with np.errstate(divide='ignore',invalid='ignore'):
      imbalance=(bsum-asum)/(bsum+asum)
      mid=(bid+ask)/2; rm=(ref['bid_price']+ref['ask_price'])/2
      basis=(rm/mid-1)*10000
    # Only preceding 300 grid observations, no future timestamps or simultaneous basis in the mean.
    anchor=pd.Series(basis).shift(1).rolling(300,min_periods=240).mean().to_numpy()
    disloc=basis-anchor
    good=fresh&(bid>0)&(ask>=bid)&(ba>0)&(aa>0)
    rg=rfresh&(ref['bid_price']>0)&(ref['ask_price']>=ref['bid_price'])
    tt=tr.local_timestamp.to_numpy(dtype=np.int64); et=tr.timestamp.to_numpy(dtype=np.int64)
    tp=tr.price.to_numpy(float); tq=tr.amount.to_numpy(float); sd=tr.side.to_numpy()
    out=[]
    for strategy,signal,threshold,maker in [('A',imbalance,.5,False),('B',disloc,3.,False),('C',imbalance,.3,True)]:
      pnl=[];gross=[]; notionals=[]; unresolved=signals=eligible=rejected=0
      for i in range(300,len(grid)-12,15):
        if (grid[i]//1_000_000)%3600+12>=3600: continue
        if not good[i] or not np.isfinite(signal[i]) or (strategy=='B' and not rg[i]): continue
        eligible+=1
        if abs(signal[i])<threshold: continue
        side=1 if signal[i]>0 else -1; signals+=1
        e=i+1; x=i+12
        if not good[e]: rejected+=1;continue
        if maker:
          entry=bid[i] if side==1 else ask[i]
          # A true post-only order would be rejected if immediately marketable.
          if (side==1 and entry>=ask[e]) or (side==-1 and entry<=bid[e]): rejected+=1;continue
          qty=50/entry
          lo=np.searchsorted(tt,grid[e],side='right'); hi=np.searchsorted(tt,grid[i+6],side='right')
          # Trade-through (not touch), correct aggressor, sufficient observed trade,
          # and exchange timestamp after model arrival. Still not a queue guarantee.
          eligible_trade=(et[lo:hi]>grid[e])&(tq[lo:hi]>=qty)
          cross=((tp[lo:hi]<entry)&(sd[lo:hi]=='sell')) if side==1 else ((tp[lo:hi]>entry)&(sd[lo:hi]=='buy'))
          if not np.any(eligible_trade&cross): rejected+=1;continue
          feein=.00015
        else:
          entry=ask[e] if side==1 else bid[e];qty=50/entry
          if (aa[e] if side==1 else ba[e])<qty: rejected+=1;continue
          feein=.00045
        if not good[x] or (ba[x] if side==1 else aa[x])<qty:
          unresolved+=1;continue
        exit=bid[x] if side==1 else ask[x]
        pp=side*qty*(exit-entry); turnover=qty*(entry+exit)
        net=pp-feein*qty*entry-.00045*qty*exit
        gross.append(pp);pnl.append(net);notionals.append(turnover)
      out.append(dict(day=day,coin=coin,strategy=strategy,**stats(pnl,gross,notionals,unresolved,signals,eligible,rejected)))
    provenance=[{'file':p.name,'sha256':hashlib.sha256(p.read_bytes()).hexdigest()} for p in [bfile,rfile,tfile]]
    return out,dict(day=day,coin=coin,bookRows=len(b),referenceRows=len(r),tradeRows=len(tr),bookCoveragePct=round(float(good.mean()*100),3),referenceCoveragePct=round(float(rg.mean()*100),3),files=provenance)
def main():
    ap=argparse.ArgumentParser();ap.add_argument('--root',type=Path,required=True);ap.add_argument('--days',nargs='+',required=True);ap.add_argument('--output',type=Path,required=True)
    a=ap.parse_args(); rows=[];prov=[]
    for d in a.days:
      for coin in ['BTC','ETH']:
        m,p=run(a.root,d,coin);rows+=m;prov.append(p)
    obj=dict(schema=VERSION,source='Tardis.dev free first-day samples',days=a.days,metrics=rows,coverage=prov)
    a.output.write_text(json.dumps(obj,indent=2,allow_nan=False))
    print(json.dumps(rows,indent=2,allow_nan=False))
if __name__=='__main__': main()
