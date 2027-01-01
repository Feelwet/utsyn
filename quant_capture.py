#!/usr/bin/env python3
"""Bounded, read-only public WebSocket capture + Quant Lab v1.0 forward proxy.
No signing, accounts, trade/order messages, credentials, continuous process or trading.
Store no wallet addresses; publish only aggregate research metrics, not raw feed files.
"""
import asyncio, argparse, csv, gzip, json, time, math, urllib.request
from datetime import datetime,timezone
from pathlib import Path
import websockets
from quant_research import run, VERSION

COINS=('BTC','ETH')
HL='wss://api.hyperliquid.xyz/ws'
BN='wss://fstream.binance.com/public/stream?streams=btcusdt@bookTicker/ethusdt@bookTicker'
BOOK_COLS=['local_timestamp']+[f'{side}[{k}].{field}' for side in ['asks','bids'] for k in range(5) for field in ['price','amount']]
TRADE_COLS=['local_timestamp','timestamp','side','price','amount']
REF_COLS=['local_timestamp','bid_price','ask_price']
async def capture(root,seconds):
    start=math.ceil(time.time())+2; end=start+seconds
    stamp=datetime.fromtimestamp(start,timezone.utc).strftime('%Y%m%dT%H%M%SZ')
    day=stamp[:8];done={}; last_book={coin:0 for coin in COINS}
    def record_book(coin,d,t):
        # Drop stale exchange snapshots, including late/replayed messages.
        if not start*1e6<=t<end*1e6 or not 0<=t-int(d.get('time',0))*1000<=2_000_000:return
        bids,asks=d['levels']
        if len(bids)<5 or len(asks)<5:return
        row=[t]
        for levels in [asks,bids]:
            for level in levels[:5]:row.extend([level['px'],level['sz']])
        writers[coin,'book'].writerow(row); counts[coin,'book']+=1; last_book[coin]=t
    def fetch_book(coin):
        req=urllib.request.Request('https://api.hyperliquid.xyz/info',data=json.dumps({'type':'l2Book','coin':coin}).encode(),headers={'Content-Type':'application/json'},method='POST')
        with urllib.request.urlopen(req,timeout=5) as response:return json.load(response)
    async def book_fallback(coin):
        # Read-only documented info request, only when streaming book ages.
        # Max one request per second per coin; respect any 429/403 without retry.
        while time.time()<end:
            mark=time.monotonic()
            if time.time()>=start and time.time_ns()//1000-last_book[coin]>1_000_000:
                try:
                    d=await asyncio.to_thread(fetch_book,coin); record_book(coin,d,time.time_ns()//1000)
                except urllib.error.HTTPError as exc:
                    if exc.code in (403,429):raise RuntimeError('Book info access restricted, stop') from exc
                except (OSError,ValueError):pass
            await asyncio.sleep(max(.1,1-(time.monotonic()-mark)))
    async def hl():
        seen=set()
        async with websockets.connect(HL,open_timeout=12,close_timeout=1) as ws:
            for coin in COINS:
                for typ in ['l2Book','trades']:
                    await ws.send(json.dumps({'method':'subscribe','subscription':{'type':typ,'coin':coin}}))
            while time.time()<end:
                try: raw=await asyncio.wait_for(ws.recv(),timeout=min(10,max(.1,end-time.time())))
                except asyncio.TimeoutError: continue
                t=time.time_ns()//1000
                if not start*1e6<=t<end*1e6:continue
                m=json.loads(raw); ch=m.get('channel'); d=m.get('data')
                if ch=='l2Book' and isinstance(d,dict) and d.get('coin') in COINS:
                    record_book(d['coin'],d,t)
                elif ch=='trades' and isinstance(d,list):
                    for a in d:
                        coin=a.get('coin'); ts=int(a.get('time',0))*1000
                        if coin not in COINS or ts<start*1e6 or ts>=end*1e6: continue
                        key=(coin,a.get('tid'),ts)
                        if key in seen:continue
                        seen.add(key)
                        side={'B':'buy','A':'sell'}.get(a.get('side'))
                        if not side:continue
                        writers[coin,'trade'].writerow([t,ts,side,a['px'],a['sz']]);counts[coin,'trade']+=1
        done['hl']=True
    async def bn():
        async with websockets.connect(BN,open_timeout=12,close_timeout=1) as ws:
            while time.time()<end:
                try:raw=await asyncio.wait_for(ws.recv(),timeout=min(10,max(.1,end-time.time())))
                except asyncio.TimeoutError:continue
                t=time.time_ns()//1000
                if not start*1e6<=t<end*1e6:continue
                o=json.loads(raw).get('data',{}); coin={'BTCUSDT':'BTC','ETHUSDT':'ETH'}.get(o.get('s'))
                if coin and 'b' in o and 'a' in o:
                    writers[coin,'ref'].writerow([t,o['b'],o['a']]);counts[coin,'ref']+=1
        done['bn']=True
    files=[];writers={};counts={}
    try:
        for coin in COINS:
            for kind,suffix,cols in [('book','hyperliquid-book_snapshot_5',BOOK_COLS),('trade','hyperliquid-trades',TRADE_COLS),('ref','binance-futures-quotes',REF_COLS)]:
                f=gzip.open(root/f'{stamp}-{coin}-{suffix}.gz','wt',newline='');files.append(f)
                writer=csv.writer(f);writer.writerow(cols);writers[coin,kind]=writer;counts[coin,kind]=0
        await asyncio.gather(hl(),bn(),*(book_fallback(c) for c in COINS))
    finally:
        for f in files:f.close()
    if set(done)!={'hl','bn'} or any(c==0 for c in counts.values()):
        raise RuntimeError('Incomplete feed: no result '+str(counts))
    metrics=[];coverage=[]
    for coin in COINS:
        rows,prov=run(root,day,coin,window=(start*1_000_000,end*1_000_000),prefix_override=f'{stamp}-{coin}')
        metrics+=rows;coverage.append(prov)
    if seconds>=315 and min(min(p['bookCoveragePct'],p['referenceCoveragePct']) for p in coverage)<95:
        raise RuntimeError('Insufficient fresh coverage; no result')
    return dict(schema=VERSION,runId=stamp,startUtc=datetime.fromtimestamp(start,timezone.utc).isoformat(),endUtc=datetime.fromtimestamp(end,timezone.utc).isoformat(),seconds=seconds,metrics=metrics,coverage=coverage,source='Public Hyperliquid l2Book/trades with stale-book REST info fallback and Binance futures bookTicker (local receive times)')
def main():
    p=argparse.ArgumentParser();p.add_argument('--seconds',type=int,default=900);p.add_argument('--root',type=Path,required=True);p.add_argument('--output',type=Path,required=True);a=p.parse_args()
    if not 12<=a.seconds<=1800:raise SystemExit('Duration must be 12–1800 seconds; < 315 seconds is connectivity-only.')
    a.root.mkdir(parents=True,exist_ok=True)
    result=asyncio.run(capture(a.root,a.seconds))
    if a.seconds<315:
        print('Connectivity only; no research results:',[(p['coin'],p['bookRows'],p['referenceRows'],p['tradeRows'],p['bookCoveragePct'],p['referenceCoveragePct']) for p in result['coverage']]);return
    a.output.write_text(json.dumps(result,indent=2,allow_nan=False))
    print('Result:',result['runId'],len(result['metrics']),'rows')
if __name__=='__main__':main()
