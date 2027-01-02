#!/usr/bin/env python3
"""Build a read-only GitHub Pages snapshot from Utsyn's already-public site."""
import concurrent.futures
import datetime
import json
import re
import shutil
import urllib.parse
import urllib.request
from pathlib import Path
from drivers_data import build as build_drivers

BASE = "https://utsyn-nyheter-kf.chummypepper32.chatgpt.site"
OUT = Path("public")
DATA = OUT / "data"
HISTORY = DATA / "history"
ENDPOINTS = ("articles", "sources", "stock-picks", "stock-learning", "stock-market",
             "stock-targets", "paper-fund", "watchlist", "x-mentions")

def read(url):
    request = urllib.request.Request(BASE + url, headers={"User-Agent": "Utsyn-Public-Pages/1.0"})
    with urllib.request.urlopen(request, timeout=45) as response:
        if not response.geturl().startswith(BASE + "/"):
            raise RuntimeError("Unexpected origin")
        result = response.read(10_000_001)
        if len(result) > 10_000_000:
            raise RuntimeError("Snapshot exceeds bound")
        return result

def write_json(path, data):
    path.write_text(json.dumps(data, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")

def get_json(path):
    obj = json.loads(read(path))
    if isinstance(obj, dict) and obj.get("storageError"):
        raise RuntimeError("Source storage unavailable: " + path)
    if not isinstance(obj, (list, dict)):
        raise RuntimeError("Invalid JSON: " + path)
    return obj

def slug(key):
    return re.sub(r"[^A-Za-z0-9_.-]", "_", key)

def history(key):
    obj = get_json("/api/stock-history?key=" + urllib.parse.quote(key, safe=""))
    write_json(HISTORY / (slug(key) + ".json"), obj)

def main():
    HISTORY.mkdir(parents=True, exist_ok=True)
    html = read("/").decode("utf-8")
    if "Utsyn Nyheter" not in html or "<body>" not in html:
        raise RuntimeError("Unexpected frontend")
    # Only download documented public read endpoints. No owner API, auth or credentials.
    with concurrent.futures.ThreadPoolExecutor(max_workers=5) as pool:
        objects = dict(zip(ENDPOINTS, pool.map(lambda key: get_json("/api/" + key), ENDPOINTS)))
    for key, obj in objects.items():
        write_json(DATA / (key + ".json"), obj)
        html = html.replace("fetch('/api/" + key + "'", "fetch('./data/" + key + ".json'")
    keys = list(objects["stock-market"]["records"])
    if not keys or not objects["articles"]["articles"]:
        raise RuntimeError("Empty snapshot")
    if len({slug(k) for k in keys}) != len(keys):
        raise RuntimeError("Ticker slug collision")
    with concurrent.futures.ThreadPoolExecutor(max_workers=5) as pool:
        list(pool.map(history, keys))
    html = html.replace("fetch('/api/stock-history?key='+encodeURIComponent(key)",
                        "fetch('./data/history/'+key.replace(/[^A-Za-z0-9_.-]/g,'_')+'.json'")
    if re.search(r"fetch\(['\"]/api/", html):
        raise RuntimeError("Unmapped frontend API path")
    stamp = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    note = ('<aside style="padding:5px 12px;text-align:center;font-size:12px;color:var(--muted,#9ca3af);'
            'border-bottom:1px solid var(--line,#27303d)">GitHub Pages · Lesekopi oppdatert ' +
            stamp + ' · <a style="color:inherit" href="' + BASE +
            '">Original / reserve</a></aside>')
    note = note.replace('</aside>', ' · <a style="font-weight:bold;color:#69b5ff" href="./intraday/">Intraday Lab</a> · <a style="font-weight:bold;color:#69b5ff" href="./hedge/">Hedge Lab</a> · <a style="font-weight:bold;color:#69b5ff" href="./quant/">Quant Lab</a></aside>')
    html = html.replace("<body>", "<body>" + note, 1)
    lab = OUT / 'intraday'
    lab.mkdir(exist_ok=True)
    shutil.copyfile('intraday.html', lab / 'index.html')
    hedge = OUT / 'hedge'
    hedge.mkdir(exist_ok=True)
    shutil.copyfile('hedge.html', hedge / 'index.html')
    if Path('intraday-summary.json').is_file():
        shutil.copyfile('intraday-summary.json', lab / 'summary.json')
    quant = OUT / 'quant'
    quant.mkdir(exist_ok=True)
    shutil.copyfile('quant.html', quant / 'index.html')
    shutil.copyfile('quant-summary.json', quant / 'summary.json')
    shutil.copyfile('quant-forward.json', quant / 'forward.json')
    drivers = OUT / 'drivers'
    drivers.mkdir(exist_ok=True)
    for src, dst in [('drivers.html','index.html'),('drivers.css','drivers.css'),('drivers.js','drivers.js'),('drivers-catalog.json','catalog.json')]:
        shutil.copyfile(src, drivers / dst)
    build_drivers(drivers / 'series.json')
    shutil.copyfile('drivers-link.js', OUT / 'drivers-link.js')
    html = html.replace('</head>', '<script defer src="./drivers-link.js"></script></head>', 1)
    (OUT / "index.html").write_text(html, encoding="utf-8")
    (OUT / ".nojekyll").touch()
    (OUT / "robots.txt").write_text("User-agent: *\nDisallow: /\n", encoding="utf-8")
    print("Built", len(objects["articles"]["articles"]), "articles and", len(keys), "ticker snapshots.")

if __name__ == "__main__":
    main()
