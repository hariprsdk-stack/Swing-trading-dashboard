#!/usr/bin/env python3
"""Monthly candles (open/high/low/close) for the Nifty 500 from Yahoo Finance -> monthly.json.
Used by the "HA Monthly" tab to build Heikin-Ashi monthly candles exactly. Runs after fetch_data.py."""
import json, sys, time, datetime, urllib.request, urllib.parse, urllib.error, concurrent.futures as cf
import fetch_data as F

def get(sym):
    q = urllib.parse.quote(sym + '.NS', safe='')
    for attempt in range(4):
        url = f"https://query{1 + attempt % 2}.finance.yahoo.com/v8/finance/chart/{q}?range=2y&interval=1mo"
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=F.UA), timeout=25) as r:
                res = json.load(r)['chart']['result'][0]
            q0 = res['indicators']['quote'][0]
            out = {}
            for i, ts in enumerate(res.get('timestamp') or []):
                try: o, h, l, c = (q0[k][i] for k in ('open', 'high', 'low', 'close'))
                except Exception: continue
                if None in (o, h, l, c): continue
                ym = datetime.datetime.utcfromtimestamp(ts).strftime('%Y-%m')
                out[ym] = [ym, round(o, 2), round(h, 2), round(l, 2), round(c, 2)]
            return [out[k] for k in sorted(out)] if len(out) >= 6 else None
        except urllib.error.HTTPError as e:
            if e.code == 404: return None
            time.sleep(4 * (attempt + 1))
        except Exception:
            time.sleep(2 * (attempt + 1))
    return None

def main():
    rows = F.load_n500()
    if not rows: sys.exit('No Nifty 500 list, cannot build monthly.json')
    res = {}
    with cf.ThreadPoolExecutor(6) as ex:
        futs = {ex.submit(get, r['sym']): r['sym'] for r in rows}
        for f in cf.as_completed(futs):
            v = f.result()
            if v: res[futs[f]] = v
    print(f'monthly candles for {len(res)} of {len(rows)} stocks')
    if len(res) < 200: sys.exit('Too few stocks, keeping the old monthly.json')
    with open('monthly.json', 'w') as fh:
        json.dump({'v': 1, 'ts': int(time.time()), 'm': res}, fh, separators=(',', ':'))

if __name__ == '__main__':
    main()
