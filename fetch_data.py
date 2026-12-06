#!/usr/bin/env python3
"""Daily data job: downloads prices for the Nifty 500, sector indices and ETFs
from Yahoo Finance and writes data.json for the dashboard.
Runs on GitHub Actions (see .github/workflows/update-data.yml). No API key needed."""
import csv, io, json, re, sys, time, urllib.request, urllib.parse, urllib.error, concurrent.futures as cf

UA = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36',
      'Accept': '*/*', 'Referer': 'https://www.nseindia.com/'}
N500_URLS = ['https://nsearchives.nseindia.com/content/indices/ind_nifty500list.csv',
             'https://www.niftyindices.com/IndexConstituent/ind_nifty500list.csv',
             'https://archives.nseindia.com/content/indices/ind_nifty500list.csv']
BENCH = '^NSEI'
EXTRA_INDICES = ['^NSEBANK', '^BSESN']
KEEP = 260   # trading days kept

LARGE_FIN = 'HDFCBANK ICICIBANK SBIN AXISBANK KOTAKBANK BAJFINANCE BAJAJFINSV SBILIFE HDFCLIFE LICI SHRIRAMFIN JIOFIN CHOLAFIN PFC RECLTD INDUSINDBK BAJAJHLDNG'
LARGE_HC = 'SUNPHARMA DIVISLAB CIPLA DRREDDY APOLLOHOSP LUPIN MAXHEALTH TORNTPHARM ZYDUSLIFE MANKIND'
LARGE_IT = 'TCS INFY HCLTECH WIPRO TECHM LTIM BHARTIARTL'

# name, index tickers to try, industry keywords ("=" means exact), include regex, exclude regex, curated symbols, skip symbols
def sp(name, ix, kws, rx, ex, cur, skip=''):
    return dict(name=name, ix=ix, kws=kws, rx=rx, ex=ex, cur=cur.split(), skip=set(skip.split()))

SECTORS = [
 sp('Nifty Auto Index', ['^CNXAUTO'], ['automobile'], None, None, 'TMPV M&M MARUTI BAJAJ-AUTO EICHERMOT HEROMOTOCO TVSMOTOR ASHOKLEY'),
 sp('Nifty Bank Index', ['^NSEBANK'], ['financial'], r'\bbank\b', None, 'HDFCBANK ICICIBANK AXISBANK KOTAKBANK SBIN INDUSINDBK BANKBARODA PNB CANBK FEDERALBNK IDFCFIRSTB AUBANK'),
 sp('Nifty Cement Index', [], ['construction materials'], r'cement|ultratech|grasim|nuvoco|jk lakshmi|ramco|\bacc\b', None, 'ULTRACEMCO AMBUJACEM SHREECEM GRASIM DALBHARAT ACC JKCEMENT RAMCOCEM'),
 sp('Nifty Capital Goods', [], ['capital goods'], None, None, 'SIEMENS ABB BEL HAL CUMMINSIND POLYCAB'),
 sp('Nifty Chemicals Index', [], ['chemical'], None, None, 'PIDILITIND SRF UPL DEEPAKNTR TATACHEM AARTIIND'),
 sp('Nifty Commercial & Transport Services', [], ['=services'], r'air|logist|port|container|transport|ship|cargo|rail|delhivery|blue dart|indigo|spicejet', None, 'INDIGO ADANIPORTS CONCOR DELHIVERY BLUEDART'),
 sp('Nifty Construction', [], ['=construction'], None, None, 'LT NCC KEC IRB NBCC'),
 sp('Nifty Consumer Services', [], ['consumer services'], None, None, 'ETERNAL INDHOTEL JUBLFOOD NAUKRI PVRINOX'),
 sp('Nifty Financial Services Index', ['NIFTY_FIN_SERVICE.NS', '^CNXFIN'], ['financial services'], None, None, 'HDFCBANK ICICIBANK BAJFINANCE SBIN AXISBANK BAJAJFINSV'),
 sp('Nifty Financial Services 25/50 Index', [], [], None, None, 'HDFCBANK ICICIBANK BAJFINANCE SBIN KOTAKBANK AXISBANK BAJAJFINSV SBILIFE HDFCLIFE SHRIRAMFIN CHOLAFIN PFC RECLTD'),
 sp('Nifty Financial Services Ex-Bank Index', [], ['financial services'], None, r'\bbank\b', 'BAJFINANCE BAJAJFINSV SBILIFE HDFCLIFE CHOLAFIN SHRIRAMFIN'),
 sp('Nifty FMCG Index', ['^CNXFMCG'], ['fast moving'], None, None, 'HINDUNILVR ITC NESTLEIND BRITANNIA TATACONSUM DABUR'),
 sp('Nifty Healthcare Index', ['NIFTY_HEALTHCARE.NS'], ['healthcare'], None, None, 'SUNPHARMA DIVISLAB CIPLA APOLLOHOSP DRREDDY MAXHEALTH'),
 sp('Nifty Hospitals', [], ['healthcare'], r'hospital|health|apollo|fortis|medanta|narayana|krishna|kims|rainbow|aster|jupiter|vijaya|metropolis|lal path|thyrocare', None, 'APOLLOHOSP MAXHEALTH FORTIS NH MEDANTA'),
 sp('Nifty Housing Finance', [], ['financial services'], r'housing|home fin|aavas|canfin|aptus|hudco|repco|shelter', None, 'LICHSGFIN PNBHOUSING CANFINHOME AAVAS HUDCO'),
 sp('Nifty Insurance', [], ['financial services'], r'insurance|life|lombard|\blic\b|assurance|star health|digit|policybazaar|pb fintech', r'housing', 'SBILIFE HDFCLIFE ICICIPRULI ICICIGI LICI'),
 sp('Nifty IT Index', ['^CNXIT'], ['information technology'], None, None, 'TCS INFY HCLTECH WIPRO TECHM LTIM'),
 sp('Nifty Media Index', ['^CNXMEDIA'], ['media'], None, None, 'SUNTV ZEEL PVRINOX SAREGAMA TIPSMUSIC'),
 sp('Nifty Metal Index', ['^CNXMETAL'], ['metals'], None, None, 'TATASTEEL JSWSTEEL HINDALCO VEDL JINDALSTEL NMDC'),
 sp('Nifty NBFC', [], ['financial services'], r'financ|finserv|capital|credit|muthoot|manappuram|chola|shriram|poonawalla|piramal|iifl|fincorp', r'bank|insurance|housing|life|exchange|broking|depository|amc|asset', 'BAJFINANCE CHOLAFIN SHRIRAMFIN MUTHOOTFIN M&MFIN BAJAJFINSV'),
 sp('Nifty Pharma Index', ['^CNXPHARMA'], ['healthcare'], r'pharma|labs|laborator|drug|cipla|lupin|zydus|aurobindo|alkem|torrent|glenmark|biocon|ipca|ajanta|natco|granules|divi|mankind|abbott|pfizer|glaxo|sanofi|alembic|eris|syngene', r'hospital', 'SUNPHARMA CIPLA DRREDDY DIVISLAB LUPIN ZYDUSLIFE'),
 sp('Nifty Power', [], ['power'], None, None, 'NTPC POWERGRID TATAPOWER ADANIPOWER JSWENERGY NHPC'),
 sp('Nifty Private Bank Index', ['NIFTY_PVT_BANK.NS'], [], None, None, 'HDFCBANK ICICIBANK AXISBANK KOTAKBANK INDUSINDBK FEDERALBNK IDFCFIRSTB BANDHANBNK RBLBANK YESBANK AUBANK CUB KARURVYSYA'),
 sp('Nifty PSU Bank Index', ['^CNXPSUBANK'], [], None, None, 'SBIN BANKBARODA PNB CANBK UNIONBANK INDIANB BANKINDIA MAHABANK IOB CENTRALBK UCOBANK PSB'),
 sp('Nifty Realty Index', ['^CNXREALTY'], ['realty'], None, None, 'DLF GODREJPROP OBEROIRLTY PRESTIGE LODHA PHOENIXLTD'),
 sp('Nifty REITs & Realty Index', [], [], None, None, 'DLF LODHA GODREJPROP OBEROIRLTY PRESTIGE EMBASSY MINDSPACE BIRET'),
 sp('Nifty Retail', [], ['consumer services'], r'trent|avenue|shoppers|v-mart|fashion|nykaa|fsn|vedant|metro brands|bata|kalyan|senco|go fashion|spencer', None, 'TRENT DMART NYKAA ABFRL SHOPERSTOP'),
 sp('Nifty Telecommunications', [], ['telecom'], None, None, 'BHARTIARTL IDEA INDUSTOWER TATACOMM HFCL'),
 sp('Nifty Consumer Durables Index', ['NIFTY_CONSR_DURBL.NS'], ['consumer durables'], None, None, 'TITAN HAVELLS VOLTAS DIXON CROMPTON BLUESTARCO'),
 sp('Nifty Oil and Gas Index', ['NIFTY_OIL_AND_GAS.NS'], ['oil gas'], None, None, 'RELIANCE ONGC BPCL IOC GAIL HINDPETRO'),
 sp('Nifty500 Healthcare Index', [], ['healthcare'], None, None, 'SUNPHARMA DIVISLAB APOLLOHOSP CIPLA LUPIN MAXHEALTH TORNTPHARM ALKEM'),
 sp('Nifty MidSmall Financial Services Index', [], ['financial services'], None, None, 'MUTHOOTFIN MANAPPURAM POONAWALLA PNBHOUSING CDSL ANGELONE', LARGE_FIN),
 sp('Nifty MidSmall Healthcare Index', [], ['healthcare'], None, None, 'FORTIS LAURUSLABS ALKEM AUROPHARMA GLENMARK SYNGENE', LARGE_HC),
 sp('Nifty MidSmall IT & Telecom Index', [], ['information technology', 'telecom'], None, None, 'PERSISTENT COFORGE MPHASIS OFSS TATAELXSI TATACOMM', LARGE_IT),
]

# symbol (NSE), name, category.  Symbols Yahoo does not carry are skipped automatically.
ETFS = [
 ('NIFTYBEES', 'Nippon Nifty 50 BeES', 'Broad market'), ('SETFNIF50', 'SBI Nifty 50 ETF', 'Broad market'),
 ('JUNIORBEES', 'Nippon Nifty Next 50 BeES', 'Broad market'), ('MID150BEES', 'Nippon Midcap 150', 'Broad market'),
 ('HDFCSML250', 'HDFC Smallcap 250', 'Broad market'), ('SENSEXIETF', 'ICICI Sensex ETF', 'Broad market'),
 ('MOM100', 'Motilal Midcap 100', 'Broad market'), ('NV20', 'Nifty 50 Value 20', 'Broad market'),
 ('BANKBEES', 'Nippon Bank BeES', 'Sector'), ('PSUBNKBEES', 'Nippon PSU Bank BeES', 'Sector'),
 ('ITBEES', 'Nippon IT BeES', 'Sector'), ('PHARMABEES', 'Nippon Pharma BeES', 'Sector'),
 ('AUTOIETF', 'ICICI Nifty Auto', 'Sector'), ('FMCGIETF', 'ICICI Nifty FMCG', 'Sector'),
 ('PVTBANIETF', 'ICICI Private Bank', 'Sector'), ('METALIETF', 'ICICI Nifty Metal', 'Sector'),
 ('HEALTHIETF', 'ICICI Nifty Healthcare', 'Sector'), ('CONSUMBEES', 'Nippon Consumption', 'Sector'),
 ('INFRABEES', 'Nippon Infra BeES', 'Sector'), ('CPSEETF', 'CPSE ETF', 'Sector'), ('MOREALTY', 'Motilal Realty', 'Sector'),
 ('GOLDBEES', 'Nippon Gold BeES', 'Gold & Silver'), ('GOLDIETF', 'ICICI Gold ETF', 'Gold & Silver'),
 ('AXISGOLD', 'Axis Gold ETF', 'Gold & Silver'), ('SILVERBEES', 'Nippon Silver BeES', 'Gold & Silver'),
 ('SILVERIETF', 'ICICI Silver ETF', 'Gold & Silver'),
 ('MON100', 'Motilal Nasdaq 100', 'International'), ('MAFANG', 'Mirae FANG+', 'International'),
 ('MASPTOP50', 'Mirae S&P 500 Top 50', 'International'), ('HNGSNGBEES', 'Nippon Hang Seng BeES', 'International'),
]

def short(n):
    if n.startswith('Nifty500 '): return re.sub(r' Index$', '', n[9:]) + ' 500'
    return re.sub(r' Index$', '', re.sub(r'^Nifty ', '', n))

def load_n500():
    for u in N500_URLS:
        try:
            txt = urllib.request.urlopen(urllib.request.Request(u, headers=UA), timeout=30).read().decode('utf-8-sig')
            rows = []
            for r in csv.DictReader(io.StringIO(txt)):
                s = (r.get('Symbol') or '').strip()
                if s: rows.append({'sym': s, 'name': (r.get('Company Name') or s).strip(), 'ind': (r.get('Industry') or '').strip()})
            if len(rows) > 300:
                print(f'Nifty 500 list: {len(rows)} stocks from {u}'); return rows
        except Exception as e:
            print('Nifty 500 list failed:', u, e)
    print('WARNING: could not download the Nifty 500 list, using the built-in stock lists only')
    return []

def members(spec, rows):
    out = list(spec['cur'])
    if spec['kws']:
        for r in rows:
            ind = r['ind'].lower()
            if not any((k[1:] == ind) if k.startswith('=') else (k in ind) for k in spec['kws']): continue
            if spec['rx'] and not re.search(spec['rx'], r['name'], re.I): continue
            if spec['ex'] and re.search(spec['ex'], r['name'], re.I): continue
            out.append(r['sym'])
    seen, res = set(), []
    for s in out:
        if s in seen or s in spec['skip']: continue
        seen.add(s); res.append(s)
    return res

def get(sym):
    q = urllib.parse.quote(sym, safe='')
    for attempt in range(4):
        url = f"https://query{1 + attempt % 2}.finance.yahoo.com/v8/finance/chart/{q}?range=1y&interval=1d"
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=25) as r:
                res = json.load(r)['chart']['result'][0]
            q0 = res['indicators']['quote'][0]
            cl, vo = q0.get('close') or [], q0.get('volume') or []
            out = []
            for i, ts in enumerate(res.get('timestamp') or []):
                c = cl[i] if i < len(cl) else None
                if c is None: continue
                d, v = ts // 86400, int((vo[i] if i < len(vo) else 0) or 0)
                if out and out[-1][0] == d: out[-1] = (d, round(c, 2), v)
                else: out.append((d, round(c, 2), v))
            return out if len(out) > 1 else None
        except urllib.error.HTTPError as e:
            if e.code == 404: return None
            time.sleep(4 * (attempt + 1))
        except Exception:
            time.sleep(2 * (attempt + 1))
    return None

def align(rows, D):
    m = {d: (c, v) for d, c, v in rows}
    pre = [c for d, c, v in rows if d < D[0]]
    last = pre[-1] if pre else None
    cs, vs = [], []
    for d in D:
        if d in m: last = m[d][0]; cs.append(last); vs.append(m[d][1])
        else: cs.append(last); vs.append(0)
    return cs, vs

def build(rows, fetch, workers=6):
    names = {r['sym']: (r['name'], r['ind']) for r in rows}
    secs = [(s, members(s, rows)) for s in SECTORS]
    universe = [r['sym'] for r in rows]
    for _, m in secs:
        for s in m:
            if s not in names: names[s] = (s, ''); universe.append(s)
    universe = list(dict.fromkeys(universe))
    ixs = [t for s in SECTORS for t in s['ix']]
    syms = list(dict.fromkeys([BENCH] + EXTRA_INDICES + ixs + [s + '.NS' for s in universe] + [e[0] + '.NS' for e in ETFS]))
    print(f'Fetching {len(syms)} symbols...')
    res = {}
    def one(s):
        time.sleep(0.03); return s, fetch(s)
    with cf.ThreadPoolExecutor(workers) as ex:
        for s, r in ex.map(one, syms):
            if r: res[s] = r
    miss = [s for s in syms if s not in res]
    if miss and len(miss) < 0.5 * len(syms):          # second, gentler pass for failures
        print(f'Retrying {len(miss)} missing symbols...')
        for s in miss[:200]:
            time.sleep(0.4); r = fetch(s)
            if r: res[s] = r
    if BENCH not in res: raise SystemExit('Nifty 50 data missing; keeping the old data.json')
    stock_syms = [s + '.NS' for s in universe]
    ok = sum(1 for s in stock_syms if s in res)
    print(f'Got {len(res)} of {len(syms)} symbols; {ok} of {len(stock_syms)} stocks')
    if stock_syms and ok < 0.3 * len(stock_syms): raise SystemExit('Too few stocks downloaded (Yahoo throttling?); keeping the old data.json')
    D = [d for d, _, _ in res[BENCH]][-KEEP:]
    series = {}
    for s, rws in res.items():
        c, v = align(rws, D)
        series[s] = [c] if s.startswith('^') or '_' in s else [c, v]
    sectors = []
    for spec, m in secs:
        sectors.append({'name': spec['name'], 'short': short(spec['name']),
                        'ix': next((t for t in spec['ix'] if t in res), None),
                        'm': [s for s in m if s + '.NS' in res]})
    stocks = {s: list(names[s]) for s in universe if s + '.NS' in res}
    etfs = [{'s': s, 'n': n, 'c': c} for s, n, c in ETFS if s + '.NS' in res]
    return {'v': 2, 'ts': int(time.time() * 1000), 'dates': D, 's': series, 'sectors': sectors, 'stocks': stocks, 'etfs': etfs}

if __name__ == '__main__':
    out = build(load_n500(), get)
    with open('data.json', 'w') as f: json.dump(out, f, separators=(',', ':'))
    print(f"Wrote data.json: {len(out['stocks'])} stocks, {len(out['etfs'])} ETFs, {len(out['sectors'])} sectors")
