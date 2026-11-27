#!/usr/bin/env python3
# PortfolioYar V51 — TSETMC daily OHLC exporter
# Produces a CSV compatible with V51's importHistoricalCSV(file, providerName).
# Prices are raw/unadjusted TSETMC daily values in Rial.
import csv, json, os, re, sys, time, zipfile
from datetime import datetime, date
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor, as_completed
import urllib.request, urllib.error

BASE = 'https://cdn.tsetmc.com/api'
OLD = 'http://old.tsetmc.com/tsev2/data/MarketWatchInit.aspx?h=0&r=0'
START = os.getenv('START_DATE', '2024-11-27')
END = os.getenv('END_DATE', '2026-11-27')
OUT = Path(os.getenv('OUTPUT_DIR', 'output'))
WORKERS = max(1, min(4, int(os.getenv('WORKERS', '3'))))
PAUSE = max(0.0, float(os.getenv('REQUEST_PAUSE', '0.25')))
UA = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/120 Safari/537.36'


def get(url, timeout=45, attempts=4):
    last = None
    for n in range(attempts):
        try:
            req = urllib.request.Request(url, headers={'User-Agent': UA, 'Accept': 'application/json,text/plain,*/*'})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.read()
        except Exception as e:
            last = e
            time.sleep(min(12, 1.5 ** n))
    raise last


def read_universe():
    """Current universe from TSETMC MarketWatch; optional universe.csv can add inactive instruments."""
    raw = get(OLD).decode('utf-8', 'replace')
    parts = raw.split('@')
    if len(parts) < 3:
        raise RuntimeError('پاسخ MarketWatchInit قابل‌خواندن نیست؛ دریافت فهرست نمادها ناموفق بود.')
    records = {}
    for line in parts[2].split(';'):
        cols = line.strip().split(',')
        if len(cols) < 18:
            continue
        ins = cols[0].strip()
        sym = cols[2].strip()
        flow = cols[17].strip()
        if not ins.isdigit() or not sym or flow not in ('1', '2'):
            continue
        records[ins] = {'ins_code': ins, 'symbol': sym, 'market': 'بورس' if flow == '1' else 'فرابورس'}

    extra = Path('universe.csv')
    if extra.exists():
        with extra.open('r', encoding='utf-8-sig', newline='') as f:
            for row in csv.DictReader(f):
                ins = str(row.get('ins_code') or row.get('InsCode') or '').strip()
                sym = str(row.get('symbol') or row.get('نماد') or '').strip()
                market = str(row.get('market') or row.get('بازار') or 'نامشخص').strip()
                if ins.isdigit() and sym:
                    records[ins] = {'ins_code': ins, 'symbol': sym, 'market': market}
    return list(records.values())


def get_history(item):
    ins = item['ins_code']
    url = f'{BASE}/ClosingPrice/GetClosingPriceDailyList/{ins}/0'
    data = json.loads(get(url))
    arr = data.get('closingPriceDaily') or []
    out = []
    for x in arr:
        try:
            d = datetime.strptime(str(x.get('dEven', '')), '%Y%m%d').date()
            if d < date.fromisoformat(START) or d > date.fromisoformat(END):
                continue
            op = float(x.get('priceFirst') or x.get('pFirst') or 0)
            hi = float(x.get('priceMax') or x.get('pMax') or 0)
            lo = float(x.get('priceMin') or x.get('pMin') or 0)
            cl = float(x.get('pClosing') or x.get('pDrCotVal') or 0)
            vol = int(float(x.get('qTotTran5J') or x.get('qTotTran') or 0))
            if min(op, hi, lo, cl) <= 0 or hi < lo or not (lo <= op <= hi and lo <= cl <= hi):
                continue
            out.append((d.isoformat(), op, hi, lo, cl, max(0, vol)))
        except (ValueError, TypeError):
            continue
    out.sort(key=lambda z: z[0])
    return item, out


def main():
    date.fromisoformat(START); date.fromisoformat(END)
    if START > END:
        raise SystemExit('START_DATE باید قبل از END_DATE باشد.')
    OUT.mkdir(parents=True, exist_ok=True)
    universe = read_universe()
    if not universe:
        raise RuntimeError('هیچ نماد سهامی از بورس/فرابورس شناسایی نشد.')
    print(f'Universe: {len(universe)} instruments | {START} .. {END} | workers={WORKERS}')

    # Preserve distinct instruments if the same ticker occurs more than once.
    counts = {}
    for x in universe:
        counts[x['symbol']] = counts.get(x['symbol'], 0) + 1
    rows, failures, coverage = [], [], []
    with ThreadPoolExecutor(max_workers=WORKERS) as pool:
        futs = {pool.submit(get_history, x): x for x in universe}
        done = 0
        for fut in as_completed(futs):
            item = futs[fut]
            done += 1
            try:
                got, bars = fut.result()
                label = got['symbol'] if counts[got['symbol']] == 1 else f"{got['symbol']} [{got['ins_code']}]"
                for d, op, hi, lo, cl, vol in bars:
                    rows.append([label, d, op, hi, lo, cl, vol])
                coverage.append({'ins_code': got['ins_code'], 'symbol': got['symbol'], 'market': got['market'], 'rows': len(bars), 'first': bars[0][0] if bars else '', 'last': bars[-1][0] if bars else ''})
            except Exception as e:
                failures.append({'ins_code': item['ins_code'], 'symbol': item['symbol'], 'market': item['market'], 'error': str(e)[:500]})
            if done % 25 == 0 or done == len(universe):
                print(f'Progress: {done}/{len(universe)} | rows={len(rows)} | failed={len(failures)}')
            if PAUSE:
                time.sleep(PAUSE / max(1, WORKERS))

    rows.sort(key=lambda r: (r[0], r[1]))
    csv_path = OUT / 'PortfolioYar_V51_TSETMC_OHLC_2Y.csv'
    with csv_path.open('w', encoding='utf-8-sig', newline='') as f:
        w = csv.writer(f)
        w.writerow(['symbol', 'date', 'open', 'high', 'low', 'close', 'volume'])
        w.writerows(rows)
    manifest = {
        'provider': 'TSETMC CDN API', 'created_at_utc': datetime.utcnow().isoformat(timespec='seconds') + 'Z',
        'start_date': START, 'end_date': END, 'price_unit': 'Rial', 'price_basis': 'raw_unadjusted',
        'universe_source': 'TSETMC MarketWatchInit current listed instruments + optional universe.csv',
        'universe_count': len(universe), 'successful_instruments': len(coverage),
        'failed_instruments': len(failures), 'symbols_with_rows': sum(1 for x in coverage if x['rows']),
        'ohlc_rows': len(rows), 'coverage': coverage, 'failures': failures,
        'limitations': [
            'Current MarketWatch universe does not guarantee delisted/suspended instruments that disappeared before extraction.',
            'The CSV contains raw/unadjusted prices; do not treat it as adjusted total-return history.',
            'TSETMC CDN endpoints are reverse-engineered and may change or block requests.',
            'V51 importer validates OHLC structure, not the authenticity or completeness of the provider data.'
        ]
    }
    (OUT / 'manifest.json').write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding='utf-8')
    with (OUT / 'failed_symbols.csv').open('w', encoding='utf-8-sig', newline='') as f:
        w = csv.DictWriter(f, fieldnames=['ins_code','symbol','market','error']); w.writeheader(); w.writerows(failures)
    zip_path = OUT / 'PortfolioYar_V51_TSETMC_2Y_Package.zip'
    with zipfile.ZipFile(zip_path, 'w', zipfile.ZIP_DEFLATED) as z:
        z.write(csv_path, csv_path.name)
        z.write(OUT / 'manifest.json', 'manifest.json')
        z.write(OUT / 'failed_symbols.csv', 'failed_symbols.csv')
    print(f'CSV: {csv_path} | records={len(rows)} | symbols={len(coverage)} | failed={len(failures)}')
    if not rows:
        raise RuntimeError('خروجی خالی است؛ هیچ رکورد OHLC در بازه انتخابی دریافت نشد.')

if __name__ == '__main__':
    try:
        main()
    except Exception as e:
        print('ERROR:', e, file=sys.stderr)
        sys.exit(1)
