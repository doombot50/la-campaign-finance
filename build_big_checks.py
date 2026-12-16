#!/usr/bin/env python3
"""
build_big_checks.py — small plain-JSON feed of the newest large contributions
==============================================================================
Reads the cached contribution years and writes big-checks.json (a few KB,
uncompressed) for clients that can't download or gunzip the full record files,
such as a phone widget. build_pages_site.py calls write() on every deploy, so
the site serves data/big-checks.json, refreshed by the nightly run.

Left out, so the list is outside money reaching a committee: committee-to-
committee transfers, filing fees, candidates funding themselves (including loan
forgiveness), lump "membership"/unitemized rows, and union locals remitting to
their own PAC.

Usage: python build_big_checks.py [--cache .la_cache] [--out big-checks.json]
Stdlib only.
"""
import argparse
import gzip
import json
import os
import re
from datetime import date, timedelta

MIN_AMOUNT = 5000
KEEP = 24          # newest checks listed
WEEKS = 8          # weekly totals, oldest first

UPPER = {'LLC', 'LLP', 'PLLC', 'LP', 'PAC', 'II', 'III', 'IV', 'USA', 'LA', 'APLC', 'PC',
         'IBEW', 'IUOE', 'AFL', 'CIO', 'LTD', 'DBA', 'AG', 'CPA', 'SOS', 'MD', 'DDS', 'LSU'}
LUMP = re.compile(r'\b(MEMBERSHIP|UNITEMIZED|PAYROLL DEDUCT|VARIOUS|DUES|ANONYMOUS|CASH)\b|<\$', re.I)
OWN = re.compile(r'FORGIV|PERSONAL FUNDS|CANDIDATE LOAN|LOAN', re.I)
STOP = {'CAMPAIGN', 'COMMITTEE', 'THE', 'FOR', 'AND', 'LLC', 'INC', 'PAC'}


def tidy(name):
    """Title-case an all-caps filing name, keeping LLC, III and the like."""
    name = name or ''
    nick = re.match(r'[\w. ]+ \("?([A-Z][a-z]+)"?\) (\w.*)$', name)   # M. Thomas ("Tom") Arceneaux
    if nick:
        name = nick.group(1) + ' ' + nick.group(2)
    name = re.sub(r'\s*\([^)]*\)?', '', name)
    name = re.sub(r'\s+', ' ', name).strip(' ,')
    if name != name.upper():
        return name
    def word(m):
        w = m.group(0)
        if w in UPPER:
            return w
        if re.match(r"MC[A-Z]{3,}$", w):
            return 'Mc' + w[2:].capitalize()
        return w[0] + w[1:].lower()
    out = re.sub(r"[A-Z0-9]+(?:'[SA-Z])?", word, name)
    return re.sub(r"\b(Of|And|The|For)\b(?!^)", lambda m: m.group(0).lower() if m.start() else m.group(0), out)


def tokens(name):
    return {w for w in re.findall(r'[A-Z]{3,}', (name or '').upper())} - STOP


def is_big_check(r):
    if (r.get('amount') or 0) < MIN_AMOUNT or r.get('isTransfer') or r.get('isFilingFee'):
        return False
    if r.get('type') not in ('CONTRIB', 'IN-KIND') or not r.get('date'):
        return False
    donor, to = r.get('contributor') or '', r.get('candidate') or ''
    if LUMP.search(donor) or OWN.search(r.get('notes') or ''):
        return False
    if re.match(r'(SELF|CANDIDATE)\b', donor, re.I) or re.search(r'\bLOCAL\b.*\d', donor, re.I):
        return False
    if re.search(r'\bLOCAL\b', donor, re.I) and tokens(donor) & tokens(to):
        return False
    return len(tokens(donor) & tokens(to)) < 2


def read_rows(cache, years):
    for y in years:
        path = os.path.join(cache, f'contributions_yr{y}.json.gz')
        if os.path.exists(path):
            with gzip.open(path, 'rt', encoding='utf-8') as f:
                for line in f:
                    if line.strip():
                        yield json.loads(line)


def build(rows, today):
    seen, big, last = set(), [], ''
    limit = today.isoformat()
    for r in rows:
        d = r.get('date') or ''
        if d > limit:          # mistyped future dates
            continue
        last = max(last, d)
        if not is_big_check(r):
            continue
        key = (d, r['amount'], (r['contributor'] or '').upper(), r.get('filerNumber'))
        if key not in seen:
            seen.add(key)
            big.append(r)
    if not last:
        raise ValueError('no contribution rows to read')
    big.sort(key=lambda r: (r['date'], r['amount'], r['contributor']), reverse=True)
    through = date.fromisoformat(last)
    weeks = []
    for i in range(WEEKS - 1, -1, -1):
        end = through - timedelta(days=7 * i)
        start = end - timedelta(days=6)
        part = [r['amount'] for r in big if start.isoformat() <= r['date'] <= end.isoformat()]
        weeks.append({'start': start.isoformat(), 'count': len(part), 'total': round(sum(part))})
    def item(r):
        return {
            'date': r['date'], 'amount': round(r['amount']),
            'from': tidy(r['contributor']), 'to': tidy(r['candidate']),
            'party': r.get('party') or '', 'name': r['candidate'], 'filer': r.get('filerNumber') or '',
        }
    recent = [r for r in big if r['date'] >= weeks[0]['start']]
    return {
        'through': last,
        'min': MIN_AMOUNT,
        'weeks': weeks,
        'checks': [item(r) for r in big[:KEEP]],
        'biggest': [item(r) for r in sorted(recent, key=lambda r: (-r['amount'], r['date']))[:5]],
    }


def write(cache, out_path):
    """Build from the cached years and write out_path; returns the payload."""
    today = date.today()
    out = build(read_rows(cache, (today.year - 1, today.year)), today)
    with open(out_path, 'w', encoding='utf-8') as f:
        json.dump(out, f, separators=(',', ':'), ensure_ascii=False)
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--cache', default='.la_cache')
    ap.add_argument('--out', default='big-checks.json')
    a = ap.parse_args()
    out = write(a.cache, a.out)
    print(f"{a.out}: {len(out['checks'])} checks through {out['through']}")


if __name__ == '__main__':
    main()
