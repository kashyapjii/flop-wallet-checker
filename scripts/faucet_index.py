"""Read-only: track official FLOP testnet faucet payouts to the addresses in watch.txt.
Reads FlopScan; keeps a rolling ~26h history in faucet.json. Signs and sends nothing."""
import json, os, sys, time, urllib.request

FAUCET = "5CcDr5BcVWGqdyk7EK3S43PPd4E1yTFHPMGjtjqvRLttgXtw"
API = "https://testnet.flopscan.io/api/accounts/%s/transactions?limit=100&offset=%d"
PREV = "https://kashyapjii.github.io/flop-wallet-checker/faucet.json"
OUT = sys.argv[1] if len(sys.argv) > 1 else "site/faucet.json"
KEEP_MS = 26 * 3600 * 1000
MAX_PAGES = 54  # FlopScan stops paging near offset 5500

def get(url, tries=8):
    for i in range(tries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "flop-wallet-checker"})
            return json.load(urllib.request.urlopen(req, timeout=40))
        except Exception:
            time.sleep(2 + 2 * i)
    return None

watch = {l.strip() for l in open("watch.txt") if l.strip() and not l.startswith("#")}
now = int(time.time() * 1000)
prev = get(PREV, 3) or {}
grants = {a: g for a, g in (prev.get("grants") or {}).items() if a in watch}
seen = set(prev.get("lastHashes") or [])
IST = 19800000
since = prev.get("scannedTo") or ((now + IST) // 86400000 * 86400000 - IST)  # first run: from 00:00 IST

newest, hashes, reached, off = None, [], False, 0
for page in range(MAX_PAGES):
    txs = get(API % (FAUCET, off))
    if not txs:
        break
    for tx in txs:
        ts = int(tx["timestamp"])
        if newest is None:
            newest = ts
        if len(hashes) < 50:
            hashes.append(tx["hash"])
        if ts < since or tx["hash"] in seen:
            reached = True
            continue
        if not tx.get("success", True):
            continue
        p = tx.get("params") or []
        if tx["method"] in ("batchAll", "batch", "forceBatch") and p and isinstance(p[0], list):
            calls = p[0]
        else:
            calls = [{"section": tx["section"], "method": tx["method"], "args": {"dest": p[0] if p else None, "value": p[1] if len(p) > 1 else "0"}}]
        for c in calls:
            if c.get("section") != "balances" or c.get("method") not in ("transfer", "transferKeepAlive", "transferAllowDeath"):
                continue
            a = c.get("args") or {}
            dest = a.get("dest")
            dest = dest.get("Id") if isinstance(dest, dict) else dest
            if dest not in watch:
                continue
            try:
                v = int(str(a.get("value", "0")).replace(",", ""))
            except ValueError:
                continue
            row = [ts, round(v / 1e18, 4), tx["hash"]]
            if row not in grants.setdefault(dest, []):
                grants[dest].append(row)
    off += len(txs)
    if reached or len(txs) < 100:
        break

for a in list(grants):
    grants[a] = sorted([g for g in grants[a] if g[0] >= now - KEEP_MS], key=lambda g: g[0])
    if not grants[a]:
        del grants[a]

complete = reached or not prev
out = {
    "updated": now,
    "signer": FAUCET,
    "scannedTo": newest or since,
    "lastHashes": hashes,
    "trackedSince": prev.get("trackedSince") or now,
    "gap": (not reached) and bool(prev),
    "watch": sorted(watch),
    "grants": grants,
}
os.makedirs(os.path.dirname(OUT) or ".", exist_ok=True)
json.dump(out, open(OUT, "w"), separators=(",", ":"))
print("pages", off // 100, "reached", reached, "watched", len(watch), {a[:6]: len(g) for a, g in grants.items()})
