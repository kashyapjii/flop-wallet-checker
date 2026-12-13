"""Read-only: index every official FLOP testnet faucet payout (rolling ~26h) from FlopScan.
State lives in state.json.gz (restored from the Actions cache). Output: <site>/f/<last 2 chars of address>.json
plus <site>/faucet-meta.json. Signs and sends nothing."""
import gzip, json, os, sys, time, urllib.request

FAUCET = "5CcDr5BcVWGqdyk7EK3S43PPd4E1yTFHPMGjtjqvRLttgXtw"
API = "https://testnet.flopscan.io/api/accounts/%s/transactions?limit=100&offset=%d"
STATE = "state.json.gz"
SITE = sys.argv[1] if len(sys.argv) > 1 else "site"
KEEP = 26 * 3600  # seconds
MAX_PAGES = 54    # FlopScan stops paging near offset 5500 (~2h of faucet txs)
TRANSFERS = ("transfer", "transferKeepAlive", "transferAllowDeath")


def get(url, tries=8):
    for i in range(tries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "flop-wallet-checker"})
            return json.load(urllib.request.urlopen(req, timeout=40))
        except Exception:
            time.sleep(2 + 2 * i)
    return None


now = int(time.time())
try:
    st = json.load(gzip.open(STATE, "rt"))
except Exception:
    st = {}
grants = st.get("grants") or {}  # addr -> [[ts_sec, amount], ...]
seen = set(st.get("lastHashes") or [])
since = st.get("scannedTo") or 0
if not st and os.path.exists("seed.json"):
    for a, rows in json.load(open("seed.json")).items():
        grants.setdefault(a, []).extend(rows)

newest, hashes, reached, off, oldest = None, [], False, 0, None
for _ in range(MAX_PAGES):
    txs = get(API % (FAUCET, off))
    if not txs:
        break
    for tx in txs:
        ts = int(tx["timestamp"]) // 1000
        newest = ts if newest is None else newest
        oldest = ts
        if len(hashes) < 100:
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
            calls = [{"section": tx["section"], "method": tx["method"],
                      "args": {"dest": p[0] if p else None, "value": p[1] if len(p) > 1 else "0"}}]
        for c in calls:
            if c.get("section") != "balances" or c.get("method") not in TRANSFERS:
                continue
            a = c.get("args") or {}
            dest = a.get("dest")
            dest = dest.get("Id") if isinstance(dest, dict) else dest
            if not isinstance(dest, str):
                continue
            try:
                v = int(str(a.get("value", "0")).replace(",", ""))
            except ValueError:
                continue
            grants.setdefault(dest, []).append([ts, round(v / 1e18, 4)])
    off += len(txs)
    if reached or len(txs) < 100:
        break

cut = now - KEEP
shards = {}
for a in list(grants):
    rows = sorted({(r[0], r[1]) for r in grants[a] if r[0] >= cut})
    if not rows:
        del grants[a]
        continue
    grants[a] = [list(r) for r in rows]
    shards.setdefault(a[-2:], {})[a] = grants[a]

gap = bool(st) and not reached
tracked = st.get("trackedSince") or (oldest or now)
if gap:
    tracked = oldest or now  # payouts before this run's oldest tx may be missing
meta = {"updated": now, "signer": FAUCET, "trackedSince": tracked, "gap": gap,
        "addresses": len(grants), "payouts": sum(len(v) for v in grants.values())}

json.dump({"grants": grants, "lastHashes": hashes, "scannedTo": newest or since, "trackedSince": tracked},
          gzip.open(STATE, "wt"), separators=(",", ":"))
os.makedirs(os.path.join(SITE, "f"), exist_ok=True)
for k, v in shards.items():
    json.dump(v, open(os.path.join(SITE, "f", k + ".json"), "w"), separators=(",", ":"))
json.dump(meta, open(os.path.join(SITE, "faucet-meta.json"), "w"))
print("pages", off // 100, "reached", reached, "gap", gap, "shards", len(shards), meta)
