"""Read-only: index which compute channels each agent wallet has open (or settling), from FlopScan.
The page then reads each channel live from the chain to get its escrow and state.
State: channels.json.gz (Actions cache). Output: <site>/c/<last 2 chars of agent>.json = {agent: [channelId, ...]}.
A full rebuild runs once per UTC day (or when there is no state); other runs only add newly opened channels.
Signs and sends nothing."""
import gzip, json, os, sys, time, urllib.request
from concurrent.futures import ThreadPoolExecutor

API = "https://testnet.flopscan.io/api/compute-channels?status=%s&limit=100&offset=%d"
STATE = "channels.json.gz"
SITE = sys.argv[1] if len(sys.argv) > 1 else "site"
STATUSES = ("open", "settling")
OVERLAP = 600  # blocks re-read on incremental runs


def get(url, tries=4):
    for i in range(tries):
        if time.time() > DEADLINE:
            return None
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "flop-wallet-checker"})
            return json.load(urllib.request.urlopen(req, timeout=40))
        except Exception:
            time.sleep(2 + 2 * i)
    return None


def page(status, off):
    d = get(API % (status, off))
    return (d or {}).get("data") or [], ((d or {}).get("pagination") or {}).get("total")


now = int(time.time())
today = time.strftime("%Y-%m-%d", time.gmtime(now))
try:
    st = json.load(gzip.open(STATE, "rt"))
except Exception:
    st = {}
full = st.get("fullDay") != today or not st.get("agents")
# keep the old list even on a full rebuild (the page re-reads every channel live, so closed ones are harmless)
agents = {a: set(v) for a, v in (st.get("agents") or {}).items()}
DEADLINE = time.time() + 12 * 60  # never hold up the Pages deploy for long
max_opened = 0 if full else st.get("maxOpened", 0)
failed = 0


def add(rows):
    global max_opened
    for r in rows:
        a, cid = r.get("agent"), r.get("channelId")
        if a and cid:
            agents.setdefault(a, set()).add(cid)
            max_opened = max(max_opened, int(r.get("openedBlock") or 0))


for status in STATUSES:
    first, total = page(status, 0)
    add(first)
    if full and total:
        offs = list(range(100, total + 100, 100))
        with ThreadPoolExecutor(6) as ex:
            for rows, _ in ex.map(lambda o: page(status, o), offs):
                if not rows:
                    failed += 1
                add(rows)
    elif not full:
        stop = st.get("maxOpened", 0) - OVERLAP
        off, rows = 100, first
        while rows and int(rows[-1].get("openedBlock") or 0) >= stop and off < 50000:
            rows, _ = page(status, off)
            add(rows)
            off += 100

shards = {}
for a, ids in agents.items():
    shards.setdefault(a[-2:], {})[a] = sorted(ids)
json.dump({"agents": {a: sorted(v) for a, v in agents.items()}, "maxOpened": max_opened,
           "fullDay": today if full else st.get("fullDay"), "fullAt": now if full else st.get("fullAt")},
          gzip.open(STATE, "wt"), separators=(",", ":"))
os.makedirs(os.path.join(SITE, "c"), exist_ok=True)
for k, v in shards.items():
    json.dump(v, open(os.path.join(SITE, "c", k + ".json"), "w"), separators=(",", ":"))
json.dump({"updated": now, "fullAt": now if full else st.get("fullAt"), "maxOpenedBlock": max_opened,
           "agents": len(agents), "channels": sum(len(v) for v in agents.values()), "failedPages": failed},
          open(os.path.join(SITE, "channels-meta.json"), "w"))
print("full", full, "agents", len(agents), "channels", sum(len(v) for v in agents.values()), "failedPages", failed)
