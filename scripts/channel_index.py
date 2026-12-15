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


# ---- Chain sweep (read-only): walk every ComputeChannel.Channels entry, keep the ones not Closed.
# Catches channels FlopScan does not list (force-opens stuck in PendingAck, timed-out Open). Resumes across runs.
import hashlib
RPCS = ["https://testnet.flop.network/", "https://flop-testnet-rpc.publicnode.com/"]
PREFIX = "0x130ba67ef498736437f36679a246a7547759ccc18de172078306ca5973251a7b"
B58 = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"


def ss58(pub_hex, prefix=42):
    raw = bytes([prefix]) + bytes.fromhex(pub_hex)
    raw += hashlib.blake2b(b"SS58PRE" + raw, digest_size=64).digest()[:2]
    n = int.from_bytes(raw, "big"); out = ""
    while n:
        n, r = divmod(n, 58); out = B58[r] + out
    return "1" * (len(raw) - len(raw.lstrip(b"\0"))) + out


def rpc(method, params):
    for i in range(6):
        url = RPCS[i % len(RPCS)]
        try:
            req = urllib.request.Request(url, data=json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).encode(),
                                         headers={"Content-Type": "application/json", "User-Agent": "flop-wallet-checker"})
            d = json.load(urllib.request.urlopen(req, timeout=60))
            if "result" in d:
                return d["result"]
        except Exception:
            pass
        time.sleep(1 + i)
    return None


SWEEP_END = time.time() + 11 * 60
cursor = st.get("sweepCursor")
sweep_new = {a: set(v) for a, v in (st.get("sweepNew") or {}).items()}
sweep_done = {a: set(v) for a, v in (st.get("sweepDone") or {}).items()}
swept = st.get("sweepCount", 0)
complete = False
while time.time() < SWEEP_END:
    keys = rpc("state_getKeysPaged", [PREFIX, 1000, cursor])
    if keys is None:
        break
    if not keys:
        complete = True
        break
    for j in range(0, len(keys), 250):
        part = keys[j:j + 250]
        res = rpc("state_queryStorageAt", [part])
        if res is None:
            keys = None; break
        for k, v in (res[0].get("changes") or []):
            if not v or len(v) < 2 + 238 * 2:
                continue
            if int(v[2 + 237 * 2:2 + 238 * 2], 16) == 2:  # Closed
                continue
            sweep_new.setdefault(ss58(v[2:66]), set()).add("0x" + k[len(PREFIX) + 32:])
    if keys is None:
        break
    swept += len(keys)
    cursor = keys[-1]
    if len(keys) < 1000:
        complete = True
        break
if complete:
    sweep_done, sweep_new, cursor, swept_total, swept = sweep_new, {}, None, swept, 0
    st["sweepDoneAt"] = now; st["sweepTotal"] = swept_total
print("sweep", "complete" if complete else "partial", "keys", swept, "agents(done)", len(sweep_done), "agents(new)", len(sweep_new))
for src in (sweep_done, sweep_new):
    for a, ids in src.items():
        agents.setdefault(a, set()).update(ids)

# channels found by a one-off full on-chain scan that the sweep has not reached yet (read-only ids)
try:
    for a, ids in json.load(open(os.path.join(os.path.dirname(__file__), "extra_channels.json"))).items():
        agents.setdefault(a, set()).update(ids)
except Exception:
    pass

shards = {}
for a, ids in agents.items():
    shards.setdefault(a[-2:], {})[a] = sorted(ids)
json.dump({"agents": {a: sorted(v) for a, v in agents.items()}, "maxOpened": max_opened,
           "sweepCursor": cursor, "sweepCount": swept, "sweepDoneAt": st.get("sweepDoneAt"), "sweepTotal": st.get("sweepTotal"),
           "sweepNew": {a: sorted(v) for a, v in sweep_new.items()}, "sweepDone": {a: sorted(v) for a, v in sweep_done.items()},
           "fullDay": today if full else st.get("fullDay"), "fullAt": now if full else st.get("fullAt")},
          gzip.open(STATE, "wt"), separators=(",", ":"))
os.makedirs(os.path.join(SITE, "c"), exist_ok=True)
for k, v in shards.items():
    json.dump(v, open(os.path.join(SITE, "c", k + ".json"), "w"), separators=(",", ":"))
json.dump({"updated": now, "fullAt": now if full else st.get("fullAt"), "maxOpenedBlock": max_opened,
           "agents": len(agents), "channels": sum(len(v) for v in agents.values()), "failedPages": failed,
           "sweepDoneAt": st.get("sweepDoneAt"), "sweepProgress": swept},
          open(os.path.join(SITE, "channels-meta.json"), "w"))
print("full", full, "agents", len(agents), "channels", sum(len(v) for v in agents.values()), "failedPages", failed)
