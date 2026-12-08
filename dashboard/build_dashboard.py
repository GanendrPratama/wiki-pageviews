#!/usr/bin/env python3
"""Build the Wiki Pantau dashboard from the pipeline's output: one self-contained HTML file.

Usage:  python dashboard/build_dashboard.py [--out FILE] [--watch SECONDS] [--catatan TEXT]
        --out      default dashboard/wiki-pantau.html
        --watch    rebuild every SECONDS until Ctrl+C; the page then reloads itself every SECONDS,
                   so an open browser tab follows the live run
        --catatan  banner text at the top of the page (for example to mark test data)
Reads (all written by the pipeline, see README):
  data/stream/peringatan_vandalisme.csv  alerts per edit (streaming, low latency)
  data/stream/suntingan_per_menit/       edits per article per minute joined with the baseline (Parquet)
  data/stream/metrics.csv                micro-batch delay and HBase write time
  data/parquet/baseline_kunjungan/       per-article pageview baseline (batch, Parquet)
Needs pyarrow (pip install pyarrow); no Spark, so it is cheap enough to run every few seconds.
"""
import argparse, csv, html, json, os, statistics, sys, time
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone

import pyarrow.dataset as ds

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "realtime"))
from aturan import (BASELINE_PQ, BATAS_HAPUS, METRICS_CSV, MIN_KUNJUNGAN_JAM, MIN_RASIO_LONJAKAN,  # noqa: E402
                    MIN_SUNTINGAN_BURST, PER_MENIT_PQ, PERINGATAN_CSV, RATA_POPULER, REPO, SUNTINGAN_CSV)

TEMPLATE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "wiki-pantau.template.html")


def read_csv(path):
    if not os.path.exists(path):
        return []
    with open(path, encoding="utf-8") as f:
        return list(csv.DictReader(f))


def read_parquet(path):
    if not os.path.isdir(path):
        return []
    try:  # Spark's _spark_metadata and _SUCCESS are skipped (names starting with _)
        return ds.dataset(path, format="parquet", partitioning="hive").to_table().to_pylist()
    except Exception as e:  # a file still being written by the streaming job
        print("skip", path, e, file=sys.stderr)
        return []


def num(x, cast=float):
    return None if x in (None, "") else cast(x)


def collect():
    alerts = read_csv(PERINGATAN_CSV)
    minutes = read_parquet(PER_MENIT_PQ)
    metrics = read_csv(METRICS_CSV)
    base = read_parquet(BASELINE_PQ)
    feed = read_csv(SUNTINGAN_CSV)

    # Alerts, newest first (per edit, from the low-latency path)
    al = [{"waktu": a["waktu"], "judul": a["judul"], "selisih": int(a["selisih_ukuran"]),
           "prioritas": a["prioritas"], "rata": num(a["rata_per_jam"]), "diff": a["lihat_perubahan"]}
          for a in alerts]
    al.sort(key=lambda a: a["waktu"], reverse=True)

    # Edits per minute: registered vs anonymous, plus alerts in that minute
    per = defaultdict(lambda: [0, 0])
    art = Counter()
    for m in minutes:
        k = m["menit"].strftime("%Y-%m-%d %H:%M")
        per[k][0] += m["jumlah_suntingan"] - m["suntingan_anonim"]
        per[k][1] += m["suntingan_anonim"]
        art[m["judul"]] += m["jumlah_suntingan"]
    al_min = Counter(a["waktu"][:16] for a in al)
    keys = sorted(set(per) | set(al_min))
    if keys:  # fill quiet minutes with zeros so the time axis is even
        t, end, full = datetime.strptime(keys[0], "%Y-%m-%d %H:%M"), datetime.strptime(keys[-1], "%Y-%m-%d %H:%M"), []
        while t <= end:
            full.append(t.strftime("%Y-%m-%d %H:%M"))
            t += timedelta(minutes=1)
        keys = full
    # [minute, registered, anonymous, alerts, window written yet (closes 2 to 3 minutes after its edits)]
    closed_until = max(per) if per else ""
    series = [[k[11:], per[k][0] if k in per else 0, per[k][1] if k in per else 0, al_min.get(k, 0),
               int(k <= closed_until)] for k in keys]

    # Trending: articles with a trending minute, summed over the run
    tr = {}
    for m in minutes:
        if not m["trending"]:
            continue
        r = tr.setdefault(m["judul"], {"judul": m["judul"], "suntingan": 0, "maks": 0, "jam_terakhir": None,
                                       "rata": None, "rasio": None, "alasan": m["alasan_trending"],
                                       "terakhir": ""})
        r["suntingan"] += m["jumlah_suntingan"]
        r["maks"] = max(r["maks"], m["jumlah_suntingan"])
        r["jam_terakhir"], r["rata"], r["rasio"] = m["kunjungan_jam_terakhir"], m["rata_per_jam"], m["rasio_lonjakan"]
        r["terakhir"] = max(r["terakhir"], m["menit"].strftime("%H:%M"))
    trending = sorted(tr.values(), key=lambda r: (-r["suntingan"], -(r["rasio"] or 0)))[:10]

    vandal_titles = {a["judul"] for a in al}
    top = [[j, n, j in vandal_titles] for j, n in art.most_common(8)]

    # Delay and HBase write time from the per-edit path
    lat = [float(r["jeda_terbaru_dtk"]) for r in metrics]
    hb = [float(r["hbase_ms"]) for r in metrics]
    steady = lat[3:] if len(lat) > 6 else lat  # the first batches catch up on a backlog
    jeda_label = "median jeda suntingan sampai HBase"
    if steady and statistics.median(steady) > 600 and metrics and "jeda_kafka_dtk" in metrics[0]:
        # A replay of past edits: time since the edit is hours, so show Kafka -> HBase instead
        steady = [float(r["jeda_kafka_dtk"]) for r in metrics]
        jeda_label = "median jeda Kafka sampai HBase (replay)"

    # Batch layer: biggest jumps in views in the newest hour
    jumps = sorted((b for b in base if (b["kunjungan_jam_terakhir"] or 0) >= MIN_KUNJUNGAN_JAM),
                   key=lambda b: -(b["rasio_lonjakan"] or 0))[:8]
    last_hour = base[0]["jam_terakhir"].strftime("%Y-%m-%d %H:00") if base else None

    total = sum(m["jumlah_suntingan"] for m in minutes)
    anon = sum(m["suntingan_anonim"] for m in minutes)
    matched = sum(1 for m in minutes if m["rata_per_jam"] is not None)
    return {
        "dibuat": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
        "rentang": [keys[0], keys[-1]] if keys else None,
        "ringkas": {"suntingan": total, "artikel": len(art), "anonim": anon,
                    "peringatan": len(al), "tinggi": sum(a["prioritas"] == "TINGGI" for a in al),
                    "trending": len(tr), "cocok": matched, "baris_menit": len(minutes),
                    "jeda_median": statistics.median(steady) if steady else None,
                    "jeda_maks": max(steady) if steady else None, "jeda_label": jeda_label, "batch": len(metrics),
                    "hbase_median": statistics.median(hb) if hb else None},
        "terbaru": [{"waktu": e["waktu"], "judul": e["judul"], "jenis": e["jenis"], "selisih": int(e["selisih_ukuran"]),
                     "anonim": e["anonim"] == "1", "bot": e["bot"] == "1", "vandal": e["vandal"] == "1"}
                    for e in feed[-15:]][::-1],
        "masuk_hbase": len(feed),
        "menit": series, "peringatan": al[:100], "trending": trending, "top": top,
        "baseline": {"artikel": len(base), "jam_terakhir": last_hour,
                     "lonjakan": [{"judul": b["judul"], "jam_terakhir": b["kunjungan_jam_terakhir"],
                                   "rata": b["rata_per_jam"], "rasio": b["rasio_lonjakan"],
                                   "mobile": b["persen_mobile"]} for b in jumps]},
        "aturan": {"hapus": -BATAS_HAPUS, "populer": RATA_POPULER, "burst": MIN_SUNTINGAN_BURST,
                   "rasio": MIN_RASIO_LONJAKAN, "min_kunjungan": MIN_KUNJUNGAN_JAM},
    }


def page(data, catatan="", refresh=0, live=False):
    """The dashboard HTML with data embedded. live=True: the page polls /api/data (dashboard/server.py)."""
    p = open(TEMPLATE, encoding="utf-8").read()
    p = p.replace("__DATA__", json.dumps(data, ensure_ascii=False, default=str).replace("</", "<\\/"))
    p = p.replace("__CATATAN__", html.escape(catatan or ""))
    p = p.replace("__LIVE__", "true" if live else "false")
    return p.replace("__REFRESH__", f'<meta http-equiv="refresh" content="{refresh}">' if refresh else "")


def build(out, catatan, refresh):
    data = collect()
    page_html = page(data, catatan, refresh)
    tmp = out + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        f.write(page_html)
    os.replace(tmp, out)  # an open tab never reads a half-written page
    r = data["ringkas"]
    print(f"{time.strftime('%H:%M:%S')} {out}: {r['suntingan']} edits, {r['peringatan']} alerts "
          f"({r['tinggi']} TINGGI), {r['trending']} trending articles", flush=True)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--out", default=os.path.join(REPO, "dashboard", "wiki-pantau.html"))
    p.add_argument("--watch", type=int, default=0)
    p.add_argument("--catatan", default="")
    a = p.parse_args()
    build(a.out, a.catatan, a.watch)
    while a.watch:
        try:
            time.sleep(a.watch)
            build(a.out, a.catatan, a.watch)
        except KeyboardInterrupt:
            break


if __name__ == "__main__":
    main()
