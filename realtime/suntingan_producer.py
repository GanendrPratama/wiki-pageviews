#!/usr/bin/env python3
"""Ingestion: send id.wikipedia article edits from Wikimedia EventStreams to the Kafka topic 'suntingan'.

Usage:  python realtime/suntingan_producer.py [MINUTES]   (default: runs until Ctrl+C)
        TOPIK=suntingan-ulang python realtime/suntingan_producer.py --since 2026-12-05T07:00:00Z --until 2026-12-06T07:00:00Z
          Replay: EventStreams sends past events again from --since (Wikimedia keeps a few days);
          the producer stops at the first event at or after --until.
        python realtime/suntingan_producer.py --posisi data/stream/producer_posisi.txt [--since TIME]
          Resume: keeps EventStreams' Last-Event-ID in that file and, when restarted, continues right
          after the last event it read, so edits made while it was down are sent too (no gap).
          --since is used only when the file does not exist yet.
Message key = judul (so all edits of one article go to the same partition, in order).
Message value, 8 fields: judul, waktu, jenis, bot, anonim, selisih_ukuran, minor, revisi_baru
"""
import argparse, ipaddress, json, os, signal, ssl, time, urllib.parse, urllib.request
from datetime import datetime, timezone
from confluent_kafka import Producer
from aturan import KAFKA, TOPIC, normalize

URL = "https://stream.wikimedia.org/v2/stream/recentchange"
HEADERS = {"Accept": "text/event-stream", "User-Agent": "wiki-pageviews-kelompok5/1.0 (student project)"}
CTX = ssl.create_default_context(cafile=os.environ.get("SSL_CERT_FILE"))


def is_anonymous(user):
    # Logged-out editors appear as temporary accounts (~2026-...) or, in older events, IP addresses
    if user.startswith("~"):
        return True
    try:
        ipaddress.ip_address(user)
        return True
    except ValueError:
        return False


def to_event(ev):
    # Keep only article edits and new articles on id.wikipedia (namespace 0)
    if ev.get("wiki") != "idwiki" or ev.get("namespace") != 0 or ev.get("type") not in ("edit", "new"):
        return None
    judul = normalize(ev.get("title") or "")
    if not judul:
        return None
    length = ev.get("length") or {}
    return {
        "judul": judul,
        "waktu": datetime.fromtimestamp(ev["timestamp"], timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
        "jenis": ev["type"],
        "bot": bool(ev.get("bot")),
        "anonim": is_anonymous(ev.get("user") or ""),
        "selisih_ukuran": (length.get("new") or 0) - (length.get("old") or 0),
        "minor": bool(ev.get("minor")),
        "revisi_baru": (ev.get("revision") or {}).get("new"),
    }


def lines(last_id, since):
    headers = dict(HEADERS)
    url = URL
    if last_id:
        headers["Last-Event-ID"] = last_id  # resume where the dropped connection stopped
    elif since:
        url += "?" + urllib.parse.urlencode({"since": since})
    req = urllib.request.Request(url, headers=headers)
    # 20 s timeout: the all-wiki stream carries dozens of events per second, so silence means a stall
    with urllib.request.urlopen(req, timeout=20, context=CTX) as r:
        for raw in r:
            yield raw.decode("utf-8").rstrip("\n")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("minutes", nargs="?", type=float, help="stop after this many minutes")
    ap.add_argument("--since", help="replay from this UTC time, e.g. 2026-12-05T07:00:00Z")
    ap.add_argument("--until", help="with --since: stop at this UTC time")
    ap.add_argument("--posisi", help="file that keeps the stream position, to resume without a gap")
    a = ap.parse_args()

    def stop(*_):  # Ctrl+C or kill: flush to Kafka and save the position before exiting
        raise KeyboardInterrupt
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    stop_at = time.time() + a.minutes * 60 if a.minutes else float("inf")
    until = datetime.fromisoformat(a.until.replace("Z", "+00:00")).timestamp() if a.until else float("inf")
    p = Producer({"bootstrap.servers": KAFKA, "linger.ms": 20})
    last_id, sent, done = None, 0, False
    if a.posisi and os.path.exists(a.posisi):
        last_id = open(a.posisi).read().strip() or None
    saved = time.time()

    def save():
        if a.posisi and last_id:
            with open(a.posisi + ".tmp", "w") as f:
                f.write(last_id)
            os.replace(a.posisi + ".tmp", a.posisi)
    print(f"Sending id.wikipedia article edits to topic '{TOPIC}' at {KAFKA}"
          f"{', resuming after the saved position' if last_id else f', replaying from {a.since}' if a.since else ''}"
          ". Stop with Ctrl+C.", flush=True)
    try:
        while time.time() < stop_at and not done:
            try:
                for line in lines(last_id, a.since):
                    if time.time() >= stop_at:
                        break
                    if line.startswith("id:"):
                        last_id = line[3:].strip()
                        if time.time() - saved > 5:  # position on disk at most 5 s old
                            save()
                            saved = time.time()
                    elif line.startswith("data:"):
                        try:
                            raw = json.loads(line[5:])
                            if (raw.get("timestamp") or 0) >= until:
                                done = True
                                break
                            e = to_event(raw)
                        except (ValueError, KeyError):
                            continue  # skip a damaged line
                        if e:
                            p.produce(TOPIC, key=e["judul"], value=json.dumps(e, ensure_ascii=False))
                            p.poll(0)
                            sent += 1
                            print(f"{sent:6d}  {e['waktu']}  {e['jenis']:4s}  {e['selisih_ukuran']:+7d}"
                                  f"  {'anon' if e['anonim'] else '    '}  {e['judul']}", flush=True)
            except OSError as err:  # connection dropped or timed out
                print("Connection lost, reconnecting in 5 s:", err, flush=True)
                time.sleep(5)
    except KeyboardInterrupt:
        pass
    finally:
        p.flush(10)
        save()
        print("Sent:", sent, flush=True)


if __name__ == "__main__":
    main()
