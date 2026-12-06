#!/usr/bin/env python3
"""Ingestion: send id.wikipedia article edits from Wikimedia EventStreams to the Kafka topic 'suntingan'.

Usage:  python realtime/suntingan_producer.py [MINUTES]   (default: runs until Ctrl+C)
Message key = judul (so all edits of one article go to the same partition, in order).
Message value, 8 fields: judul, waktu, jenis, bot, anonim, selisih_ukuran, minor, revisi_baru
"""
import ipaddress, json, os, ssl, sys, time, urllib.request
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


def lines(last_id):
    headers = dict(HEADERS)
    if last_id:
        headers["Last-Event-ID"] = last_id  # resume where the dropped connection stopped
    req = urllib.request.Request(URL, headers=headers)
    # 20 s timeout: the all-wiki stream carries dozens of events per second, so silence means a stall
    with urllib.request.urlopen(req, timeout=20, context=CTX) as r:
        for raw in r:
            yield raw.decode("utf-8").rstrip("\n")


def main():
    stop_at = time.time() + float(sys.argv[1]) * 60 if len(sys.argv) > 1 else float("inf")
    p = Producer({"bootstrap.servers": KAFKA, "linger.ms": 20})
    last_id, sent = None, 0
    print(f"Sending id.wikipedia article edits to topic '{TOPIC}' at {KAFKA}. Stop with Ctrl+C.", flush=True)
    try:
        while time.time() < stop_at:
            try:
                for line in lines(last_id):
                    if time.time() >= stop_at:
                        break
                    if line.startswith("id:"):
                        last_id = line[3:].strip()
                    elif line.startswith("data:"):
                        try:
                            e = to_event(json.loads(line[5:]))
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
        print("Sent:", sent, flush=True)


if __name__ == "__main__":
    main()
