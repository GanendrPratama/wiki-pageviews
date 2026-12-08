"""Shared settings for the real-time layer: Kafka message schema, file locations and the
rules for possible vandalism and trending articles. Used by the producers, the streaming job
and the report, so every step applies the same thresholds."""
import os, sys, time

# PySpark turns timestamps into Python datetimes in the process's local time zone, not Spark's
# session zone. Run every script in UTC so times, row keys and windows all agree with the data.
os.environ["TZ"] = "UTC"
time.tzset()

REPO = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
sys.path.insert(0, os.path.join(REPO, "scripts"))
from prepare_pageviews import normalize  # same title rule as the batch layer, so titles join  # noqa: E402

KAFKA = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = os.environ.get("TOPIK", "suntingan")  # 'suntingan-ulang' for a replay of past edits
TOPIC_UJI = "suntingan-uji"

DATA = os.path.join(REPO, "data")
PAGEVIEWS_PQ = os.path.join(DATA, "parquet", "pageviews")        # batch: partitioned by tgl
BASELINE_PQ = os.path.join(DATA, "parquet", "baseline_kunjungan")  # batch: one row per article
STREAM = os.environ.get("STREAM_DIR", os.path.join(DATA, "stream"))  # separate folder for a replay
PER_MENIT_PQ = os.path.join(STREAM, "suntingan_per_menit")         # streaming: 1-minute windows
PERINGATAN_CSV = os.path.join(STREAM, "peringatan_vandalisme.csv")
SUNTINGAN_CSV = os.path.join(STREAM, "suntingan_terbaru.csv")       # every edit, for the dashboard feed
METRICS_CSV = os.path.join(STREAM, "metrics.csv")

# Possible vandalism: an anonymous (logged-out) editor removes more than 1,000 bytes in one edit.
BATAS_HAPUS = -1000
# Priority is high when the article is read often (average views per hour from the batch layer),
# because damage there is seen by more readers.
RATA_POPULER = 10
# Trending in a 1-minute window: an edit burst, or edits on an article whose views jumped.
MIN_SUNTINGAN_BURST = 3      # edits in one minute
MIN_RASIO_LONJAKAN = 3.0     # newest hour's views / average views per hour
MIN_KUNJUNGAN_JAM = 100      # newest hour's views, so tiny articles do not count as a jump

# The 8 fields of a Kafka message (key = judul)
FIELDS = [("judul", "string"), ("waktu", "string"), ("jenis", "string"), ("bot", "boolean"),
          ("anonim", "boolean"), ("selisih_ukuran", "bigint"), ("minor", "boolean"), ("revisi_baru", "bigint")]
SKEMA_DDL = ", ".join(f"{n} {t}" for n, t in FIELDS)


def vandal_per_suntingan(F):
    """Spark expression for one edit: anonymous editor and more than -BATAS_HAPUS bytes removed."""
    return F.col("anonim") & (F.col("selisih_ukuran") < BATAS_HAPUS)


def tandai(F, df):
    """Add flags to edits per article per minute that are already joined with the baseline."""
    lonjakan = ((F.coalesce(F.col("rasio_lonjakan"), F.lit(0.0)) >= MIN_RASIO_LONJAKAN)
                & (F.coalesce(F.col("kunjungan_jam_terakhir"), F.lit(0)) >= MIN_KUNJUNGAN_JAM))
    vandal = (F.col("suntingan_anonim") > 0) & (F.col("selisih_terkecil") < BATAS_HAPUS)
    return (df.withColumn("dugaan_vandalisme", vandal)
              .withColumn("trending", (F.col("jumlah_suntingan") >= MIN_SUNTINGAN_BURST) | lonjakan)
              .withColumn("alasan_trending",
                          F.when(F.col("jumlah_suntingan") >= MIN_SUNTINGAN_BURST, F.lit("lonjakan suntingan"))
                           .when(lonjakan, F.lit("lonjakan kunjungan"))))
