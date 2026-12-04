# Wiki pageviews: hasil demo di cloud

30 Nov 2026 · Kelompok 5 · [English](cloud-demo-report.md)

Demo lengkap dijalankan di cloud pada 30 November 2026, memakai data kunjungan Wikipedia bahasa Indonesia 24 jam terakhir ditambah aliran suntingan langsung (live) yang baru. Hasilnya menguatkan kesimpulan dari Raspberry Pi: Spark SQL pada Parquet berpartisi tanggal untuk analisis, HBase untuk lookup per artikel.

- **Batch, HBase.** 719.591 baris artikel-jam (29 Nov 06:00 sampai 30 Nov 06:00 UTC) dimuat dalam 30 detik; riwayat satu hari penuh untuk satu artikel keluar dalam 0,03 detik.
- **Batch, Hive vs Spark SQL.** Spark lebih cepat di kelima query benchmark, 2,4 sampai 7 kali pada data 24 jam dan 2,2 sampai 5,8 kali pada set 3x. Kedua engine memberi jawaban yang sama.
- **Real time.** 48.561 event perubahan langsung dalam 23 menit diproses Spark Structured Streaming; suntingan artikel bahasa Indonesia sampai di HBase dengan median 11,1 detik.
- **Keluaran.** Laporan ini, hasil mentah di [`results/cloud-2026-11-30/`](../results/cloud-2026-11-30/) dan dashboard Wiki Pulse di [`dashboard/wiki-pulse.html`](../dashboard/wiki-pulse.html).

## Lingkungan

Seluruh stack berjalan di satu container cloud: 4 vCPU (Intel Xeon, 2,3 GHz, x86_64), RAM 15 GB, Ubuntu 24.04, Java 21. Instalasi Hadoop dan HBase dengan `setup.sh` dari repo ini memakan 1 menit 27 detik.

| Bagian | Perangkat lunak | Peran |
| --- | --- | --- |
| Penyimpanan | Hadoop 3.5.0 HDFS, pseudo-distributed | Menyimpan input TSV dan berkas HBase |
| Serving | HBase 2.6.7 | Lookup per jam per artikel (batch) dan log suntingan langsung (real time) |
| SQL batch | Hive 4.2.1 di atas Tez, image Docker `apache/hive:4.2.1` | SQL atas CSV, Parquet, Parquet berpartisi |
| SQL batch | Spark SQL, PySpark 4.3.0, `local[*]` | Tiga query yang sama, tabel yang sama |
| Streaming | Spark Structured Streaming 4.3.0 | Aliran suntingan langsung ke window, Parquet dan HBase |

**Data batch.** 24 dump pageview per jam terbaru dari dumps.wikimedia.org, 29 Nov 2026 06:00 sampai 30 Nov 2026 06:00 UTC (berkas terbaru saat run dimulai adalah `pageviews-20261130-060000.gz`). Hanya artikel Wikipedia bahasa Indonesia (`id` desktop dan `id.m` mobile) yang disimpan. Unduh dan saring memakan 2 menit 17 detik untuk 30 berkas per jam; 24 berkas yang dipakai berisi 719.591 baris (artikel × jam), 25 MB TSV.

**Data real time.** Wikimedia EventStreams `recentchange`, aliran langsung setiap suntingan di semua wiki Wikimedia. Wikimedia tidak menerbitkan aliran pageview langsung (dump pageview terbit per jam, sekitar satu jam terlambat), jadi lapisan real time memantau suntingan sebagai gantinya.

## Lapisan batch: HBase

Seluruh 719.591 baris dimuat secara bulk ke `wiki_pageviews_hourly` dalam 30 detik, dan lookup satu artikel menjawab dalam kurang dari setengah detik. Desain tabel sama dengan run di Pi: row key `<judul>#<YYYYMMDDHH>`, column family `pv` berisi `desktop`, `mobile`, `total`, kompresi GZ, row bloom filter, pre-split di d, k, p, t.

| Langkah | Waktu |
| --- | --- |
| Salin TSV ke HDFS + ImportTsv (menulis HFile) | 15,4 dtk |
| completebulkload (memindahkan HFile ke region) | 2,7 dtk |
| Seluruh skrip load, termasuk pembersihan HDFS | 29,7 dtk |
| `get` satu artikel, satu jam (dingin) | 0,39 dtk |
| `scan` satu artikel, 24 jam | 0,03 dtk |
| `count` semua baris | 2,8 dtk |
| Ukuran tabel di HDFS | 7,5 MB |

Artikel contoh lookup adalah **Nurfaizi Suwandi**, artikel nyata yang paling banyak dilihat dalam rentang ini (4.043 kunjungan pada 29 Nov, setelah Halaman Utama dan tiga judul situs dewasa). Kunjungan per jamnya turun dari 455 pada 07:00 UTC 29 Nov menjadi 37 pada 20:00 UTC, lalu naik lagi pada malam hari. Pada 12:00 UTC tercatat 295 kunjungan, 284 di antaranya (96%) dari mobile.

Di seluruh rentang, Wikipedia bahasa Indonesia mendapat 1.463.470 kunjungan artikel atas 215.629 artikel berbeda; 80,7% dari mobile.

Keluaran mentah: [`hbase/hbase_load.log`](../results/cloud-2026-11-30/hbase/hbase_load.log), [`hbase/hbase_queries.out`](../results/cloud-2026-11-30/hbase/hbase_queries.out).

## Lapisan processing: Hive vs Spark SQL

Spark SQL mengalahkan Hive di setiap query, 2,2 sampai 7 kali lebih cepat, dan kedua engine memberi jawaban yang identik. Benchmark `topic10` di repo ini dijalankan tanpa perubahan, kecuali tanggal query menjadi 29 Nov 2026 (hari yang memuat 18 dari 24 jam), diatur lewat variabel lingkungan baru `TGL` di `topic10/queries.py`. Setiap query dijalankan sekali untuk pemanasan, lalu tiga kali diukur; tabel menampilkan median. 3x adalah set besar sintetis dari repo: tiga salinan data 24 jam, masing-masing digeser mundur 7 hari (2.158.773 baris, 114 MB CSV).

| Query dan tabel | Hive 1x (dtk) | Spark 1x (dtk) | Hive 3x (dtk) | Spark 3x (dtk) |
| --- | --- | --- | --- | --- |
| Q1 20 artikel teratas, CSV | 1,51 | 0,62 | 2,11 | 0,97 |
| Q1 20 artikel teratas, Parquet | 1,45 | 0,40 | 1,47 | 0,50 |
| Q2 join dengan tabel jam, Parquet | 1,26 | 0,43 | 1,65 | 0,38 |
| Q3 satu hari, berpartisi | 0,56 | 0,08 | 0,47 | 0,09 |
| Q3 satu hari, tanpa partisi | 0,55 | 0,09 | 0,58 | 0,10 |

Pengukuran lain:

- **Pemuatan.** Hive membangun tabel CSV, Parquet dan Parquet berpartisi dalam 14 detik (1x) dan 18 detik (3x). Spark menulis salinan Parquet-nya dalam 3,5 dan 4,8 detik.
- **Memori puncak (RSS).** HiveServer2 1.509 MB (selalu hidup). Spark 1.869 MB (hanya saat job berjalan).
- **Skala.** Melipatgandakan data tiga kali hampir tidak mengubah query Parquet: Spark Q1 naik dari 0,40 ke 0,50 detik, dan Q3 tetap di bawah 0,1 detik karena filter satu hari melewati hari-hari lain. Hanya scan CSV yang bertambah lama secara nyata.

Jawaban query untuk 29 Nov 2026 (identik di Hive dan Spark):

- **Q1.** Halaman Utama 34.648 kunjungan, lalu satu judul situs dewasa (19.889), Bhutan (4.394), Nurfaizi Suwandi (4.043) dan RBTV Yogyakarta (3.125).
- **Q2.** *Malam* (WIB) paling ramai dengan 494 ribu kunjungan dan 84,0% mobile; *Siang* paling banyak desktop, dengan 76,6% mobile.
- **Q3.** 517.750 baris dan 1.071.087 kunjungan pada tanggal itu.

Keluaran mentah: [`results/cloud-2026-11-30/topic10/`](../results/cloud-2026-11-30/topic10/). Seluruh run ditulis sebagai skrip di [`topic10/chain_cloud.sh`](../topic10/chain_cloud.sh).

## Lapisan real time: aliran suntingan langsung

Jalur streaming baru, ditambahkan untuk run ini, mengantar setiap suntingan Wikipedia bahasa Indonesia ke HBase sekitar 11 detik setelah terjadi. Jalur ini berjalan sekitar 23 menit pada 30 Nov 2026 (10:00 sampai 10:23 UTC) dan memproses 48.561 event perubahan dari semua wiki Wikimedia, sekitar 2.150 per menit. Aliran yang terekam ditampilkan di [dashboard Wiki Pulse](../dashboard/wiki-pulse.html).

Cara kerjanya:

1. **Kumpulkan.** Kolektor Python ([`realtime/collector.py`](../realtime/collector.py)) menjaga koneksi ke aliran EventStreams `recentchange` milik Wikimedia dan menulis baris JSON ringkas ke folder landing, satu berkas setiap 10 detik. Watchdog menyambung ulang jika aliran diam selama 20 detik.
2. **Proses.** Spark Structured Streaming ([`realtime/stream_job.py`](../realtime/stream_job.py)) mengambil berkas baru setiap 10 detik. Query pertama menghitung event, suntingan, event bot dan byte yang berubah per wiki per window 1 menit (watermark 2 menit) lalu menambahkannya ke Parquet.
3. **Sajikan.** Query kedua menyaring suntingan artikel Wikipedia bahasa Indonesia dan menulisnya ke tabel HBase `wiki_edits_rt` lewat HBase REST server. Row key `<judul>#<YYYYMMDDHHMMSS>` mengikuti pola tabel batch, jadi riwayat suntingan langsung satu artikel cukup diambil dengan satu prefix scan.

| Ukuran | Hasil |
| --- | --- |
| Micro-batch | 91, setiap 10 dtk |
| Jeda suntingan sampai HBase, event terbaru per batch | median 11,1 dtk, maks 12,2 dtk |
| Suntingan artikel bahasa Indonesia yang ditulis ke HBase | 49 (`count 'wiki_edits_rt'` = 49) |
| Tulis HBase REST per batch | median 19 ms |
| Sumber tersibuk | Wikimedia Commons, 22.370 event (46%) |
| Artikel bahasa Indonesia paling banyak disunting | Haji Sumatrabhumi, 7 suntingan |

Jeda ini hampir seluruhnya berasal dari window berkas 10 detik di kolektor ditambah trigger 10 detik; Spark dan HBase menambah jauh di bawah satu detik. Batch pertama setelah start menunjukkan 81 sampai 148 detik karena mengejar berkas yang sudah menunggu. Versi pertama kolektor sempat macet sekitar satu menit ketika koneksi aliran menggantung; watchdog memperbaikinya, dan sekitar satu menit event hilang saat restart.

Metrik per batch: [`results/cloud-2026-11-30/realtime/metrics.csv`](../results/cloud-2026-11-30/realtime/metrics.csv).

## Perbandingan dengan run di Raspberry Pi

Run di cloud bukan uji kecepatan yang setara dengan Pi: Pi memproses satu minggu penuh (5.717.607 baris, 25 sampai 31 Okt 2026), sedangkan cloud 24 jam (719.591 baris, 8 kali lebih sedikit). Kedua run sepakat pada kesimpulan: Spark SQL lebih cepat daripada Hive di setiap query, dan tabel Parquet berpartisi adalah cara tercepat menjawab pertanyaan untuk satu hari.

| Ukuran | Raspberry Pi 4, 1 minggu | Cloud, 24 jam |
| --- | --- | --- |
| Mesin | 4 core ARM, RAM 8 GB | 4 vCPU x86, RAM 15 GB |
| Baris (1x) | 5.717.607 | 719.591 |
| Pembuatan tabel Hive, 1x | sekitar 9 menit | 14 dtk |
| Hive Q1 Parquet / Spark Q1 Parquet | 18,71 / 4,44 dtk (4,2x) | 1,45 / 0,40 dtk (3,6x) |
| Hive Q2 join / Spark Q2 join | 34,51 / 5,38 dtk (6,4x) | 1,26 / 0,43 dtk (2,9x) |
| Hive Q3 berpartisi / Spark | 4,64 / 0,44 dtk (10,5x) | 0,56 / 0,08 dtk (7,0x) |
| Memori puncak Hive / Spark | 1.697 MB / 3.007 MB | 1.509 MB / 1.869 MB |

Selisih antar engine lebih kecil di cloud, terutama karena biaya tetap Hive per query (menyalakan job Tez) menjadi porsi yang lebih besar pada query yang sangat singkat.

## Batasan

- **Real time berarti suntingan, bukan kunjungan.** Wikimedia hanya menerbitkan pageview sebagai berkas per jam, sekitar satu jam terlambat. Karena itu lapisan langsung mengikuti aliran suntingan; lapisan batch bisa diperbarui setiap jam dengan mengambil dump terbaru.
- **Rentang pendek.** 24 jam dan aliran 23 menit tergolong kecil. Waktu start Tez yang tetap mendominasi pada ukuran ini, jadi selisih antar engine bisa berubah pada data yang lebih besar.
- **Dashboard adalah snapshot.** Dashboard menampilkan aliran yang terekam, bukan koneksi langsung ke HBase. Dashboard bisa diperbarui dengan memasukkan angka baru.
- **Jaringan.** Kolektor real time butuh akses keluar ke `stream.wikimedia.org`.

## Cara menjalankan ulang

Di mesin Linux baru (x86_64 atau aarch64) dengan Docker:

1. `./setup.sh && ./start.sh`, lalu ambil setiap jam dari jam awal sampai dump terbaru dengan `scripts/fetch_latest.sh "$PWD" data/tsv <YYYYMMDDHH>` (menulis satu TSV tersaring per jam), buat tabel dengan `hbase shell -n scripts/create_table.hbase`, lalu jalankan `scripts/load_pageviews.sh data/tsv`.
2. Di `topic10`: `./prepare_data.sh`, nyalakan container `apache/hive:4.2.1`, lalu jalankan `TGL=<tanggal> ./chain_cloud.sh` (atau manual: `TGL=<tanggal> python3 hive_bench.py` dan `TGL=<tanggal> ./venv/bin/python spark_bench.py data/pageviews.csv 1x`).
3. Real time: `hbase-daemon.sh start rest -p 8085`, buat tabel dengan `create 'wiki_edits_rt', 'e'` di `hbase shell`, lalu jalankan `python3 realtime/collector.py 25` dan `python realtime/stream_job.py 23` berdampingan (yang kedua dengan PySpark terpasang, misalnya `topic10/venv/bin/python`).
