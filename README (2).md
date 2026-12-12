# Analisis Big Data Keterlambatan Penerbangan Amerika Serikat 2015

Proyek UAS Analisis Big Data menggunakan Hadoop HDFS, YARN MapReduce, dan Apache Spark untuk menganalisis pola serta faktor keterlambatan penerbangan Amerika Serikat tahun 2015. Hasil analisis disimpan di HDFS dalam format Parquet, diekspor ke CSV, lalu divisualisasikan dengan Jupyter Notebook dan Streamlit. Jalur bonus memutar ulang data historis melalui Kafka, Spark Structured Streaming, dan Cassandra.

## 1. Pertanyaan bisnis

1. Maskapai mana yang memiliki tingkat ketepatan waktu kedatangan tertinggi dan terendah?
2. Bagaimana tren keterlambatan penerbangan sepanjang tahun 2015?
3. Rute penerbangan mana yang memiliki tingkat keterlambatan tertinggi?
4. Faktor apa yang memberikan kontribusi menit keterlambatan terbesar?

## 2. Dataset

Sumber: U.S. Department of Transportation (Bureau of Transportation Statistics), [2015 Flight Delays and Cancellations — Kaggle](https://www.kaggle.com/datasets/usdot/flight-delays).

Dataset tersedia dengan lisensi **CC0 (Public Domain)** sebagaimana tercantum di Kaggle. Kelompok mengunduh dataset pada **5 Desember 2026**.

| File | Baris data | Kolom | Ukuran (byte) |
|---|---:|---:|---:|
| flights.csv | 5.819.079 | 31 | 592.406.591 |
| airlines.csv | 14 | 2 | 359 |
| airports.csv | 322 | 7 | 23.867 |

Unduh dataset dari Kaggle. Dari folder utama repositori, buat folder `data/` bila belum tersedia, lalu tempatkan `flights.csv`, `airlines.csv`, dan `airports.csv` di dalamnya. Jika dua CSV referensi sudah tersedia di repositori, cukup tambahkan `flights.csv`. Dataset asli digunakan tanpa menggandakan baris.

## 3. Arsitektur

```mermaid
flowchart TD
    A[Dataset CSV] --> B[HDFS: data mentah]
    B --> C[YARN MapReduce: hitung penerbangan per maskapai]
    B --> D[Spark: kualitas data dan preprocessing]
    C --> E[HDFS: hasil MapReduce]
    D --> F[HDFS: Parquet bersih]
    F --> G[Spark DataFrame dan Spark SQL]
    G --> H[HDFS: empat hasil Parquet]
    H --> I[Ekspor CSV]
    I --> J[Jupyter Notebook]
    I --> K[Streamlit Dashboard]
```

Hadoop 3.4.2 (NameNode, DataNode, ResourceManager, NodeManager) dan Spark 3.5.9 (Master, Worker) berjalan dalam satu jaringan Docker Compose. HDFS menggunakan satu replika dan named volume untuk metadata dan blok data. Spark berjalan dalam mode standalone. YARN menjadwalkan job MapReduce. Jupyter dan Streamlit menampilkan hasil ekspor CSV melalui Python di komputer host.

Profil Compose `streaming` mengaktifkan jalur bonus. Kafka menerima data historis dalam format JSON Lines. Spark mengelompokkan event per maskapai dan jendela satu menit, menulis ringkasan ke Cassandra, dan menyimpan checkpoint di HDFS.

```mermaid
flowchart LR
    A["Replay JSON Lines"] --> B["Kafka"]
    B --> C["Spark Structured Streaming"]
    C --> D["Cassandra"]
    C --> E["Checkpoint HDFS"]
```

## 4. Struktur repositori

```text
UAS/
├── docker-compose.yml
├── config                    # File konfigurasi Hadoop (bukan folder)
├── .gitignore
├── README.md
├── data/                     # CSV asli, diunduh terpisah
├── mapreduce/
│   ├── mapper.awk
│   └── reducer.awk
├── jobs/
│   ├── 01_check_data.py
│   ├── 02_data_quality.py
│   ├── 03_preprocess.py
│   ├── 04_airline_analysis.py
│   ├── 05_monthly_analysis.py
│   ├── 06_route_analysis.py
│   ├── 07_delay_cause_analysis.py
│   └── 08_export_dashboard.py
├── streaming/
│   ├── 01_prepare_events     # Skrip Python pembuat lima file JSON Lines
│   ├── 02_streaming_analysis.py
│   ├── schema.cql
│   └── events/
├── dashboard/
│   ├── app.py
│   └── requirements.txt
├── flight_analysis.ipynb
├── output/                   # Hasil ekspor serta grafik
└── docs/                     # Dokumentasi dan bukti eksekusi
```

## 5. Persiapan lingkungan

- Windows dengan WSL 2 dan Docker Desktop, atau Docker Engine dengan plugin Compose pada Linux.
- Python 3.10 atau versi yang kompatibel untuk visualisasi pada host.
- Disarankan RAM 16 GB untuk konfigurasi proyek ini dan ruang disk kosong minimal 20 GB.
- Pengujian proyek dilakukan dengan Docker yang memiliki alokasi sekitar 10 GB RAM dan 8 logical CPU. Spark worker menggunakan 2 core dan 2 GB memori; executor job menggunakan 1 GB.

Perintah berikut menggunakan PowerShell. Jalankan dari folder utama repositori yang berisi `docker-compose.yml`.

```powershell
docker --version
docker compose version
docker compose config --quiet
```

## 6. Menjalankan cluster

**Instalasi pertama pada mesin baru saja:** inisialisasi izin named volume sebelum menjalankan layanan.

```powershell
docker compose run --rm --no-deps --user root --entrypoint chown namenode hadoop:users /tmp/hadoop-hadoop/dfs
docker compose run --rm --no-deps --user root --entrypoint chown datanode hadoop:users /tmp/hadoop-hadoop/dfs
```

Jalankan atau hidupkan kembali cluster:

```powershell
docker compose up -d
docker compose ps
```

Tunggu sampai seluruh layanan aktif, lalu verifikasi:

```powershell
docker compose exec namenode hdfs dfsadmin -report
docker compose exec namenode hdfs dfsadmin -safemode get
docker compose exec resourcemanager yarn node -list
```

HDFS harus memiliki satu DataNode aktif dan safe mode OFF. YARN harus memiliki satu NodeManager aktif. Spark Master harus memiliki satu worker aktif.

Buka alamat berikut dari komputer yang menjalankan klaster setelah layanan terkait berstatus `Up`.

| Antarmuka | Alamat |
|---|---|
| NameNode HDFS | http://localhost:19870 |
| YARN ResourceManager | http://localhost:18088 |
| Spark Master | http://localhost:18080 |
| Spark Worker | http://localhost:18081 |

Jika port bentrok, ubah hanya port host di Compose, bukan port internal layanan.

## 7. Memuat dataset ke HDFS

Folder `data/` di host terpasang pada `/data` di NameNode. Pada pipeline baru, lakukan:

```powershell
docker compose exec namenode hdfs dfs -mkdir -p /data/raw
docker compose exec namenode hdfs dfs -put /data/flights.csv /data/airlines.csv /data/airports.csv /data/raw/
docker compose exec namenode hdfs dfs -ls -h /data/raw
```

Jika ketiga file sudah terdapat di HDFS dengan ukuran yang benar, lewati perintah put. Jangan menghapus data hanya untuk menjalankan ulang demo.

## 8. Hadoop MapReduce

Mapper AWK mengambil kode maskapai dari kolom kelima dan mengeluarkan pasangan `kode<TAB>1`. Reducer menjumlahkan seluruh hitungan per maskapai. AWK digunakan karena Python tidak tersedia di image NodeManager yang dipakai.

```powershell
docker compose cp ./mapreduce/mapper.awk namenode:/tmp/mapper.awk
docker compose cp ./mapreduce/reducer.awk namenode:/tmp/reducer.awk
docker compose exec namenode hadoop jar /opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-3.4.2.jar -D mapreduce.job.reduces=1 -files file:///tmp/mapper.awk,file:///tmp/reducer.awk -mapper "awk -f mapper.awk" -combiner "awk -f reducer.awk" -reducer "awk -f reducer.awk" -input /data/raw/flights.csv -output /data/mapreduce/airline_count
docker compose exec namenode hdfs dfs -cat /data/mapreduce/airline_count/part-*
```

Hasil yang diharapkan: 14 kode maskapai dengan total 5.819.079 record. Untuk demo ulang pada cluster yang sudah berisi hasil, gunakan perintah cat atau ganti direktori output MapReduce dengan lokasi baru. Jangan menimpa hasil lama.

## 9. Pemrosesan batch dengan Apache Spark

Pada pipeline baru jalankan job berikut secara berurutan. Setiap job dijalankan terpisah untuk menyesuaikan penggunaan RAM.

```powershell
$jobs = @(
    "01_check_data.py",
    "02_data_quality.py",
    "03_preprocess.py",
    "04_airline_analysis.py",
    "05_monthly_analysis.py",
    "06_route_analysis.py",
    "07_delay_cause_analysis.py",
    "08_export_dashboard.py"
)
foreach ($job in $jobs) {
    docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --driver-memory 768m --executor-memory 1g --executor-cores 2 --total-executor-cores 2 --conf spark.driver.host=spark-master "/opt/spark/jobs/$job"
    if ($LASTEXITCODE -ne 0) { throw "Job $job gagal. Periksa log sebelum melanjutkan." }
}
```

Job 03–07 menggunakan mode `errorifexists` agar hasil sebelumnya tetap tersimpan. Untuk klaster dengan hasil batch lama yang lengkap, periksa direktori `/data/analytics`. Jika baru ada `monthly_delay`, ubah daftar `$jobs` pada blok di atas menjadi `@("05_monthly_analysis.py", "08_export_dashboard.py")`. Job 05 akan membuat `monthly_delay_v2` dan job 08 akan mengekspornya. Jika keempat hasil analisis sudah tersedia, termasuk `monthly_delay_v2`, gunakan `@("08_export_dashboard.py")` untuk ekspor ulang.

| Job | Tujuan | Output |
|---|---|---|
| 01 | Verifikasi volume dan skema | Terminal |
| 02 | Missing value, validasi numerik, tanggal, status, dan aturan domain | Terminal |
| 03 | Dedup, transformasi tipe, tanggal, partisi per bulan | `/data/processed/flights_clean` |
| 04 | Ketepatan waktu maskapai (DataFrame) | `/data/analytics/airline_performance` |
| 05 | Tren bulanan (Spark SQL) | `/data/analytics/monthly_delay_v2` |
| 06 | Analisis rute (DataFrame) | `/data/analytics/route_delay` |
| 07 | Kontribusi penyebab (DataFrame) | `/data/analytics/delay_causes` |
| 08 | Ekspor empat ringkasan Parquet menjadi CSV | `/tmp/flight-dashboard` pada Spark Master |

Periksa penyimpanan HDFS:

```powershell
docker compose exec namenode hdfs dfs -ls /data/processed/flights_clean
docker compose exec namenode hdfs dfs -ls /data/analytics
```

### Ketentuan preprocessing dan definisi metrik

- Baris yang sepenuhnya identik dihapus dengan dropDuplicates. Data ini memiliki 5.819.079 baris sebelum dan sesudah preprocessing.
- Kolom numerik dikonversi menjadi integer, kode bandara tetap string, dan tanggal dibentuk dari YEAR, MONTH, DAY.
- Nilai kosong dipertahankan ketika bermakna sebagai informasi tidak tersedia atau tidak berlaku. Tidak mengisi seluruh missing value dengan nol.
- Kedatangan valid: tidak dibatalkan, tidak dialihkan, dan ARRIVAL_DELAY tersedia.
- Terlambat: ARRIVAL_DELAY >= 15 menit pada kedatangan valid. Ketepatan waktu = 100% dikurangi tingkat keterlambatan. Delay negatif adalah kedatangan/keberangkatan lebih awal, bukan otomatis data rusak.
- Pada hasil bulanan, `TOTAL_FLIGHTS` mencakup semua record dalam bulan tersebut. `VALID_ARRIVALS` adalah penyebut tingkat keterlambatan. Jumlah `TOTAL_FLIGHTS` dari 12 bulan harus mencapai 5.819.079.
- Rata-rata keterlambatan memasukkan seluruh kedatangan valid, termasuk nilai negatif.
- Persentase penyebab adalah proporsi menit masing-masing faktor terhadap seluruh menit penyebab yang dicatat.

## 10. Visualisasi

Ekspor hasil job 08 ke folder lokal (jalankan setelah job 08):

```powershell
New-Item -ItemType Directory -Force ./output/flight-dashboard | Out-Null
docker compose cp spark-master:/tmp/flight-dashboard/. ./output/flight-dashboard/
python -m pip install -r dashboard/requirements.txt
python -m pip install notebook matplotlib
```

Empat file CSV harus tersedia di `output/flight-dashboard/`.

**Jupyter Notebook**

```powershell
python -m notebook
```

Buka `flight_analysis.ipynb`, pilih Python 3, lalu Run All Cells. Empat grafik disimpan di `output/jupyter_charts/`.

**Dashboard Streamlit**

```powershell
python -m streamlit run dashboard/app.py
```

Buka http://localhost:8501. Dashboard memiliki empat tab analisis. Jupyter dan Streamlit menggunakan CSV yang sama, sehingga tidak melakukan pengolahan ulang dataset mentah.

## 11. Hasil utama

| Indikator | Nilai |
|---|---:|
| Total record penerbangan | 5.819.079 |
| Penerbangan dibatalkan | 89.884 |
| Penerbangan dialihkan | 15.187 |
| Kedatangan valid | 5.714.008 |
| Kedatangan terlambat | 1.063.439 |
| Tingkat keterlambatan | 18,61% |
| Tingkat ketepatan waktu | 81,39% |

- Hawaiian Airlines memiliki ketepatan waktu tertinggi (88,67%), sedangkan Spirit Air Lines terendah (70,29%).
- Juni memiliki tingkat keterlambatan tertinggi (23,48%); Oktober terendah (12,44%).
- LGA → CMH memiliki tingkat keterlambatan tertinggi (33,59%) dalam kelompok rute yang kedua kode bandaranya cocok dengan referensi dan memiliki minimal 1.000 kedatangan valid.
- Late Aircraft memiliki kontribusi menit keterlambatan terbesar (39,84%), diikuti Airline (32,20%).

### Keterbatasan

Sebanyak 482.878 kedatangan valid pada Oktober memakai kode bandara numerik yang tidak cocok dengan referensi IATA pada airports.csv. Pencocokan nama bandara asal dan tujuan mencakup 5.231.130 dari 5.714.008 kedatangan valid (91,55%). Peringkat rute memakai rute terpetakan dari 11 bulan selain Oktober yang memiliki setidaknya 1.000 kedatangan valid per rute. Seluruh agregasi rute tersedia di Parquet. Analisis maskapai, bulanan, dan penyebab tetap menggunakan semua bulan sesuai filter masing-masing. Analisis bersifat deskriptif atas data historis 2015, bukan prediksi atau bukti kausal. Klaster pada proyek ini bersifat lokal dengan satu DataNode dan satu Spark worker.

## 12. Reproduksibilitas dan penghentian

Periksa hasil di antarmuka Hadoop/Spark dan simpan bukti eksekusi di docs/. `flights.csv` disiapkan dari sumber Kaggle. Data bersih, ringkasan batch, CSV dashboard, dan grafik dapat dibuat ulang dengan langkah di atas.

Hentikan cluster tanpa menghapus data:

```powershell
docker compose stop
```

Untuk melanjutkan, jalankan `docker compose up -d`. **Jangan menjalankan docker compose down -v**, karena opsi tersebut menghapus named volume HDFS beserta data yang tersimpan.

## 13. Bonus Kafka dan Cassandra


Jalankan demo ini setelah menyiapkan HDFS dan jalur batch. Docker Compose menggunakan Kafka 3.9.1 dan Cassandra 4.1.12. Lima file di `streaming/events/` berisi 100.000 event unik dari data historis 1–7 Januari 2015. Jika file belum ada, jalankan `python streaming/01_prepare_events` di PowerShell dengan `data/flights.csv` tersedia.

Job memakai jadwal keberangkatan lokal sebagai waktu event simulasi dan merangkum keterlambatan kedatangan per maskapai per menit. Cassandra mengelompokkan ringkasan berdasarkan pasangan maskapai dan tanggal, lalu mengurutkannya menurut awal jendela. Checkpoint Spark ada di HDFS.

### Siapkan broker, topic, dan tabel

Jalankan dari folder proyek. Jika perlu menghemat RAM, hentikan YARN setelah demo MapReduce dengan `docker compose stop resourcemanager nodemanager`. Spark standalone tetap menggunakan Spark Master, Spark Worker, dan HDFS.

```powershell
docker compose --profile streaming config --quiet
docker compose --profile streaming up -d namenode datanode spark-master spark-worker kafka cassandra
docker compose exec namenode hdfs dfsadmin -safemode get
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list
docker compose exec cassandra nodetool status
```

Tunggu sampai HDFS keluar dari safe mode, perintah Kafka berhasil, dan Cassandra menampilkan status `UN`. Lalu siapkan topic dan tabel.

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic flight-events --partitions 2 --replication-factor 1
docker compose exec cassandra cqlsh -f /opt/uas/schema.cql
docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic flight-events
```

Untuk demo pertama, offset akhir kedua partisi harus 0. Pada demo yang pernah berjalan, pertahankan topic, tabel, dan checkpoint sebagai satu kesatuan. Menjalankan ulang job dengan checkpoint yang sama akan melanjutkan pembacaan dari offset terakhir. Pengiriman ulang file akan menambah jumlah event.

### Terminal A untuk Spark Structured Streaming

Pengunduhan konektor pada eksekusi pertama membutuhkan akses internet dari container.

```powershell
$packages = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.9,com.datastax.spark:spark-cassandra-connector_2.12:3.5.1"
docker compose exec spark-master /opt/spark/bin/spark-submit `
    --master spark://spark-master:7077 `
    --driver-memory 768m --executor-memory 1g `
    --executor-cores 1 --total-executor-cores 1 `
    --conf spark.driver.host=spark-master --conf spark.jars.ivy=/tmp/.ivy2 `
    --packages $packages /opt/spark/streaming/02_streaming_analysis.py
```

Tunggu log `STREAMING READY`. Biarkan Terminal A terbuka saat mengirim event.

### Terminal B untuk mengirim dan memeriksa event

Blok berikut ditujukan untuk pengiriman pertama. Offset akhir diperiksa terlebih dahulu untuk mencegah pengiriman ulang jika topic sudah pernah menerima event.

```powershell
$offsets = docker compose exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic flight-events
if ($LASTEXITCODE -ne 0 -or @($offsets).Count -ne 2 -or ($offsets | Where-Object { $_ -notmatch '^flight-events:[01]:0$' })) {
    throw "Topic belum siap atau sudah menerima event. Periksa offset sebelum mengirim."
}

foreach ($part in 1..5) {
    $name = "flight_events_{0:00}.jsonl" -f $part
    Write-Host "Mengirim $name"
    docker compose exec -T kafka sh -ec "/opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic flight-events --producer-property acks=all < /events/$name"
    if ($LASTEXITCODE -ne 0) { throw "Pengiriman $name gagal. Periksa offset dan log." }
    Start-Sleep -Seconds 5
}

docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic flight-events
```

Jumlahkan offset akhir kedua partisi. Untuk topic yang berawal dari offset 0, hasilnya harus 100.000. Setelah Spark selesai memproses semua event, jalankan kueri berikut.

```powershell
docker compose exec cassandra cqlsh --request-timeout=60 -e "SELECT COUNT(*) AS windows, SUM(total_flights) AS events, SUM(delayed_flights) AS delayed FROM flight_uas.delay_per_minute"
docker compose exec cassandra cqlsh -e "SELECT window_start, total_flights, delayed_flights, avg_delay_minutes, delay_rate FROM flight_uas.delay_per_minute WHERE airline = 'WN' AND flight_date = '2015-01-01' AND window_start = '2015-01-01T18:30:00+0000'"
```

| Pemeriksaan | Hasil yang diharapkan dari lima JSONL |
|---|---:|
| Ringkasan per maskapai per menit | 31.270 |
| Event yang dirangkum | 100.000 |
| Kedatangan terlambat | 35.399 |
| Sampel WN pada 1 Januari pukul 18.30 | 29 penerbangan, 16 terlambat, rata-rata 33,41 menit, tingkat keterlambatan 55,17% |

Pada uji kelompok, offset akhir Kafka adalah 48.872 dan 51.128, sehingga total pesan yang diterima mencapai 100.000. Untuk membuktikan pemrosesan selesai, cocokkan hasil kueri Cassandra dengan patokan dari JSON Lines di atas. Pada video, tampilkan offset Kafka, batch Spark yang selesai, dan hasil kueri Cassandra. Setelah hasilnya cocok, tekan Ctrl+C di Terminal A untuk menghentikan job dan gunakan `docker compose --profile streaming stop kafka cassandra` jika ingin menghentikan kedua layanan. Untuk mengaktifkan kembali YARN, jalankan `docker compose up -d resourcemanager nodemanager`.

## 14. Referensi

- [Dataset Kaggle — 2015 Flight Delays and Cancellations](https://www.kaggle.com/datasets/usdot/flight-delays)
- [Apache Hadoop](https://hadoop.apache.org/)
- [Apache Spark](https://spark.apache.org/)
- [Integrasi Kafka untuk Spark Structured Streaming 3.5.9](https://spark.apache.org/docs/3.5.9/structured-streaming-kafka-integration.html)
- [Apache Spark Cassandra Connector](https://github.com/apache/cassandra-spark-connector)
- [Docker Compose](https://docs.docker.com/compose/)
- [Jupyter](https://jupyter.org/)
- [Streamlit](https://streamlit.io/)
