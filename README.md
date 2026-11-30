# Pipeline Pembersihan & Deduplikasi Data Web Crawl (C4) dengan PySpark

Proyek akhir Big Data & Distributed Computing.
Judul: *Rekayasa Pipeline Pembersihan dan Deduplikasi Data Web Crawl atau Arsip Dokumen Publik (> 5 GB) Berbasis PySpark Serta Pengukuran Overhead Serialisasi Data*.

## Tujuan
1. Membangun pipeline PySpark (ingestion → cleaning → deduplikasi) untuk data web crawl > 5 GB.
2. Mengukur overhead serialisasi dan performa: format data (JSON vs Parquet), Python UDF vs Pandas UDF vs fungsi built-in, serializer Java vs Kryo, serta pengaruh partisi.

## Dataset
- **C4 (Colossal Clean Crawled Corpus), varian `en`** — `allenai/c4` di Hugging Face (turunan Common Crawl, lisensi ODC-BY).
- 10 shard (`c4-train.00000` s.d. `00009` dari 01024), diunzip menjadi JSON per baris.
- Field asli: `text`, `timestamp`, `url`.

## Arsitektur (lapisan data)
```
JSON mentah (7813 MB) → Bronze (Parquet) → Silver (bersih) → Gold (bersih + deduplikasi)
```

| Kolom Bronze | Tipe | Keterangan |
|---|---|---|
| doc_id | long | ID unik dokumen |
| url | string | URL asal |
| source | string | konstanta `c4-en` |
| text | string | isi dokumen |
| crawl_date | timestamp | hasil konversi field `timestamp` |
| source_file | string | file shard asal |

## Hasil ingestion & EDA (Tahap 1)

| Metrik | Nilai |
|---|---|
| Data mentah | 10 file, 7813 MB |
| Jumlah dokumen | 3.563.173 |
| Bronze Parquet (snappy) | 4724 MB |
| Partisi baca JSON / Bronze | 62 / 61 |
| Waktu tulis Bronze | 163 detik |
| Waktu scan kolom `text` (1 run) | Parquet 61,5 detik, JSON 91,6 detik |
| Null / teks kosong | 0 / 0 |
| Panjang teks (karakter) | rata-rata 2152, median 1151, p90 4619, p99 15.744, maks 183.583 |
| Rentang tanggal crawl | 18–26 April 2019 |

Statistik lengkap: `results/eda_stats.json`, `results/ingestion_timing.json`.

## Hasil cleaning (Tahap 2)

| Metrik | Nilai |
|---|---|
| Bronze → filter min 200 → filter max 20.000 | 3.563.173 → 3.410.483 → 3.388.384 (95,1% dipertahankan) |
| Pass cleaning (built-in, data penuh, 2 core Colab) | 3298 detik |
| Tulis Silver | 115,9 detik |
| Silver Parquet | 4,3 GB (kolom `text` asli tidak disertakan) |
| Verifikasi | tiga versi cleaning identik di sampel 71.811 dokumen; `word_count` dicek di 17.024 dokumen |

Statistik lengkap: `results/cleaning_stats.json`.

## Hasil deduplikasi (Tahap 3)

| Metrik | Nilai |
|---|---|
| Silver → teks unik (exact dedup) | 3.388.384 → 3.388.232 |
| Duplikat exact | 152 (0,004%); 46 kelompok, salinan terbanyak 34 |
| URL berulang | 0 |
| Waktu indeks hash / tulis Gold (data penuh) | 205 detik / 139,8 detik |
| Gold (Parquet) | 4,4 GB (+ kolom `text_hash`, `n_copies`) |
| Near-dedup (MinHashLSH, 3 domain terbesar) | 3.925 dokumen (±0,12% Gold), 2.880 pasangan, 244 dibuang |
| Validasi MinHash (duplikat sintetis) | recall 1,0 (300 dari 300) |
| Waktu MinHash | 43,8 detik (4.225 dokumen) |

Petunjuk EDA (±202 ribu duplikat) ternyata artefak galat estimasi `approx_count_distinct`; hitungan eksak menemukan 152. Near-dedup dijalankan pada subset berbasis domain dan tidak diekstrapolasikan ke seluruh korpus.

Temuan: near-duplicate yang ditemukan seluruhnya berasal dari satu domain bertemplat (`do5.b00kmedia.ru`, 244 dokumen: halaman promosi dengan kalimat yang sama dan judul yang berbeda), yang tidak tertangkap exact dedup. Angka ini bersifat kualitatif dan tidak mewakili tingkat duplikasi seluruh korpus.

## Hasil benchmark (Tahap 4)

Benchmark dijalankan pada **sampel dan fraksi data** (2%–50%), bukan data penuh, karena satu pass cleaning penuh sudah ±55 menit di 2 core Colab; hasilnya dikaitkan dengan titik data penuh dari Tahap 2–3. Waktu dalam detik (rata-rata dari 3 run, warm-up dibuang, kecuali dicatat lain). Lingkungan: Spark 3.5.3, Java 17, Python 3.13, pandas 2.2.3 (`results/benchmark_env.json`).

| Eksperimen | Hasil utama |
|---|---|
| **E1 Format data** (71.811 dokumen) | Ukuran: JSON 158,4 MB · Parquet tanpa kompresi 156,0 MB · snappy 95,7 MB · gzip 61,4 MB · **zstd 60,2 MB**. Scan `text`: JSON 2,45 s vs Parquet snappy 1,79 s / zstd 1,60 s. Scan `url`: JSON 0,75 s vs Parquet 0,25 s. Penghematan ukuran berasal dari **kompresi**, bukan format kolumnar. CSV lambat (4,05 s), tidak stabil, dan kehilangan 1 karakter saat round-trip |
| **E2 Cleaning** (17.916 dokumen) | built-in 5,79 · Python UDF 5,11 · Pandas UDF 4,60 (**tidak berbeda signifikan**, simpangan baku ±1 s) |
| **E2b Overhead serialisasi murni** (UDF identitas, 71.811 dokumen) | passthrough 0,95 · Python UDF **+2,91 s** · Pandas UDF **+1,28 s** (Pandas UDF ±2,3× lebih kecil) |
| **E2c Ukuran batch Arrow** | 500 / 10.000 / 50.000 → 4,52 / 4,30 / 4,23 s (tidak berpengaruh terukur) |
| **E3 Serializer dan cache** | Java vs Kryo: shuffle 2,67 vs 3,17 s, RDD Python 2,92 vs 2,58 s (**tidak berpengaruh**). Ukuran cache sama untuk keduanya: serialized 94,9 MB vs deserialized 149,4 MB (1,57×) |
| **E4 Strategi dedup** | Indeks hash vs `dropDuplicates`: 21,63 vs 27,85 s (10% Silver, **1,29×**) dan 49,42 vs 73,12 s (25% Silver, **1,48×**) |
| **E5 Partisi** | `shuffle.partitions` 4–256 (AQE off): 16,1–18,9 s (≤ 17%). Menulis 512 file (0,86 MB/file) 51,7 s vs 8 file 20,5 s (2,5× lebih lambat) |
| **E6 Skalabilitas** | Indeks hash linear (eksponen 1,01) dari 68 ribu sampai 3,39 juta dokumen. Cleaning di data penuh ±3× lebih lambat per dokumen daripada ekstrapolasi sampel. MinHash tumbuh lebih cepat dari linear (kemiringan lokal 1,68) |
| **E7 Baseline Penanggung jawab Pandas** | Setara/lebih cepat dari Spark di data kecil (4,95 vs 5,79 s; 16,1 vs 22,0 s), tetapi proyeksi memori data penuh **25–47 GB** vs RAM Colab 12,7 GB |

Kesimpulan singkat: desain (menghindari shuffle teks, kompresi, pemilihan level cache) berpengaruh lebih besar daripada tuning parameter (Kryo, batch Arrow, jumlah partisi shuffle). Beberapa hipotesis awal dibantah oleh data (UDF tidak lebih lambat untuk cleaning berbasis regex; Kryo tidak berpengaruh di PySpark).

Berkas hasil: `results/benchmark.csv` (semua run), `results/benchmark_summary.csv` (rata-rata, simpangan baku), `results/benchmark_env.json`.

## Status pengerjaan

| Kontributor | Pekerjaan | Status |
|---|---|---|
| 1 | Setup repository, dan README | Setup repo selesai; laporan akhir: draf tersedia di `docs/laporan.md`, tinggal finalisasi |
| 2 | Tahap 1: Ingestion & EDA | Selesai |
| 3 | Tahap 2: Cleaning | Selesai |
| 4 | Tahap 3: Deduplikasi | Selesai |
| 5 | Tahap 4: Benchmarking | Selesai |

## Struktur repo
```
├── README.md
├── notebooks/        # 01_ingestion_eda, 02_cleaning, 03_dedup, 04_benchmark
├── src/config.py     # jalur dan konfigurasi Spark bersama
├── results/          # statistik dan hasil benchmark (file kecil)
└── docs/             # laporan akhir (laporan.md) dan catatan serah terima antar tahap
```
Data (JSON/Parquet) **tidak** disimpan di repo.

## Cara menjalankan (Google Colab)
1. Pasang dependensi: `pip install pyspark==3.5.3 huggingface_hub` (Tahap 4 juga memakai `pandas`, `pyarrow`, `psutil`).
2. Jalankan notebook berurutan dari `01_ingestion_eda`.
3. Cadangkan hasil antar tahap ke Google Drive (`/content/drive/MyDrive/bigdata_c4`).
4. Pandas UDF (Tahap 2 dan 4) memerlukan flag JVM `--add-opens=java.base/java.nio=ALL-UNNAMED` pada Java 21 (sudah ada di konfigurasi Spark pada notebook); Tahap 4 dijalankan dengan Java 17.

## Kontributor

| No | Nama | Nim | Peran |
|---|---|---|---|
| 1 | [Firmayanti] | 231011054 | Setup repository, dan README |
| 2 | [Alfira Zalsabila] | 221011110 | Ingestion & EDA |
| 3 | [Mutiah Zayatul Jannah] | 2231011064 | Cleaning |
| 4 | [Nabilah Harum Nurfadila] | 231011042 | Deduplikasi |
| 5 | [fadhiya muthia annisa] | 221011004 | Benchmarking |