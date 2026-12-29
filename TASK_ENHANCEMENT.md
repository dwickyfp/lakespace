# TASK_ENHANCEMENT: pekerjaan yang belum selesai dan yang perlu direview

Daftar ini mengumpulkan semua pekerjaan LakeSpace yang belum selesai, yang
ditunda, dan yang perlu direview atau diputuskan Wave. Status per
**29 Desember 2026**, dibaca dari `main` di `d88ebaa`, pull request dan issue
yang terbuka di GitHub, dokumen arsitektur di repo, serta catatan kerja tiap
thread LakeSpace.

Cara membaca:

- `- [ ]` belum dikerjakan, `- [x]` sudah selesai (dicantumkan hanya kalau
  membantu konteks).
- REV-1 sampai REV-13 mencatat keputusan. Implementasi dan hasil tes
  punya status terpisah.
- Tiap butir punya ID (misalnya `PERF-3`) supaya bisa dirujuk di PR dan chat.
- Angka benchmark selalu menyebut run atau PR asalnya. Angka tanpa run adalah
  perkiraan dan ditulis sebagai perkiraan.

Cara memperbarui: centang langkah di PR yang menyelesaikannya, tulis nomor PR
di kolom status, dan hapus butir yang sudah selesai seluruhnya. Sumber yang
lebih rinci tetap pemiliknya:
[PERFORMANCE_HISTORY](docs/architecture/native-engine/PERFORMANCE_HISTORY.md),
[ADAPTIVE_ENGINE_REVIEW](docs/architecture/native-engine/ADAPTIVE_ENGINE_REVIEW.md),
[DELIVERY_STATUS_AND_QA_BACKLOG](docs/architecture/production-refactor/DELIVERY_STATUS_AND_QA_BACKLOG.md)
dan [FEATURE_QA.csv](docs/architecture/production-refactor/FEATURE_QA.csv).

## Ditahan sejak 29 Desember 2026 19.49 WIB (permintaan Wave)

Wave meminta semua pekerjaan ditahan ("Tahan semua dulu", 29 Desember 19.49
WIB). Tidak ada sesi yang melanjutkan sampai Wave memintanya lagi. Posisi
terakhir tiap pekerjaan, dibaca dari GitHub dan thread masing-masing sekitar
19.50 WIB:

| Pekerjaan | Berhenti di | Langkah berikutnya saat dilanjutkan |
|---|---|---|
| [#882](https://github.com/dwickyfp/lakespace/pull/882) stabilitas inti lanjutan | Draft, head fb77f04. Tes `vended::executors_load_their_own_vended_credentials` sempat gagal (2 pemuatan kredensial untuk 4 file); sebabnya tabel tertinggal di cache proses, tes dan jalur iceberg-rust sudah diperbaiki dan main (termasuk #875) sudah digabung. CI di head ini belum selesai saat ditahan (stack gates dan TPC-H SF1 masih berjalan) | Cek hasil CI di fb77f04; merge kalau semua hijau. Perubahan io_cache (drop_blocks, forget, EXPIRE tidak mengosongkan cache) siap di lokal sesi stabilitas, belum di-push; PR baru setelah #882 merge |
| [#893](https://github.com/dwickyfp/lakespace/pull/893) read path fase 1 | Draft, head b8fff1d, CI hijau untuk planning lebih murah, filter di bentuk ringkas dan cache plan. Belum digabung dengan main sejak #875 merge | Merge main; kerjakan request cold digabung sampai 8 MiB plus prefetch; dokumen; satu benchmark fase (SF1 A/B, SF5 TPC-H dan SSB, warm dan cold) |
| [#901](https://github.com/dwickyfp/lakespace/pull/901) isi ulang cache setelah compaction | Draft, head 82e99ee. Cek lokal lolos (fmt, clippy, tes lib). CI: 9 lolos, TPC-H SF1 masih berjalan saat ditahan. Belum diukur: TPC-H dan SSB tidak menjalankan compaction, dan belum ada tes stack dengan disk tier aktif | Cek hasil CI; merge kalau hijau; tambahkan tes stack compaction dengan disk tier |
| I9 SLA kesegaran data | Belum ada PR. Sudah ditulis di sesi riset fitur: `ALTER TABLE SET FRESHNESS`, `SHOW FRESHNESS`, `information_schema.table_freshness`, migrasi gateway 0046, cek commit terakhir dan satu pesan saat terlambat (terkompilasi). Sedang menulis tes saat ditahan; kode belum di-push | Selesaikan tes (hak akses, tabel tanpa commit, target berubah, tanpa duplikat antar gateway), dokumentasi, PR |
| Benchmark akhir | Selesai dan dirangkum: SF1 run 52476868434, SF5 run 52501400143 (lihat PERF-1) | Benchmark berikutnya di atas main dengan #875, lalu setelah #893 |

Sudah di main hari ini: #875 (disk tier), #897 (SHOW PIPELINE EVENTS),
#899 (tes Monaco dan docs AI_EMBED), #900 (antrean benchmark), #902.

## Isi

1. [Keputusan teknis 30 Desember 2026](#1-keputusan-teknis-30-desember-2026)
2. [Pull request yang masih terbuka](#2-pull-request-yang-masih-terbuka)
3. [Performa](#3-performa)
4. [Fitur, menurut tahap riset](#4-fitur-menurut-tahap-riset)
5. [Batas fitur yang sudah ada](#5-batas-fitur-yang-sudah-ada)
6. [Stabilitas, tes dan QA](#6-stabilitas-tes-dan-qa)
7. [Operasi, upgrade dan deployment](#7-operasi-upgrade-dan-deployment)
8. [Dokumentasi](#8-dokumentasi)
9. [Rebrand](#9-rebrand)

---

## 1. Keputusan teknis 30 Desember 2026

Pemilik mendelegasikan keputusan berikut pada 30 Desember 2026 WIB.
Tujuannya menjaga kebenaran hasil dan batas akses saat mempercepat kueri.

| ID | Keputusan dan batas penerapan | Detail |
|---|---|---|
| REV-1 | Setujui cache #893 setelah otorisasi dan pemeriksaan snapshot untuk setiap statement. Buang plan saat gagal atau dibatalkan. | [PR-2](#pr-2-893-read-path-fase-1) |
| REV-2 | Pertahankan 16 GiB per proses cache. Satu gateway dan dua executor di satu host perlu hingga 48 GiB untuk blok data. Turunkan batas per proses bila disk terbatas. | [PR-4](#pr-4-875-disk-tier-foyer-aktif-secara-default), [OPS-6](#ops-6-ukuran-disk-cache-data-per-host) |
| REV-3 | Mulai setelah I9 lulus. Uji dulu dengan server SMTP lokal penampung pesan. Produksi tetap nonaktif sampai operator mengatur relay TLS dan daftar penerima. | [FEAT-2](#feat-2-notifikasi-email-lewat-smtp) |
| REV-4 | Izinkan rewrite hanya untuk plan yang setara persis dengan sumber, snapshot dan kebijakan yang sama. Periksa akses ke sumber dan MV. Gunakan plan awal bila MV terlambat atau bukti tidak lengkap. | [FEAT-27](#feat-27-rewrite-query-ke-materialized-view) |
| REV-5 | Prototipe berurutan dengan USearch untuk ANN, GeoArrow untuk geometri dan OpenSandbox untuk Python UDF dalam batch Arrow. Periksa lisensi, kompatibilitas, isolasi dan biaya sebelum menambah dependensi produksi. | [FEAT-24](#feat-24-tipe-vector-dan-indeks-ann) s.d. [FEAT-26](#feat-26-python-udf) |
| REV-6 | Jalankan setelah hasil satu host benar dan stabil, saat tersedia dua host uji terisolasi atau lebih. Uji kegagalan executor dan pemulihan sebelum klaim HA. | [STAB-5](#stab-5-tes-terdistribusi-multi-host) |
| REV-7 | Pertahankan kolom internal `lakespace$` pada target fisik. Publikasikan hanya proyeksi kolom bisnis melalui akses yang tunduk pada kebijakan. Pembaca Iceberg langsung masih bisa melihat kolom internal. | [LIM-1](#lim-1-stream-pipeline) |
| REV-8 | Gunakan `CLEAN_SOURCE` hanya dengan persetujuan eksplisit untuk folder eksklusif. Biarkan nonaktif pada sumber bersama karena semua pembaca terkena dampaknya. | [LIM-2](#lim-2-auto-loader) |
| REV-9 | Pertahankan retensi otomatis dari tabel, lalu schema, lalu satu hari. Lindungi pin dan konsumen. Pembersihan orphan tetap manual. | [LIM-3](#lim-3-perawatan-tabel-otomatis) |
| REV-10 | Pertahankan Java di CI sebagai pembaca pembanding Iceberg. Engine produksi tetap Rust. | [STAB-9](#stab-9-oracle-iceberg-java-di-ci) |
| REV-11 | Terima batas 4,2 MB untuk versi dependensi #886. Pertahankan pemeriksaan CI dan ukur setiap kenaikan. | [OPS-8](#ops-8-batas-ukuran-bundle-frontend) |
| REV-12 | Terima [laporan SF1 historis W5 R14](docs/architecture/native-engine/BASELINE.md#w5-r14-sign-off) setelah verifikasi log asli. Gerbang produksi M6 tetap terbuka. | [STAB-8](#stab-8-gerbang-m6-dan-benchmark-bertanda-tangan-w5-r14) |
| REV-13 | Syarat klaim SF5 pada dua run terpisah dengan 22/22 jawaban benar di setiap run. Rasio native dibagi LakeSpace harus memiliki geomean warm di atas 1,5×. Geomean cold dan rasio total cold minimal 1×. | [PERF-1](#perf-1-benchmark-akhir-sf1-dan-sf5) |

---

## 2. Pull request yang masih terbuka

Status awal dari 29 Desember 2026. Periksa run pada commit terakhir sebelum merge.

| PR | Judul | Status |
|---|---|---|
| [#897](https://github.com/dwickyfp/lakespace/pull/897) | SHOW PIPELINE EVENTS (riset I10) | Di-merge ke main 29 Desember |
| [#893](https://github.com/dwickyfp/lakespace/pull/893) | Read path fase 1 | Perubahan cold dan laporan rasio SF5 di 110dd399. Run 52583138196 dan 52583138238 |
| [#882](https://github.com/dwickyfp/lakespace/pull/882) | Stabilitas inti lanjutan | Draft; sinkron dengan main, CI di fb77f04 belum selesai saat ditahan |
| [#901](https://github.com/dwickyfp/lakespace/pull/901) | Isi ulang cache setelah compaction | Draft; CI belum selesai saat ditahan |
| [#875](https://github.com/dwickyfp/lakespace/pull/875) | Disk tier foyer aktif secara default | Di-merge ke main 29 Desember (51edcddd3) |

### PR-1: #897 SHOW PIPELINE EVENTS

Apa: satu daftar event pipeline (run task, pipe, alert, load, refresh dynamic
table dan stream pipeline, pengiriman notifikasi) lewat
`SHOW PIPELINE EVENTS` dan `information_schema.pipeline_events`.

- [x] Job Frontend: penyebab timeout diperbaiki di #899, main digabung ke branch
- [x] Semua pemeriksaan hijau, di-merge ke main
- [ ] Perbarui baris I10 di dokumen riset fitur

### PR-2: #893 read path fase 1

Apa: planning lebih murah (memo objek per statement, cache tabel REST 1 jam),
filter per conjunct di bentuk ringkas, dan cache plan. Diukur informal di SF1
warm: planning 501 → 431 ms, total 1758 → 1625 ms; filter split 1515 → 1478 ms;
cache plan 333 → 227 ms planning per pass, jawaban 22/22 sama.

- [x] Planning lebih murah, filter split, cache plan; CI hijau
- [x] REV-1 — Review kunci dan aturan akses selesai untuk #893. Otorisasi tetap berjalan pada setiap statement.
- [x] #893 menggabungkan blok cold sampai 8 MiB dan membaca satu rentang berikutnya secara paralel. Prefetch row group tetap aktif.
- [ ] Ukur ulang throughput RustFS per ukuran request (sudah RustFS 1.1.0) sebelum memilih ukuran gabungan
- [ ] Satu benchmark di akhir fase: SF1 A/B di run yang sama, SF5 TPC-H dan SSB, warm dan cold, tabel per query dan ringkasan
- [x] Entri desain fase 1 di PERFORMANCE_HISTORY dan DATA_CACHE_DESIGN pada #893. Catat hasil setelah benchmark.
- [ ] Merge saat CI hijau

### PR-3: #882 stabilitas inti lanjutan

Apa: kredensial S3 per file (tidak kedaluwarsa di tengah partisi panjang),
job Ballista dibatalkan saat statement dibatalkan, sapuan file shuffle
executor (TTL 24 jam, tiap 1 jam), CHANGES tidak disimpan dua kali di memori,
dan pembacaan by-name menolak file yang field id-nya berbeda.

- [x] Sinkron dengan main dan perbaiki tes kredensial per file (fb77f04)
- [ ] Tunggu CI di fb77f04
- [ ] Tambah tes yang membatalkan statement terdistribusi pada cluster Ballista hidup (sekarang hanya dicek lewat kompilasi dan review)
- [ ] Merge saat semua hijau
- [ ] Setelah #875 merge: invalidasi cache di bawah mutex indeks global dan EXPIRE yang mengusir seluruh tabel (lihat [STAB-1](#stab-1-sisa-temuan-audit-stabilitas))

### PR-4: #875 disk tier foyer aktif secara default

Apa: blok data yang diusir dari memori disimpan di disk lokal sampai 16 GiB,
terenkripsi AES-256-GCM, dengan antrean dibatasi byte, 1–4 thread penyegel,
flusher sampai 4 dan baca disk paralel. Hasil benchmark PR ini (run
52310782374, SF5, 3 trial): cache on 7,33/8,20/8,34 dtk vs StarRocks native
7,37/8,88/9,29 dtk; SSB SF5 cache 7,43 dtk (sebelumnya 12,1) vs DuckDB
Parquet 7,83 dtk.

- [x] CI hijau setelah merge main terakhir
- [x] REV-2 — Anggarkan 16 GiB untuk setiap proses cache di host.
- [x] Sinkron dengan main, tandai ready dan merge (51edcddd3)
- [x] Sesudah merge, beri tahu thread read path (#893) dan stabilitas (#882) karena keduanya menunggu

---

## 3. Performa

Posisi terakhir yang terukur, dari run final #870 di host cloud 4 vCPU
(commit 870d4e1) dan run #875:

| Ukuran | SF1 | SF5 |
|---|---:|---:|
| LakeSpace cache on, total warm | 1,82 dtk | 5,78 dtk |
| StarRocks native, total warm | 2,90 dtk | 7,69 dtk |
| Query lebih cepat dari StarRocks native | 19 dari 22 | 16 dari 22 |
| LakeSpace cache on, total cold | 2,94 dtk (run LRU) | 12,26 dtk |
| StarRocks native, total cold | 3,48 dtk | 9,71 dtk |
| LakeSpace tanpa cache, total warm | 8,30 dtk | 49,55 dtk |

### PERF-1: benchmark akhir SF1 dan SF5

Apa: benchmark akhir setelah semua upgrade, dengan pembanding main sebelum
upgrade (d173b5c), 3 trial berpasangan.

Status: run SF1 52476868434 selesai **success** (29 Desember 09.15 UTC). Run
SF5 52476878516 dibatalkan sebelum mulai: dua dispatch di `main` berbagi grup
concurrency `Benchmarks-refs/heads/main`, dan run terjadwal yang tertunda
(08.17 UTC) menggantikan run SF5 yang masih antre. SF5 dijalankan ulang di
run 52501400143.

- [x] Rangkum hasil run SF1: cache on 1,71/1,36/1,28 dtk vs StarRocks native 3,41/2,13/1,87 dtk, geomean 1,745/1,545/1,378, 22/22 benar. A/B dengan d173b5c tidak jalan karena base tidak mengenal migrasi engine 0043 dan 0044
- [x] Cari tahu kenapa run SF5 dibatalkan, lalu jalankan ulang (run 52501400143)
- [x] Grup concurrency `bench.yml` dibedakan per event dan input, supaya run terjadwal tidak menggantikan dispatch yang antre
- [x] Rangkum SF5 (run 52501400143, main b9868ff, sebelum #875): cache on 6,11/5,93/5,77 dtk vs native 5,07/6,21/5,36 dtk, geomean 0,862/0,989/0,951; cold 11,8–12,4 vs 7,3–8,6 dtk; SSB SF5 cache 9,63 dtk vs DuckDB Parquet 2,65 dtk
- [ ] Benchmark SF1 dan SF5 berikutnya di atas main dengan #875 (disk tier) dan #893
- [ ] Entri PERFORMANCE_HISTORY untuk benchmark akhir upgrade
- [x] REV-13 — Syarat klaim SF5 pada dua run terpisah dengan 22/22 jawaban benar di setiap run. Rasio native dibagi LakeSpace harus memiliki geomean warm di atas 1,5×. Geomean cold dan rasio total cold minimal 1×.

### PERF-2: read path fase 2

Apa: dua perubahan besar dari rencana riset read path, setelah fase 1.

- [ ] Kamus sampai akhir eksekusi: GROUP BY, join dan perbandingan di atas kode kamus, string baru dibuat saat hasil keluar; kamus global per kolom per snapshot dibuat saat compaction (sasaran Q1, Q7, Q12, Q21, Q16; perkiraan 15–30% di query string)
- [ ] Filter keanggotaan (hash set atau Bloom) dari join ke scan, termasuk semi dan anti join, adaptif seperti StarRocks: dibuang kalau tidak memangkas, maksimal tiga (sasaran Q21, Q17, Q20, Q2; perkiraan Q21 775 → sekitar 500 ms)
- [ ] Satu scan untuk tabel yang dibaca berkali-kali dalam satu query (Q21 tiga kali, Q15 dan Q17 dua kali)
- [ ] Layout data: compaction mengurutkan tabel besar menurut kolom tanggal, statistik per page di writer (Q6, Q12, Q14, Q15, juga cold)
- [ ] Cek apakah filter dinamis lintas kunci join dari DataFusion 56 sudah sampai ke scan cache kita
- [ ] Satu benchmark fase (format sama dengan PR-2)

### PERF-3: read path fase 3

- [ ] Desimal 64-bit di agregasi atas data cache: SUM dan AVG di atas integer ringkas tanpa Decimal128 (Q1, Q6, Q14, Q19; perkiraan 5–15%), dengan bukti presisi dan overflow
- [ ] Benchmark ulang lalu putuskan langkah berikutnya
- [ ] Kompilasi query (gaya Umbra) tidak disarankan sekarang; catat kalau berubah

### PERF-4: query yang masih kalah

Dari run final #870, SF5 cache on, satu pass warm:

| Query | LakeSpace vs StarRocks native | Penyebab yang terukur |
|---|---|---|
| Q7 | 471 vs 398 ms | Planning 31 ms; filter nasion baru memangkas di join paling atas |
| Q12 | 192 vs 134 ms | Filter statis 162 ms CPU; pelebaran l_shipmode 106 ms CPU |
| Q15 | 134 vs 107 ms | Filter rentang tanggal pada 60 juta baris |
| Q17 | 117 vs 80 ms | Lineitem dipindai dua kali; filter dinamis tetap dievaluasi per baris |
| Q19 | 181 vs 171 ms | OR tiga cabang lintas kolom setelah pelebaran |
| Q21 | 775 vs 616 ms | Lineitem tiga kali, 93,7 juta baris keluar scan, tanpa filter dinamis semi/anti |

- [ ] Ukur ulang keenam query setelah fase 1 (#893) dan #875
- [ ] Q18: [issue #349](https://github.com/dwickyfp/lakespace/issues/349), sekitar 1,6× referensi Parquet di SF1; cari penyebab dominan dengan bukti plan (urutan join, sisi build, repartition), lalu perbaiki atau catat sebagai diterima, dan tutup issue-nya
- [ ] Q12 dan Q17 di SF1 (selisih 2–11 ms) dicek ulang setelah cache plan

### PERF-5: cold read, cache off dan margin SF5

- [ ] Cold total SF5 masih kalah (12,26 vs 9,71 dtk di #870; 19–27 vs 12–13 dtk di run #875): diserang oleh request cold yang digabung (PR-2) dan disk tier (PR-4)
- [ ] Track tanpa cache 0,337× native di SF1: late materialization di reader Parquet dan decoding nilai Parquet (dictionary dan RLE untuk kolom integer dan desimal), diukur per tipe kolom
- [ ] Margin SF5 tipis dan berisik (geomean 0,97–1,22× di run yang berbeda); butuh margin di atas noise host 25%
- [ ] SSB: DuckDB 2.0.1 jauh lebih cepat (Parquet 2,65 dtk di SF5) dibanding cache on kita 9,63 dtk tanpa #875 dan 7,43 dtk dengan #875 (run PR #875, waktu itu DuckDB 7,83 dtk); ini jarak terbesar sekarang
- [ ] Skala lebih besar dan beban lain: TPC-H di atas SF5, TPC-DS penuh (sekarang subset SF1 Q3, Q52, Q55, Q96), ClickBench

### PERF-6: lanjutan cache foyer

- [ ] Isi ulang cache setelah OPTIMIZE dan compaction: PR [#901](https://github.com/dwickyfp/lakespace/pull/901) (draft, CI belum selesai)
- [ ] Pertimbangkan rate limit tulis disk seperti RisingWave (sekarang tanpa batas, sama dengan default RisingWave)

### PERF-7: sisa review mesin adaptif

Dari [ADAPTIVE_ENGINE_REVIEW](docs/architecture/native-engine/ADAPTIVE_ENGINE_REVIEW.md).

- [ ] R04 desimal ringkas: bandingkan waktu konversi dengan waktu decode
- [ ] R09/R10: histogram dan umpan balik skew untuk estimasi; pemilihan join di SF5
- [ ] R12 umpan balik runtime (setelah R02/R09)
- [ ] R13 hash join yang bisa spill (hanya kalau ada OOM yang terulang)
- [ ] R14 agregasi (hanya kalau profil menunjukkannya)
- [ ] R16 fast scan untuk tabel dengan delete file (setelah filter posisi terverifikasi)
- [ ] R17 bloom filter saat tulis (ukur pruning page index di SSB dulu)
- [ ] R18 matriks layout file di workflow Benchmarks sebelum mengubah default
- [ ] R19–R21 clustering dan compaction lanjutan
- [ ] R22/R24 biaya scan memakai biaya delete dan laju decode terukur
- [ ] R23 batas ukuran untuk memilih eksekusi terdistribusi (butuh benchmark multi-worker)
- [ ] R25–R27 (butuh job Benchmarks multi-host)
- [ ] M03/M04 MERGE: spill terbatas dan eksekusi terdistribusi dengan pemulihan satu commit
- [ ] M05 mode adaptif untuk MERGE tanpa mode, transaksi dan biaya tidak pasti
- [ ] M06/M07 ambang compaction (setelah M05)
- [ ] Workstream A (R28–R32, A01, A02), digantungkan pada sisa selisih yang terukur

### PERF-8: biaya tetap per statement

- [ ] `check_round_trip` di `planner.rs` menserialisasi tiap task ke JSON per statement (sekitar 1 ms); putuskan apakah dipertahankan sebagai cek kebenaran
- [ ] Sisa planning warm 12–17 ms: insert `gateway_queries` di PG sekitar 1,3 ms, satu lookup sekitar 1,7 ms, Polaris 304 sekitar 3,5 ms; satu koneksi PG dengan RwLock di ObjectCatalog membuat variasi kecil

---

## 4. Fitur, menurut tahap riset

Sumber: dokumen riset "Riset fitur LakeSpace untuk data engineer" (Claude
Doc, bagian Status implementasi) dan keputusan Wave di thread. Tahap 1 hampir
selesai: G4, G18, G2, EXPLAIN ANALYZE, G17 dan EXPIRE SNAPSHOTS otomatis di
#881; webhook dan `ERROR_INTEGRATION` di #892; CREATE ALERT dan
`SYSTEM$SEND_NOTIFICATION` di #895.

### Tahap 1 (sisa)

#### FEAT-1: I9 SLA kesegaran data

Apa: `ALTER TABLE t SET FRESHNESS = '1 hour'` plus `SHOW FRESHNESS`, memicu
pesan saat data terlambat. Status: sebagian ditulis di sesi riset fitur, belum di-push (lihat bagian Ditahan di atas).

- [x] Rancangan SQL dan penyimpanan (target per objek tabel di katalog engine, migrasi gateway 0046)
- [x] Pemeriksaan terjadwal di gateway dan pesan lewat integrasi notifikasi (terkompilasi, belum dites)
- [ ] Hak akses (siapa boleh mengatur dan melihat)
- [ ] Event masuk ke `SHOW PIPELINE EVENTS`
- [ ] Tes engine, tes stack, halaman /docs
- [ ] PR, CI, merge

#### FEAT-2: notifikasi email lewat SMTP

Apa: integrasi notifikasi tipe email selain webhook. Pengujian dimulai setelah I9 lulus. Target lama di backend
(`config_task_notifications`) tetap tersimpan tanpa pengiriman otomatis.

- [x] REV-3 — Mulai setelah I9 lulus. Uji dulu dengan server SMTP lokal penampung pesan. Produksi tetap nonaktif sampai operator mengatur relay TLS dan daftar penerima.
- [ ] Rancangan: `TYPE = EMAIL`, kredensial SMTP terenkripsi, daftar alamat yang diizinkan
- [ ] Putuskan nasib target notifikasi lama di backend (pindahkan atau pensiunkan)

#### FEAT-3: hak akses ALERT yang belum dilayani

Apa: `GRANT OWNERSHIP ON ALERT` dan grant ALL/FUTURE untuk alert masih ditolak
"not served yet" (#895).

- [ ] `GRANT OWNERSHIP ON ALERT` di policy engine, policy store PG dan grant per object ID
- [ ] Grant ALL dan FUTURE untuk alert di schema
- [ ] Tes dan dokumentasi

### Tahap 2: kualitas data dan CDC

#### FEAT-4: G1 EXPECT dengan karantina

- [ ] Klausa `EXPECT` di stream pipeline, dynamic table dan COPY INTO dengan aksi `DROP`, `QUARANTINE`, `FAIL`
- [ ] Baris gagal ditulis ke tabel karantina Iceberg
- [ ] Hitungan baris karantina di `SHOW PIPELINE EVENTS`
- [ ] Tes, docs, PR

#### FEAT-5: G5 APPLY CHANGES dan SCD tipe 1/2

- [ ] Mode baru di stream pipeline: kunci, kolom urutan, `STORED AS SCD TYPE 2`
- [ ] Urutan event yang terlambat dan hapus ditangani
- [ ] Tes, docs, PR

#### FEAT-6: G6 MERGE lanjutan

- [ ] `MERGE` dengan evolusi skema
- [ ] `WHEN NOT MATCHED BY SOURCE` (sudah dicadangkan sebagai fase 2 di registry fitur)

#### FEAT-7: I6 replay dan backfill pipeline

- [ ] `ALTER STREAM PIPELINE p REPLAY FROM TIMESTAMP => ...` memakai snapshot pin yang sudah ada

#### FEAT-8: G3 monitor kualitas dan anomali per tabel

- [ ] Volume, null rate dan freshness per snapshot; memakai ulang `CREATE MODEL TYPE=ANOMALY`

### Tahap 3: alur dev ke prod

- [ ] FEAT-9: G19/I2 branch dan tag Iceberg, write-audit-publish (pipeline menulis ke branch, tes dijalankan, publikasi ke main kalau lolos)
- [ ] FEAT-10: I1 lingkungan dev berbasis branch (`CREATE ENVIRONMENT dev FROM main`, `PROMOTE ENVIRONMENT`)
- [ ] FEAT-11: I3 DIFF data bawaan (`SELECT * FROM DIFF(...) KEY (...)`)
- [ ] FEAT-12: I5 tes pipeline di SQL dan CLI (`CREATE TEST ... FOR STREAM PIPELINE`, JUnit XML)
- [ ] FEAT-13: I14 mode dev lokal satu binary tanpa Docker
- [ ] FEAT-14: G7 proyek transformasi dengan Git dan CI (adapter dbt lewat protokol MySQL sebagai langkah cepat)
- [ ] FEAT-15: G4 lanjutan, SQL scripting (DECLARE, IF, LOOP) dan stored procedure

### Tahap 4: keterbukaan dan lineage

- [ ] FEAT-16: G13 katalog Iceberg REST untuk Spark, Trino, DuckDB dengan kredensial per tabel; tabel berkebijakan baris/masking hanya lewat view aman
- [ ] FEAT-17: G24/I16 Flight SQL/ADBC publik, protokol PostgreSQL, REST SQL API, SDK Python, CLI, server MCP yang patuh role
- [ ] FEAT-18: G15/I4 lineage per kolom, ekspor OpenLineage, `SHOW IMPACT OF ...`
- [ ] FEAT-19: I7 data contract sebagai objek
- [ ] FEAT-20: G14 tag di SQL, kebijakan berbasis tag, saran klasifikasi PII

### Tahap 5: ingest real-time

- [ ] FEAT-21: G10 ingest Kafka/Redpanda ke Iceberg (rdkafka, bukan Java)
- [ ] FEAT-22: G11 CDC dari PostgreSQL dan MySQL langsung ke APPLY CHANGES
- [ ] FEAT-23: I8 stream pipeline ke sink keluar (webhook, Kafka, PostgreSQL)

### Setelah tahap 2: keputusan Wave 29 Desember

Urutan yang disepakati: vektor ANN, lalu geospasial, lalu Python UDF, lalu
rewrite query ke MV. Tiap fitur mulai dengan rancangan yang dikirim ke Wave.

#### FEAT-24: tipe VECTOR dan indeks ANN

- [ ] Rancangan (tipe `VECTOR`, indeks ANN, hybrid search; kandidat Lance atau usearch)
- [x] REV-5 — Setujui prototipe sesuai urutan di bagian 1.
- [ ] Implementasi, tes, benchmark recall dan latensi, docs

#### FEAT-25: geospasial

- [ ] Rancangan (kandidat SedonaDB dan geoarrow di atas DataFusion)
- [x] REV-5 — Setujui prototipe sesuai urutan di bagian 1.
- [ ] Implementasi, tes, docs

#### FEAT-26: Python UDF

- [ ] Rancangan (OpenSandbox dengan batch Arrow, atau WASM lewat wasmtime)
- [x] REV-5 — Setujui prototipe sesuai urutan di bagian 1.
- [ ] Isolasi: tanpa kredensial infrastruktur, tanpa mount host
- [ ] Implementasi, tes, docs

#### FEAT-27: rewrite query ke materialized view

- [ ] Rancangan: kesetaraan persis, aturan freshness, governance, A/B
- [x] REV-4 — Izinkan rewrite hanya untuk plan yang setara persis dengan sumber, snapshot dan kebijakan yang sama. Periksa akses ke sumber dan MV. Gunakan plan awal bila MV terlambat atau bukti tidak lengkap.
- [ ] Implementasi di optimizer DataFusion berdasarkan dynamic table yang cocok, tes, benchmark A/B, docs

### Celah lain yang belum dijadwalkan

- [ ] FEAT-28: G8 notebook terjadwal dan berparameter sebagai task (task type `NOTEBOOK`)
- [ ] FEAT-29: G12 baca Avro dan ORC
- [ ] FEAT-30: G21 bloom filter saat tulis dan indeks pencarian
- [ ] FEAT-31: I11 Astro untuk data engineer (menulis pipeline, menjelaskan run gagal)
- [ ] FEAT-32: I12 asisten migrasi dari dialek lain memakai hint per ejaan
- [ ] FEAT-33: I13 Autopilot untuk desain tabel (CLUSTER BY, partisi, TARGET_LAG)
- [ ] FEAT-34: I15 database contoh bawaan (TPC-H, SSB, data docs)
- [x] FEAT-35: `AI_EMBED` disebut di /docs (halaman AI providers) tapi tidak ada di engine: docs diperbaiki (tujuh fungsi yang bisa dipanggil, baris `AI_EMBED` hanya menyimpan model embedding)
- [ ] FEAT-35b: fungsi SQL `AI_EMBED` sungguhan, dikerjakan bersama tipe VECTOR (FEAT-24)
- [ ] Ditunda tanpa rencana: data sharing (G16), baca Delta dan Hudi

---

## 5. Batas fitur yang sudah ada

### LIM-1: stream pipeline

Dari #871 dan #888.

- [ ] State agregat hanya untuk `SUM`, `COUNT`, `AVG`; `MIN`, `MAX`, `HAVING`, `SUM` atas `DOUBLE`/`REAL` dan `SCHEMA_EVOLUTION = ON` masih memakai mode `grouped` (hitung ulang grup yang tersentuh)
- [ ] Outer join, window, subquery, `UNION`, `LIMIT` dan agregat tanpa `GROUP BY` dihitung ulang penuh
- [ ] Pipeline membuat target sendiri; belum bisa `INTO` tabel yang sudah ada
- [ ] Sumber harus tabel LakeSpace di database yang sama; sumber dynamic table atau pipeline lain dihitung ulang penuh
- [x] REV-7 — Pertahankan kolom internal `lakespace$` pada target fisik. Publikasikan hanya proyeksi kolom bisnis melalui akses yang tunduk pada kebijakan. Pembaca Iceberg langsung masih bisa melihat kolom internal.

### LIM-2: Auto Loader

- [ ] Stage eksternal yang ditulis tool lain tetap di-poll sesuai jadwal pipe (tanpa notifikasi file dari storage)
- [x] REV-8 — Gunakan `CLEAN_SOURCE` hanya dengan persetujuan eksplisit untuk folder eksklusif. Biarkan nonaktif pada sumber bersama karena semua pembaca terkena dampaknya.
- [ ] Baca Avro dan ORC (lihat FEAT-29)

### LIM-3: perawatan tabel otomatis

- [x] REV-9 — Pertahankan retensi otomatis dari tabel, lalu schema, lalu satu hari. Lindungi pin dan konsumen. Pembersihan orphan tetap manual.
- [ ] Hapus orphan file dan TTL baris tetap manual (keputusan Wave); catat kalau berubah

### LIM-4: governance

- [ ] [Issue #385](https://github.com/dwickyfp/lakespace/issues/385): tabel dengan row filter atau masking ditolak setelah perubahan skema sampai gateway restart; kompilasi ulang kebijakan saat skema berubah, dengan tes stack yang mengganti nama kolom bermasker
- [ ] W5: row access dan masking policy di policy store, jenis grant ALL/FUTURE yang tersisa, pensiun role dan privilege dari skrip governance lama (DELIVERY_STATUS)
- [ ] `SHOW QUERIES` baru menampilkan statement setelah diterima pool; statement yang mengantre belum bisa ditemukan ID-nya

---

## 6. Stabilitas, tes dan QA

### STAB-1: sisa temuan audit stabilitas

Audit 28 Desember; perbaikan pertama di #877 (merged), lanjutan di #882.
Belum diperbaiki:

- [ ] Invalidasi cache yang berjalan di bawah mutex indeks global (setelah #875)
- [ ] EXPIRE yang mengusir seluruh tabel dari cache (`evict_location`), bukan file yang kedaluwarsa saja (setelah #875)
- [ ] Single-flight decode menunggu paling lama 1 detik lalu membaca sendiri
- [ ] Cache file hidup di planner (64 snapshot) dicek ulang terhadap commit baru
- [ ] Lease batch konsumsi 6 jam untuk batch milik proses yang mati
- [ ] Compaction yang gagal membuat change run kelaparan
- [ ] Requeue yang berjalan serial

### STAB-2: pembatalan job Ballista

- [ ] Tes yang membatalkan statement terdistribusi (cancel, timeout, client putus) pada cluster Ballista hidup dan memastikan slot executor bebas
- [ ] Tes sapuan file shuffle setelah job hilang

### STAB-3: kebenaran setelah upgrade

- [ ] Hasil benchmark akhir (PERF-1) dicek 22/22 lawan DuckDB di setiap track setelah DataFusion 56.1, Arrow 60.3, Rust 1.100.1
- [ ] Ballista masih 56.0.0 (versi terbaru) sementara DataFusion 56.1; naikkan saat Ballista 56.1 keluar

### STAB-4: bug upstream yang memengaruhi kita

- [ ] Filter dinamis bergantung pada filter pushdown DataFusion yang punya bug terbuka (apache/datafusion#25244); pantau dan hapus jalan pintas kalau ada

### STAB-5: tes terdistribusi multi-host

- [x] REV-6 — Jalankan setelah hasil satu host benar dan stabil, saat tersedia dua host uji terisolasi atau lebih. Uji kegagalan executor dan pemulihan sebelum klaim HA.
- [ ] Siapkan job Benchmarks multi-host (juga syarat R23 dan R25–R27)
- [ ] Single-host tidak membuktikan HA lintas host; jangan diklaim

### STAB-6: QA fitur menyeluruh

[FEATURE_QA.csv](docs/architecture/production-refactor/FEATURE_QA.csv) punya
759 baris; yang masih NOT_RUN: happy_path 697, invalid_input 752,
authorization 129, dependency_failure 752 (DELIVERY_STATUS).

- [ ] Identitas dan governance: login/logout, perubahan role bersamaan, masking/filter, audit, akses lintas user
- [ ] Data/SQL: Explorer, DDL/DML, view, stage, katalog, Pipes, proxy MySQL, termasuk kasus izin dan kegagalan dependensi
- [ ] Tasks/Streams: jadwal, DAG, overlap, cancel/retry, offset, pemulihan crash
- [ ] Workspace/Notebook, Studio/Dataviz, AI/ML, Operasi, UI/docs, Konkurensi/fault, Sandbox/keamanan (daftar lengkap di DELIVERY_STATUS)
- [ ] Alur runtime tahan lama: giliran yang dijeda belum bertahan saat restart; menghapus atau mengunci user belum mengakhiri sesi web yang terbuka

### STAB-7: tes yang tidak stabil

- [x] Tes editor notebook frontend timeout di CI #897: tokenisasi Monaco lebih lama dari batas default `expect.poll` (1 detik) di runner sibuk; batasnya jadi 5 detik, asersi tidak diubah
- [ ] Tes CTAS menghitung semua tabel di namespace bersama (flake lama, dicatat thread stream pipeline)
- [ ] Gate proxy BR0 pernah mendapat 502 sekali di #878

### STAB-8: gerbang M6 dan benchmark bertanda tangan W5 R14

- [x] REV-12 — Terima [laporan SF1 historis W5 R14](docs/architecture/native-engine/BASELINE.md#w5-r14-sign-off) setelah verifikasi log asli. Gerbang produksi M6 tetap terbuka.
- [ ] M6 tetap terbuka: gerbang keamanan, laporan kapasitas bertanda tangan, runbook pemulihan yang didemonstrasikan

### STAB-9: oracle Iceberg Java di CI

Job CI "Engine stack gates (Iceberg Java oracle, ...)" memasang JDK 17 untuk
fixture Iceberg Java sebagai pembaca referensi. Engine tetap Rust.

- [x] REV-10 — Pertahankan Java di CI sebagai pembaca pembanding Iceberg. Engine produksi tetap Rust.

---

## 7. Operasi, upgrade dan deployment

### OPS-1: upgrade PostgreSQL 17 ke 18 untuk deployment lama

#889 sudah di main. Deployment yang dibuat sebelumnya perlu langkah manual.

- [ ] Jalankan `scripts/postgres-upgrade.sh` (pg_upgrade mode copy) di tiap deployment lama sebelum start; volume PG17 tetap utuh dan read-only
- [ ] Untuk stack lokal: `scripts/prod-local-up.sh upgrade`
- [ ] Setelah yakin, putuskan kapan volume PG17 boleh dilepas (hapus data butuh persetujuan Wave)

### OPS-2: backup kunci

- [ ] Backup file kunci notifikasi (`LAKESPACE_NOTIFICATION_KEY_FILE`, secret `gateway_notification_key`) bersama database; tanpa kunci itu URL webhook tidak bisa dibuka
- [ ] Backup kunci cache (`LAKESPACE_CACHE_KEY_FILE`) dan cek bahwa `init-secrets.sh` tidak membuatnya ulang

### OPS-3: RustFS 1.1.0

- [ ] Upgrade di tempat; tidak bisa downgrade, jadi backup dulu
- [ ] RustFS 1.1 mengembalikan 403 untuk key yang tidak ada tanpa ListBucket (rustfs#9569); cek kebijakan bucket di deployment

### OPS-4: upgrade yang tersisa

- [ ] iceberg-rust ke versi terbaru dari main (ada perubahan katalog dan cache yang breaking, #3784 dan #3870)
- [ ] DuckDB di runtime notebook masih 2.0.0 (lock dengan hash), benchmark sudah 2.0.1
- [ ] Ballista 56.1 saat rilis (STAB-3)

### OPS-5: frontend setelah upgrade besar

- [ ] Dialog Radix: pin 1.3.1 dicabut; masalah buka-ulang ditangani `useOpening` di `components/ui/dialog.tsx` dan `alert-dialog.tsx`; cek manual buka-tutup dialog di browser
- [ ] `@hookform/resolvers` ditahan di 7.0.35 karena `minimumReleaseAge` pnpm; naikkan saat sudah cukup umur

### OPS-6: ukuran disk cache data per host

- [x] REV-2 — Anggarkan 16 GiB untuk setiap proses cache di host.
- [x] Pada konfigurasi proses, set `LAKESPACE_GATEWAY_DATA_DISK_CACHE_BYTES` atau `LAKESPACE_EXECUTOR_DATA_DISK_CACHE_BYTES` ke `0` untuk menonaktifkannya. Saat aktif, sisihkan juga memori antrean dan flusher sesuai `data_disk_memory` di `io_cache.rs`.

### OPS-7: pemulihan bencana

- [ ] Retensi off-host 90 hari dengan object lock dikonfigurasi di produksi (keputusan 6 Desember)
- [ ] Restore site-loss berwaktu pada ukuran produksi
- [ ] Replay konektor produksi dan DR-006

### OPS-8: batas ukuran bundle frontend

- [x] REV-11 — Terima batas 4,2 MB untuk versi dependensi #886. Pertahankan pemeriksaan CI dan ukur setiap kenaikan.

---

## 8. Dokumentasi

### DOC-1: tindak lanjut setelah #875 merge

Thread docs menunda ini karena #875 menyentuh file yang sama.

- [ ] `engine/README.md` baris sekitar 181: blok data 1 MiB, padahal sekarang 256 KiB
- [ ] `DATA_CACHE_DESIGN.md`: "Fixed 1 MiB aligned blocks" dan status "plan"
- [ ] `deploy/production/README.md`: "up to 512 MiB" (sekarang tumbuh mengikuti pool) dan catatan upgrade RustFS 1.1.0 tanpa downgrade
- [ ] README: disk tier aktif secara default
- [ ] PERFORMANCE_HISTORY "Open risks": angka 1.659 dan "nine SF5 queries" sudah usang (final #870: 1.554 dan enam); bagian "Planned" masih menyebut roadmap round 7

### DOC-2: dokumentasi fitur yang sedang jalan

- [ ] #893: entri PERFORMANCE_HISTORY dan DATA_CACHE_DESIGN setelah benchmark fase
- [ ] #897: halaman Tasks dan referensi SQL ikut PR-nya; cek setelah merge
- [ ] Pengetahuan Astro untuk alert, notifikasi dan pipeline events
- [x] Perbaiki `AI_EMBED` di halaman AI providers (FEAT-35)
- [ ] Dokumen riset fitur: baris I10 dan I9 diperbarui setelah merge

### DOC-3: kesehatan kode

- [x] Tidak ada TODO atau FIXME di kode LakeSpace; satu-satunya ada di file proto Spark Connect bawaan upstream

---

## 9. Rebrand

### REB-1: fase R8 (guard akhir)

Di `.github/rebrand-guard/phases.toml` semua fase sudah `done = true` kecuali
R8. Guard di `main` (29 Desember) menghitung baris nama lama di luar
allowlist: docs 441, semua area lain 0. Pada 30 Desember, 406 baris
rujukan historis diberi pengecualian per token dan file. Inventaris sumber
dan bukti QA tetap utuh. Guard tetap memeriksa nama lain di baris yang sama,
serta token yang sama di file lain.

- [ ] Tinjau 35 baris tersisa di area docs: ganti nama, atau masukkan ke allowlist dengan alasan kalau memang riwayat (migrasi, laporan, ID tiket)
- [ ] Tandai R8 selesai dan jalankan guard dengan `--update`
- [ ] Perbarui bagian rebrand di DELIVERY_STATUS_AND_QA_BACKLOG, yang masih menyebut R8b terbuka padahal `phases.toml` sudah menandainya selesai
