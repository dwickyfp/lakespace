# TASK_ENHANCEMENT: pekerjaan yang belum selesai dan yang perlu direview

**Tinjauan 1 Januari 2027** mencakup `main` hingga
[`dfb9573e`](https://github.com/dwickyfp/lakespace/commit/dfb9573e6484727096d5455d05eb5f5a7a61ddd8).
P0 rekayasa, dua butir P1 SQL dan kueri P2 `SEMANTIC_VIEW` sudah selesai
sesuai cakupannya. Bukti untuk target SF5, beban serentak dan kesiapan
produksi masih terbuka.

Centang hanya langkah yang sudah punya bukti. Kotak kosong juga mencakup
langkah parsial, bersyarat dan ditunda. Satu fitur bisa memiliki beberapa
langkah. Keputusan REV-1 sampai REV-13 menetapkan syarat atau pilihan desain.
Catat hasil implementasi dan pengukuran secara terpisah beserta PR, commit
atau ID pengujian. Tandai angka perkiraan secara eksplisit.

Rujukan utama untuk rincian teknis dan pengujian ada di
[PERFORMANCE_HISTORY](docs/architecture/native-engine/PERFORMANCE_HISTORY.md),
[ADAPTIVE_ENGINE_REVIEW](docs/architecture/native-engine/ADAPTIVE_ENGINE_REVIEW.md),
[DELIVERY_STATUS_AND_QA_BACKLOG](docs/architecture/production-refactor/DELIVERY_STATUS_AND_QA_BACKLOG.md)
dan [FEATURE_QA.csv](docs/architecture/production-refactor/FEATURE_QA.csv).

## Keputusan arsitektur backend · 30 Desember 2026

API aplikasi tetap memakai Python dan FastAPI stabil terbaru. Core dibangun
dengan Rust. Rencana BR1–BR5 untuk memindahkan handler HTTP ke Rust dibatalkan.
[Keputusan backend](docs/roadmap/BACKEND_RUST.md) mengatur ketahanan API,
pengukuran performa, pemisahan tanggung jawab, dan integrasi MCP dengan
identitas pemanggil. Dukungan MCP bawaan memerlukan opsi `fastapi[mcp]`.

## Prioritas setelah penggabungan PR

1. **[PERF-2](#perf-2-read-path-fase-2)**. Ukur ukuran permintaan RustFS,
   pemangkasan baris sebelum agregasi dan pemindaian berulang. Pilih satu
   perubahan berdasarkan biaya terbesar yang terukur.
2. **[PERF-5](#perf-5-cold-read-cache-off-dan-margin-sf5)**. Bandingkan
   perubahan itu dengan baseline pada host yang sama. Syarat REV-13 berlaku
   untuk jalur Iceberg dengan cache produk dan StarRocks native.
3. **[PERF-9](#perf-9-beban-campuran-dan-pemulihan)**. Pastikan dashboard
   responsif, kueri berat mendapat giliran dan penggunaan CPU serta memori
   terkendali. Luluskan 32 sesi SF5 sebelum menilai batas 64 sesi dan SF10.

Lanjutkan [STAB-6](#stab-6-qa-fitur-menyeluruh) sepanjang pekerjaan ini.
[Validasi produksi](#validasi-produksi-di-luar-p0) menunggu lingkungan yang sesuai.

### Yang sudah masuk ke main

| Lingkup | Bukti di repositori | Batas bukti |
|---|---|---|
| Satu executable mesin SQL | [Cargo](engine/Cargo.toml), [peran proses](engine/crates/lakespace-gateway/src/main.rs) dan [image](docker/lakespace-gateway.Dockerfile) memakai `lakespace-gateway` untuk gateway, scheduler dan executor. `lakespace-worker` adalah pustaka dan nama symlink di image. | Setiap proses punya sumber daya sendiri. Server HTTP tetap terpisah. FEAT-13 masih memerlukan alur lokal tanpa Docker. |
| Pengendalian beban | [Pool](engine/crates/lakespace-gateway/src/pools.rs) dengan tiga tempat atau lebih selalu memakai [penjadwalan per kelas](engine/crates/lakespace-gateway/src/admission.rs) (bawaan 3:3:2, `class_slots` untuk mengatur). Aturan [join planner](engine/crates/lakespace-sql/src/plan/early_dimension.rs) dan [aturan lokal](engine/crates/lakespace-gateway/src/local_optimizer.rs) aktif secara bawaan. Opsi eksperimen pool sudah dihapus. | Diukur 1 Januari 2027 pada Parquet lokal SF1/SF5 ([riwayat](docs/architecture/native-engine/PERFORMANCE_HISTORY.md#pool-defaults-from-measured-options)). A/B Iceberg di CI (#924): SF1 0,950, SF5 0,853 sampai 0,913. Multi-host belum diukur ulang. |
| Satu engine untuk kalkulasi | Bahasa kalkulasi Dataviz, perencana agregat dan compiler worksheet lama ada di [`lakespace_sql::calc`](engine/crates/lakespace-sql/src/calc/) (aksi `AnalyzeCalculations`). `backend/app/modules/viz/calc/` dihapus; aplikasi hanya klien. | Jumlah pernyataan sumber SQL worksheet masih dihitung oleh `sql_guard` aplikasi sampai guard SQL pindah ke engine. |
| Satu compiler semantik | `SEMANTIC_VIEW` dan `CompileSemanticPlan` memakai [`lakespace_sql::semantic_compile`](engine/crates/lakespace-sql/src/semantic_compile/) dengan aturan jalur yang sama: join hanya ke sisi "satu", fanout ditolak, dua jalur aman ke satu dataset ambigu sampai model memilih, metrik beberapa dataset dasar digabung dengan drill-across. Dialek `lakespace-sql/2`. | Filter `WHERE` di `SEMANTIC_VIEW` masih harus menyangkut metrik dari satu dataset dasar. |
| Bukti kinerja | [Pengukur beban](backend/tests/benchmark/engine/tpch_load.py) dan [pembaca audit](backend/tests/benchmark/engine/tpch_memory.py) mencatat hasil, waktu antre, tekanan memori dan pemulihan. | Pemeriksaan akhir `dfb9573e` bersifat statis. Pengukuran [kandidat sebelumnya](docs/architecture/native-engine/PERFORMANCE_HISTORY.md#mixed-flight-sql-load-on-local-parquet) masih memakai Parquet lokal. |

## Status P2 SQL · 30 Desember 2026

**NSQL-QRY-019 masuk ke `main` melalui [`5c1491f1`](https://github.com/dwickyfp/lakespace/commit/5c1491f10d3b7bd718289d543d10233635b6f291).**
Kueri `SEMANTIC_VIEW` memakai versi aktif yang diterbitkan
dari UI atau Ossie. FastAPI memeriksa visibilitas dan versi. Rust memeriksa
akses, menyusun join, menerapkan filter dan mask, lalu menghitung metrik.

- [x] Tes lokal mencakup Flight SQL, worksheet, MySQL TLS dengan token
  notebook dan dua worker Ballista. Seluruh 19 kasus kueri lulus. Registri
  SQL mencatat 225 lulus, 9 baru teruji di parser dan validator, 0 tertunda.
  [Bukti pengujian](docs/architecture/native-engine/analytical-sql.md#p2-local-verification)
  mencantumkan pengecualian dan pengukuran waktu perencanaan.
- Jalankan migrasi 0146 sebelum memperbarui aplikasi. Publikasikan versi
  baru untuk model lama yang belum memiliki ID sumber terverifikasi.
- Pilih metrik aditif publik dari satu dataset dasar. Setiap dimensi harus
  dapat dicapai lewat satu jalur relasi yang aman. SQL mengikuti ID sumber
  saat nama tabel berubah. Perbarui definisi untuk Explore dan agen jika
  nama lama sudah berubah.
- [Kontrak dan batas cakupan](docs/architecture/native-engine/analytical-sql.md#semantic-view-resolution)
  serta [contoh yang diuji](frontend/src/features/docs/content/sql/15-semantic-views-from-ossie-yaml.md#query-a-semantic-view)
  menjelaskan cara memeriksa hasil. DDL semantic view, STAB-6, PERF-2 dan
  validasi produksi tetap terpisah.

## Status P1 SQL · 30 Desember 2026

**Dua butir P1 SQL masuk ke `main` melalui [`b3045d4d`](https://github.com/dwickyfp/lakespace/commit/b3045d4da00863308bb493261b09c1e4a8bf0c45).**
Cakupan mengikuti dua baris di
[backlog SQL](docs/architecture/production-refactor/DELIVERY_STATUS_AND_QA_BACKLOG.md#native-sql-dialect-delivery-order).
Validasi memakai satu host terisolasi dengan gateway, worker Ballista,
Polaris, RustFS dan PostgreSQL 18 TLS. Basis branch `15390af`.

- [x] TT-004 dan TT-008 — Verifikasi snapshot historis setelah perubahan
  sumber, penerapan filter dan mask milik role aktif, serta penolakan akses
  dan riwayat kedaluwarsa tanpa mengubah snapshot atau isi target.
- [x] Konsistensi kueri — Batasi modifier operasi himpunan sesuai tata bahasa.
  Cocokkan hasil lokal dan terdistribusi untuk `QUALIFY`, `TRY_CAST`,
  proyeksi bintang, `UNION ALL BY NAME`, `FLATTEN` dan fungsi split.
  Anak dari satu baris berbagi `SEQ` di setiap pemanggilan. Angka ini
  unik per baris induk dalam pemanggilan tersebut dan tidak menentukan urutan.

Saat rilis, perbarui gateway dan worker bersama karena format internal
`FLATTEN` berubah. Pemilihan `SEQ` membutuhkan penomoran global.
[Catatan teknis](docs/architecture/native-engine/analytical-sql.md#p1-local-verification)
memuat hasil pengujian, batasan dan pengukuran kinerja. Status STAB-6, PERF-2
dan validasi produksi tetap terpisah.

## Status P0 · 30 Desember 2026

**P0 rekayasa selesai.** Pemilik repo menyetujui penutupan berdasarkan
hasil uji nyata di lingkungan terisolasi untuk enam gerbang teknis M6.
Validasi produksi dicatat terpisah. Belum ada keputusan untuk deployment.

[Pemeriksaan W5](scripts/w5_readiness.py) menghasilkan
**GO** dengan 16 prasyarat selesai dan 4 dibatalkan. Persetujuan R14 hanya
berlaku untuk benchmark SF1 pada satu host.

- [x] LIM-4 (#385) — Verifikasi pergantian nama dan pemulihan kolom bermasker
  tanpa memulai ulang gateway di PostgreSQL 18 dan katalog Iceberg.
- [x] STAB-2 — Timeout dan putus koneksi membebaskan slot executor Ballista.
- [x] STAB-6 (akses) — Tolak sesi lama pada dua proses API dan periksa ulang
  akses koneksi MySQL sebelum perintah berikutnya.
- [x] Pemulihan metadata PG18 pada satu host lulus
  [13 pemeriksaan](docs/reports/production-refactor/metadata-restore-pg18-20261230.json)
  untuk skema 145, termasuk digest dan pembatasan akses setelah pemulihan.
- [x] Tiga simulasi engine pada satu host lulus. Restore memverifikasi
  checkpoint, menahan hasil dengan penulisan yang belum selesai,
  memulihkan salinan independen dan melanjutkan ingest dari posisi tersimpan.
- [x] M6-002 dan M6-003 (satu host) — Uji kegagalan scheduler saat executor
  menunggu katalog sebelum batch pertama. Periksa hasil kueri dan eksekusi
  pada tabel lain setelah scheduler diganti.
- [x] M6-004 (dashboard) — Cluster Monitor menampilkan kueri berjalan, antrean,
  pembatalan, dan penggunaan cache hasil dengan hak akses yang sama.
- [x] M6-004 (pelacakan) — Hubungkan [span HTTP dan SQL](engine/README.md#trace-a-fastapi-query)
  dengan audit gateway melalui ID yang dibuat API.
- [x] M6-005 (alat uji) — Periksa perubahan sebelum menerbitkan checkpoint.
  [Ukur RPO dan RTO](engine/README.md#measure-recovery-objectives) dengan
  membandingkan waktu checkpoint, insiden dan pembukaan kembali akses tulis.
- [x] W5 R14 — Pemilik repo [menyetujui hasil SF1](docs/architecture/native-engine/W5_R14_APPROVAL.md)
  untuk R14. Pemeriksaan `python3 scripts/w5_readiness.py --strict` lulus.
- [x] SQL `MERGE` — Empat kasus P0 di [registri](engine/crates/lakespace-sql/conformance/registry.tsv)
  lulus untuk NSQL-DML-008/009/010 dan NSQL-TT-008.
- [x] [#920](https://github.com/dwickyfp/lakespace/pull/920) — Kedua konfigurasi
  Compose lulus uji jaringan privat, hak akses metrik, korelasi trace dan
  rollback rute canary. Pada konfigurasi dua executor, kueri tetap berhasil
  selama scheduler mati dan kedua executor kembali bekerja setelah restart.
- [x] [#921](https://github.com/dwickyfp/lakespace/pull/921) — Polaris menolak
  pembaruan dari penulis lama setelah pencabutan peran. Saat kedua layanan
  sumber mati, engine berhasil menulis ke hasil pemulihan dan membaca 81
  baris di snapshot baru serta 80 di snapshot sebelumnya.
- [x] M6 — Keenam [gerbang rekayasa](docs/architecture/production-refactor/DELIVERY_STATUS_AND_QA_BACKLOG.md#native-engine-m6-exit-review)
  lulus sesuai cakupan yang disetujui. Simulasi PG18 mencatat selisih
  checkpoint 552 ms dan waktu pemulihan layanan 20,294 detik pada satu host.

## Validasi produksi di luar P0

Lingkungan yang mewakili produksi belum tersedia. Semua pemeriksaan berikut
masih terbuka dan perlu bukti dari lingkungan tersebut.
[Runbook validasi produksi](deploy/production/PRODUCTION_VALIDATION.md)
menjelaskan langkah, syarat lulus dan bukti untuk tiap butir. Eksekutor di
host lain masih menunggu TLS antarproses engine, yang belum dibangun.

- [ ] Verifikasi jaringan privat, pembatasan akses, pengiriman trace ke
  collector produksi serta tampilan Cluster Monitor.
- [ ] Uji perpindahan scheduler antarhost fisik, pekerjaan yang terputus
  dan kendali penulis saat transaksi sedang berjalan.
- [ ] Jalankan [OPS-7](#ops-7-pemulihan-bencana) pada data skala produksi,
  termasuk kehilangan host, retensi off-host dan replay konektor.
- [ ] Jalankan canary dan rollback antarversi di produksi. Uji #920 memakai
  dua proses dengan build dan epoch yang sama.

## Catatan di luar M6 dan P0

Pemilik repo menunda dua hal berikut untuk dibahas kemudian. Keduanya
belum selesai dan tidak menghalangi penutupan M6 atau P0.

- **Sebelumnya M6-006** — Benchmark skala produksi dan persetujuan laporan kapasitas.
- **Sebelumnya M6-008** — Validasi dan persetujuan operasional serta keamanan pada lingkungan produksi.

[Bukti yang sudah tersedia](docs/architecture/production-refactor/DELIVERY_STATUS_AND_QA_BACKLOG.md#deferred-production-notes)
tetap tersimpan. Persetujuan W5 R14 hanya mencakup hasil SF1.

## Isi

1. [Keputusan teknis 30 Desember 2026](#1-keputusan-teknis-30-desember-2026)
2. [Hasil pull request](#2-hasil-pull-request)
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
| REV-12 | Terima [laporan SF1 historis W5 R14](docs/architecture/native-engine/BASELINE.md#w5-r14-sign-off) setelah verifikasi log asli. Validasi produksi tercatat terpisah. | [STAB-8](#stab-8-gerbang-m6-dan-benchmark-bertanda-tangan-w5-r14) |
| REV-13 | Syarat klaim SF5 pada dua run terpisah dengan 22/22 jawaban benar di setiap run. Rasio native dibagi LakeSpace harus memiliki geomean warm di atas 1,5×. Geomean cold dan rasio total cold minimal 1×. | [PERF-1](#perf-1-benchmark-akhir-sf1-dan-sf5) |

---

## 2. Hasil pull request

Semua PR di tabel ini sudah digabung ke `main`.

| PR | Hasil | Tindak lanjut |
|---|---|---|
| [#897](https://github.com/dwickyfp/lakespace/pull/897) | SHOW PIPELINE EVENTS | DOC-2 |
| [#893](https://github.com/dwickyfp/lakespace/pull/893) | Read path fase 1 dan benchmark | PERF-2 sampai PERF-5 |
| [#882](https://github.com/dwickyfp/lakespace/pull/882) | Stabilitas dan tes pembatalan Ballista | STAB-2 |
| [#901](https://github.com/dwickyfp/lakespace/pull/901) | Pengisian cache setelah compaction dan tes stack | PERF-6 |
| [#904](https://github.com/dwickyfp/lakespace/pull/904) | SLA kesegaran dan notifikasi berulang | FEAT-2 |
| [#875](https://github.com/dwickyfp/lakespace/pull/875) | Cache disk aktif secara default | OPS-6 |

### PR-1: #897 SHOW PIPELINE EVENTS

Apa: satu daftar event pipeline (run task, pipe, alert, load, refresh dynamic
table dan stream pipeline, pengiriman notifikasi) lewat
`SHOW PIPELINE EVENTS` dan `information_schema.pipeline_events`.

- [x] Job Frontend: penyebab timeout diperbaiki di #899, main digabung ke branch
- [x] Semua pemeriksaan hijau, di-merge ke main

### PR-2: #893 read path fase 1

Apa: planning lebih murah (memo objek per statement, cache tabel REST 1 jam),
filter per conjunct di bentuk ringkas, dan cache plan. Diukur informal di SF1
warm: planning 501 → 431 ms, total 1758 → 1625 ms; filter split 1515 → 1478 ms;
cache plan 333 → 227 ms planning per pass, jawaban 22/22 sama.

- [x] Planning lebih murah, filter split, cache plan; CI hijau
- [x] REV-1 — Review kunci dan aturan akses selesai untuk #893. Otorisasi tetap berjalan pada setiap statement.
- [x] #893 menggabungkan blok cold sampai 8 MiB dan membaca satu rentang berikutnya secara paralel. Prefetch row group tetap aktif.
- [x] Ukur throughput RustFS 1.1.0 per ukuran permintaan sebelum mengubah batas penggabungan. Bandingkan blok 256 KiB, ukuran antara dan batas saat ini 8 MiB pada objek dan konkurensi yang sama. Catat byte yang dibaca, jumlah permintaan, p95 dan CPU. Lihat [desain cache](docs/architecture/native-engine/DATA_CACHE_DESIGN.md).
  - 2 Januari 2027: 2 MiB paling stabil (714–766 MiB/s, p95 15–68 ms), 8 MiB turun ke 338–439 MiB/s dengan 16 permintaan sekaligus. Batas 2 MiB di gateway tidak terbukti lebih cepat di SF5 (cold 13,4 vs 13,1 detik), jadi tetap 8 MiB ([riwayat](docs/architecture/native-engine/PERFORMANCE_HISTORY.md#rustfs-request-size-measured-and-left-at-8-mib)).
- [x] #893 mengukur SF1 A/B, SF5 TPC-H dan SSB. Hasil akhir tercatat di PERFORMANCE_HISTORY.
- [x] Entri desain fase 1 di PERFORMANCE_HISTORY dan DATA_CACHE_DESIGN pada #893. Hasil terbaru ada di PERF-1.
- [x] #893 sudah digabung.

### PR-3: #882 stabilitas inti lanjutan

Apa: kredensial S3 per file (tidak kedaluwarsa di tengah partisi panjang),
job Ballista dibatalkan saat statement dibatalkan, sapuan file shuffle
executor (TTL 24 jam, tiap 1 jam), CHANGES tidak disimpan dua kali di memori,
dan pembacaan by-name menolak file yang field id-nya berbeda.

- [x] Sinkron dengan main dan perbaiki tes kredensial per file (fb77f04)
- [x] Sepuluh pemeriksaan aktif lulus pada revisi akhir #882.
- [x] #882 menguji pembatalan pada scheduler Ballista. Bukti pengujian gateway ada di STAB-2.
- [x] #882 sudah digabung.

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

Pengukuran awal sebelum #893, dari #870 dan #875. Lihat [hasil akhir fase 1](docs/architecture/native-engine/PERFORMANCE_HISTORY.md#read-path-phase-1-893) untuk perbandingan terbaru.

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
- [x] #893 mengukur SF1 dan SF5 setelah #875. Ulangi pada main setelah perubahan berikutnya.
- [x] Hasil akhir upgrade dan pengukuran fase 1 tercatat di PERFORMANCE_HISTORY.
- [x] REV-13 — Syarat klaim SF5 pada dua run terpisah dengan 22/22 jawaban benar di setiap run. Rasio native dibagi LakeSpace harus memiliki geomean warm di atas 1,5×. Geomean cold dan rasio total cold minimal 1×.

### PERF-2: read path fase 2

Mulai dari [pengukuran RustFS](#pr-2-893-read-path-fase-1) dan profil Q17,
Q21 serta Q18. Bandingkan plan fisik dan selisih [penghitung per kueri](engine/crates/lakespace-iceberg/src/io_stats.rs)
pada snapshot, role dan proyeksi yang sama.

- [x] [Pembaca cache](engine/crates/lakespace-iceberg/src/decoded.rs) mempertahankan kamus per potongan untuk string dengan paling banyak 256 nilai berbeda. Filter satu kolom yang sesuai dapat dievaluasi sekali per nilai.
- [ ] Ukur biaya pelebaran di Q1, Q7, Q12, Q16 dan Q21. Jika dominan, bandingkan `GROUP BY`, join dan perbandingan dengan kode kamus sampai hasil akhir. Rancangan kamus global per kolom dan snapshot saat compaction masih terbuka.
- [x] [Aturan join](engine/crates/lakespace-sql/src/plan/join_filters.rs) membatasi filter dinamis ke jalur agregasi berkelompok. [Aturan lokal](engine/crates/lakespace-gateway/src/grouped_filter.rs) memakai kembali ekspresi yang sudah dipetakan DataFusion. Untuk Iceberg dengan cache dekode aktif, pembaca cache tetap menangani filter.
- [ ] Buktikan pemetaan kunci pada Q17 lewat plan dan angka `dynamic_filter_rows`, `dynamic_rows_pruned`, `row_groups_pruned_dynamic` dan `dynamic_filter_micros`. Sertakan kolom bernama sama dan proyeksi yang bertukar urutan. [Kasus TopK](engine/crates/lakespace-iceberg/tests/it/read_caches.rs) memeriksa filter di scan, sedangkan kasus join di sana memeriksa hasil.
- [ ] Pada Q21, Q17, Q20 dan Q2, ukur manfaat maksimal tiga filter keanggotaan adaptif (hash set atau Bloom). Periksa arah semi/anti join, NULL dan duplikat. Pertahankan baris yang wajib keluar dari anti join. Hentikan filter yang tidak menghemat biaya.
  - 2 Januari 2027: bitmap kunci sisi build sebelum lookup tepat diuji pada Q17. Bitmap menyaring 99,9% baris sebelum lookup, tetapi waktu filter tidak turun karena lookup array map DataFusion sudah semurah uji bit. Ditolak dan dihapus.
- [x] Pemakaian ulang SUM diukur pada 1 Januari 2027 dan tidak memberi hasil yang konsisten (SF1 0,976, SF5 0,974 dan 0,862), jadi aturannya dihapus bersama opsi `immutable_parquet_reuse`.
- [ ] Hitung scan dan byte aktual untuk Q21, Q15 dan Q17. Uji berbagi scan yang tersisa dengan proyeksi, filter dan izin yang setara. Ukur juga memori yang tertahan.
- [x] [Writer](engine/crates/lakespace-iceberg-write/src/files.rs) mengaktifkan statistik per halaman dan indeks offset. [Compaction](engine/crates/lakespace-iceberg-write/src/compaction.rs) mendukung pengurutan berdasarkan kunci.
- [ ] Bandingkan layout saat ini dengan urutan tanggal pada Q6, Q12, Q14 dan Q15. Ukur halaman yang dilewati, waktu cold, biaya tulis ulang serta kesetaraan baris pada snapshot lama dan baru.
- [ ] Jalankan benchmark fase dengan format berpasangan [#893](docs/architecture/native-engine/PERFORMANCE_HISTORY.md#read-path-phase-1-893). Gunakan hasilnya untuk menilai [PERF-5](#perf-5-cold-read-cache-off-dan-margin-sf5).

### PERF-3: read path fase 3

- [ ] Desimal 64-bit di agregasi atas data cache: SUM dan AVG di atas integer ringkas tanpa Decimal128 (Q1, Q6, Q14, Q19; perkiraan 5–15%), dengan bukti presisi dan overflow
  - 2 Januari 2027: ditunda. Di A/B CI #934, pelebaran desimal di cache dekode hanya 21 ms CPU di Q1 (total 116 ms warm, 4 core) dan di bawah 0,4 ms di Q6, Q14 dan Q19. Keuntungan maksimal sekitar 4% di Q1, tidak sebanding dengan risiko presisi dan overflow. Buka lagi bila profil agregasi Decimal128 menunjukkan biaya lebih besar.
- [ ] Benchmark ulang lalu putuskan langkah berikutnya

Kompilasi kueri gaya Umbra ditunda. Tinjau kembali hanya jika profil baru mendukungnya.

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

- [x] #893 mengukur ulang Q1–Q22. Q7, Q9, Q12, Q19 dan Q20 kalah dari native di enam percobaan SF5.
- [x] GitHub menandai [isu Q18 #349](https://github.com/dwickyfp/lakespace/issues/349) selesai pada 30 Desember 2026.
  [Plan #806](docs/architecture/native-engine/PERFORMANCE_HISTORY.md#semi-and-anti-joins-below-inner-joins-2026-12-15-merged)
  menunjukkan join penuh sebelum penyaringan. Setelah [semi join dipindahkan](engine/crates/lakespace-sql/src/plan/semi_joins.rs),
  hanya 57 baris `orders` yang masuk ke join dengan `customer` dan `lineitem` di SF1.
  Uji A/B #818 (`49561645430`) mencatat penurunan dari 316 ke 207 ms.
  Kesetaraan dengan referensi Parquet #349 tidak diukur di uji itu.
  Biaya agregasi Q18 serentak di SF5 masih dilacak di [R14](#perf-7-sisa-review-mesin-adaptif).
- [ ] Q12 dan Q17 di SF1 (selisih 2–11 ms) dicek ulang setelah cache plan

### PERF-5: cold read, cache off dan margin SF5

**REV-13 belum terbukti.** Pada [tiga percobaan terakhir #893](docs/architecture/native-engine/PERFORMANCE_HISTORY.md#final-paired-measurements-at-b476b6f0),
22/22 jawaban cocok. Geomean warm 1,011–1,061× dan cold 0,747–0,766×.
Tak satu pun dari enam percobaan dalam dua run memenuhi kedua sasaran.

- [ ] Percepat cold read SF5. Pada tiga percobaan akhir #893, LakeSpace membutuhkan 11,23–12,16 detik dan native 7,09–8,25 detik. Pisahkan waktu katalog, baca objek dan dekode.
  - 1 Januari 2027: run #924 SF5 menunjukkan cold cache 11,48 detik vs native 8,66 detik; biaya terbesar ada di pengisian pertama cache dekode (dekode grup baris utuh dan kompaksi string/desimal). Kompaksi satu lintasan dan pembacaan pertama tanpa salinan mempercepat cold SF1 lokal 3,89 → 3,46 detik lalu −6% lagi ([riwayat](docs/architecture/native-engine/PERFORMANCE_HISTORY.md#decoded-cache-dictionary-filters-by-table-one-pass-compaction-first-reads-without-a-copy)). SF5 diukur di benchmark akhir.
- [ ] Track tanpa cache 0,337× native di SF1: late materialization di reader Parquet dan decoding nilai Parquet (dictionary dan RLE untuk kolom integer dan desimal), diukur per tipe kolom
- [ ] Penuhi REV-13 dalam dua run terpisah. Di tiap run, cocokkan 22/22 jawaban tanpa cache hasil. Hitung waktu StarRocks native dibagi LakeSpace pada host, data dan batas sumber daya yang sama. Geomean warm harus > 1,5×, geomean cold dan rasio total cold masing-masing ≥ 1×. Laporkan per kueri, CPU, RSS puncak, I/O dan spill. Tiga percobaan dalam satu run hanya mewakili satu run.
- [ ] Perkecil selisih SSB SF5 warm. Pada #893 semua 13 hasil benar, cache gateway 5,58 detik dan DuckDB Parquet 2,55 detik.
  - 2 Januari 2027: star join kini mendahulukan dimensi yang difilter ([riwayat](docs/architecture/native-engine/PERFORMANCE_HISTORY.md#star-joins-order-their-filtered-dimensions-first)). SSB SF1 lokal warm 0,49 → 0,45 detik, Q4.1 87 → 48 ms. SF5 diukur di benchmark akhir.
- [ ] Skala lebih besar dan beban lain: TPC-H di atas SF5, TPC-DS penuh (sekarang subset SF1 Q3, Q52, Q55, Q96), ClickBench

### PERF-6: lanjutan cache foyer

- [x] #901 mengisi ulang cache sesudah OPTIMIZE dan compaction. Tes stack `compaction_refills_the_disk_tier` memeriksa pembacaan ulang dan lineage.
- [ ] Pertimbangkan rate limit tulis disk seperti RisingWave (sekarang tanpa batas, sama dengan default RisingWave)

### PERF-7: sisa review mesin adaptif

Dari [ADAPTIVE_ENGINE_REVIEW](docs/architecture/native-engine/ADAPTIVE_ENGINE_REVIEW.md).

- [ ] R04 desimal ringkas: bandingkan waktu konversi dengan waktu decode
- [ ] R09/R10: histogram dan umpan balik skew untuk estimasi; pemilihan join di SF5
- [ ] R12 umpan balik runtime (setelah R02/R09)
- [ ] R13 hash join yang bisa spill (hanya kalau ada OOM yang terulang)
  - 2 Januari 2027: penolakan memori hash join yang terulang di beban campuran SF5 ternyata berasal dari plan tersimpan yang menahan hash table, bukan dari join yang butuh spill. Setelah diperbaiki, 64 sesi lulus tanpa penolakan, jadi R13 tetap menunggu.
- [ ] R14. [SUM parsial lokal](engine/crates/lakespace-gateway/src/run_sum.rs) sudah tersedia untuk kunci bersebelahan. Ukur CPU, reservasi dan spill tahap akhir Q18 saat kueri berjalan bersamaan. Periksa hasil untuk kunci berulang lintas batch dan partisi.
- [ ] R16 fast scan untuk tabel dengan delete file (setelah filter posisi terverifikasi)
  - 2 Januari 2027: tabel yang skemanya pernah diubah (kolom ditambah dengan atau tanpa DEFAULT, di-rename, INT→BIGINT, REAL→DOUBLE, presisi desimal) kini dibaca lewat jalur cepat dengan mencari kolom lewat field id. Di lineitem SF1, kolom hasil rename 45 ms (tabel biasa 44 ms, sebelumnya 154 ms) dan kolom yang dilebarkan 21 ms (22 ms, sebelumnya 43 ms). Kolom partisi identity yang ditambah belakangan dan tabel dengan delete file tetap lewat pembaca umum.
- [ ] R17. Ukur pemangkasan lewat indeks halaman di SSB sebelum menambah Bloom filter saat tulis. Tindak lanjut FEAT-30 memakai hasil yang sama.
- [ ] R18 matriks layout file di workflow Benchmarks sebelum mengubah default
- [ ] R19–R21 clustering dan compaction lanjutan
- [ ] R22/R24 biaya scan memakai biaya delete dan laju decode terukur
- [ ] R23 batas ukuran untuk memilih eksekusi terdistribusi (butuh benchmark multi-worker)
- [ ] R25–R27 (butuh job Benchmarks multi-host)
- [ ] M03/M04 MERGE: spill terbatas dan eksekusi terdistribusi dengan pemulihan satu commit
- [ ] M05. Pemilihan adaptif sudah mencakup sebagian `UPDATE` dan `DELETE` satu berkas. Lanjutkan untuk `MERGE` tanpa mode eksplisit, transaksi dan biaya tidak pasti.
- [ ] M06/M07 ambang compaction (setelah M05)
- [ ] Workstream A (R28–R32, A01, A02), digantungkan pada sisa selisih yang terukur

### PERF-8: biaya tetap per statement

- [ ] Ukur biaya [pemeriksaan per rentang](engine/crates/lakespace-iceberg/src/planner.rs) saat membuat plan baru dan saat plan dapat dipakai kembali. Pertahankan jaminan kesetaraan [task Iceberg](engine/crates/lakespace-iceberg/src/task.rs) pada setiap perubahan.
- [ ] Pisahkan biaya pencatatan `gateway_queries` di PostgreSQL, lookup katalog, respons 304 Polaris dan waktu tunggu kunci pada plan warm. Bandingkan hit dan miss cache plan dengan snapshot dan hak akses yang sama.

### PERF-9: beban campuran dan pemulihan

[Panduan Flight SQL](backend/tests/benchmark/engine/README.md#optional-mixed-flight-sql-load)
dan [kriteria penerimaan](backend/tests/benchmark/engine/tpch_load.py)
menentukan cara mengukur. Ulangi profil akun bersama dan akun terpisah.
Pada setiap skala, bandingkan konfigurasi bawaan, FIFO dengan jumlah slot
yang sama dan penjadwal berbasis kelas. Gunakan data, host dan batas sumber
daya yang sama. Nonaktifkan cache jawaban. Nilai tiap fase secara terpisah.
Periksa kebenaran kueri pemulihan setelah setiap fase.

Pada [uji Parquet lokal](docs/architecture/native-engine/PERFORMANCE_HISTORY.md#mixed-flight-sql-load-on-local-parquet)
120 detik di SF5 dengan 32 sesi, p95 dashboard 1,192 detik memenuhi batas,
tetapi satu Q21 kehabisan waktu di antrean. Di SF10 dengan 8 sesi, p95
tunggu masuk dashboard hanya 5 µs, sedangkan p95 menuju batch pertama
1,208 detik. Pisahkan dua masalah ini saat menguji Iceberg di `main`.

- [x] Pengukur mencatat p95 dari pengiriman sampai hasil diterima, penolakan, kemajuan tiap kelas, CPU, RSS, spill dan kueri pemeriksaan setelah antrean kosong. Hasil uji dengan jumlah permintaan tetap berguna untuk diagnosis.
- [x] **SF5, 1 lalu 8 sesi.** Semua permintaan benar, setiap sesi terlayani dan semua kelas menyelesaikan pekerjaan. Pada 8 sesi, minimal 100 hasil dashboard benar dengan p95 ≤ 1 detik.
  - 2 Januari 2027, Iceberg lokal dengan cache produk: 8 sesi gagal karena plan yang disimpan untuk dipakai ulang ikut menahan hash table di pool. Setelah diperbaiki, 1 sesi 10,69 permintaan/detik dan 8 sesi 9,92/detik, semua benar, p95 dashboard 297 ms ([riwayat](docs/architecture/native-engine/PERFORMANCE_HISTORY.md#kept-plans-no-longer-hold-their-hash-tables-in-the-pool)).
- [x] **SF5, 32 sesi.** Pertahankan syarat semua sesi dan kelas, tanpa penolakan atau timeout. Minimal 100 hasil dashboard benar dengan p95 ≤ 2 detik dan p95 kueri berat ≤ 120 detik. Pisahkan waktu antre Q21 dari waktu eksekusi Q18.
  - 2 Januari 2027: 588 permintaan benar tanpa penolakan atau timeout, p95 dashboard 924 ms dan kueri berat 11,7 detik. Q21 antre p95 6,3 detik dan dieksekusi p95 5,5 detik; Q18 antre 6,4 detik dan dieksekusi 5,6 detik.
- [x] **SF5, 64 sesi.** Ukur batas dan pemulihan setelah 32 sesi lulus. Semua kelas tetap maju. Setiap kegagalan harus cocok dengan penolakan antrean terukur (`queue_full` atau `queue_timeout`). Kueri pemeriksaan harus benar dalam ≤ 2 detik setelah dikirim. Laporkan jeda sebelum pengirimannya terpisah.
  - 2 Januari 2027: 674 permintaan benar tanpa penolakan, semua kelas maju, kueri pemeriksaan dikirim 8 ms setelah antrean kosong dan benar dalam 20 ms. Uji laju tetap 50/80/100/120% dari 10,69/detik juga lulus.
- [x] **SF10.** Ulangi urutan 1, 8, 32, 64 sesi. Periksa waktu menuju batch pertama pada agregasi bulanan `orders` di 8 sesi sebelum menaikkan beban.
  - 2 Januari 2027, Iceberg lokal SF10 dengan cache produk: semua gerbang lulus. Agregasi bulanan `orders` di 8 sesi mengirim batch pertama dalam p50 202 ms dan p95 497 ms. 1/8/32 sesi: 4,63/3,91/3,85 permintaan per detik, semua benar, p95 dashboard 25 ms, 518 ms dan 1,23 detik, p95 kueri berat 1,2, 9,5 dan 25,3 detik. 64 sesi: 383 dari 401 benar, 18 sisanya `queue_timeout` yang tercatat di penghitung antrean, p95 dashboard 1,01 detik, kueri pemeriksaan benar dalam 55 ms.
- [ ] Untuk setiap skala yang lulus, catat hasil uji laju tetap 50/80/100/120% dari throughput acuan dan uji durasi panjang pada tingkat stabil.
  - 2 Januari 2027: uji laju tetap tercatat untuk SF5 (5,35/8,43/8,84/9,63 per detik dari acuan 10,69) dan SF10 (2,32/3,59/3,70/3,42 per detik dari acuan 4,63), semua jawaban benar. Uji durasi panjang belum dijalankan. Periksa CPU per hasil, memori setelah antrean kosong, spill, I/O dan kemajuan kueri berat.

Jika suatu fase gagal, catat `limited_at` dan hentikan kenaikan beban.
Angka p95 hanya mencakup permintaan yang selesai dengan benar. Baca bersama
jumlah permintaan yang gagal dan jumlah sesi terlayani.

---

## 4. Fitur, menurut tahap riset

Sumber: dokumen riset "Riset fitur LakeSpace untuk data engineer" (Claude
Doc, bagian Status implementasi) dan keputusan Wave di thread. Tahap 1 hampir
selesai: G4, G18, G2, EXPLAIN ANALYZE, G17 dan EXPIRE SNAPSHOTS otomatis di
#881; webhook dan `ERROR_INTEGRATION` di #892; CREATE ALERT dan
`SYSTEM$SEND_NOTIFICATION` di #895.

### Tahap 1 (sisa)

#### FEAT-1: I9 SLA kesegaran data

PR [#904](https://github.com/dwickyfp/lakespace/pull/904) menambahkan
`ALTER TABLE t SET FRESHNESS = 1 HOUR` dan `SHOW FRESHNESS`.
Di run 52530574219, notifikasi kedua hilang ketika tabel pulih lalu
terlambat lagi dengan tenggat yang sama. Tes itu gagal juga di PostgreSQL
18.7 lokal sebelum perbaikan dan lulus setelahnya.

- [x] Target per tabel dan migrasi 0046
- [x] Pemeriksaan terjadwal dan satu pesan per kejadian terlambat
- [x] Pengaturan dengan ALTER, visibilitas dengan SELECT atau ALTER
- [x] Keterlambatan aktif terlihat di `SHOW PIPELINE EVENTS` dan information_schema
- [x] Tes lokal SQL dan katalog PostgreSQL, dokumentasi SQL dan halaman /docs
- [x] [CI 52584467180](https://github.com/dwickyfp/lakespace/actions/runs/52584467180) lulus dan #904 sudah digabung.

#### FEAT-2: notifikasi email lewat SMTP

Prasyarat I9 lulus di #904. [Pengiriman engine](engine/crates/lakespace-gateway/src/notifications.rs)
memakai webhook. Target lama di backend (`config_task_notifications`)
tetap tersimpan tanpa pengiriman otomatis.

- [x] REV-3 — Mulai setelah I9 lulus. Uji dulu dengan server SMTP lokal penampung pesan. Produksi tetap nonaktif sampai operator mengatur relay TLS dan daftar penerima.
- [x] Rancangan: `TYPE = EMAIL` dengan `SMTP_URL` (smtps:// atau smtp:// dengan STARTTLS wajib) yang disegel seperti URL webhook, `FROM_ADDRESS`, `ALLOWED_RECIPIENTS` (maks 50), dan `SYSTEM$SEND_EMAIL`. Migrasi engine 0048.
- [x] Keputusan: target lama di backend (`config_task_notifications`) tidak dipindahkan. Engine satu-satunya jalur pengiriman; administrator membuat tujuan sebagai integrasi `WEBHOOK` atau `EMAIL`.
- [ ] Hapus API target lama graf tugas di backend dan tabelnya (masih menyimpan target tanpa mengirim). Perlu persetujuan karena menghapus data.
- [x] Klien SMTP di gateway Rust (tanpa crate baru selain verifier rustls yang sudah dipakai reqwest). Tes dengan penampung SMTP lokal: pengiriman, AUTH, penolakan relay (hanya langkah dan kode yang disimpan), STARTTLS wajib. Tes sesi: alamat di luar daftar ditolak sebelum antre, kata sandi relay tidak pernah tampil.
- [ ] Uji ke relay TLS sungguhan di lingkungan operator (belum ada relay di CI).

#### FEAT-3: hak akses ALERT yang belum dilayani

Sebelumnya `GRANT OWNERSHIP ON ALERT` dan grant ALL/FUTURE untuk alert ditolak
"not served yet" (#895).

- [x] `GRANT OWNERSHIP ON ALERT` memindahkan pemilik di policy store PG (per object ID) dan role yang menjalankan pemeriksaan, lewat jalur task yang sama
- [x] Grant `ALL` dan `FUTURE ALERTS IN SCHEMA | DATABASE` dicatat di policy store dan diterapkan gateway (`OPERATE`, `MONITOR`)
- [x] Tes sesi SQL (ownership dan scope grant) serta tes grant gateway; dokumentasi SQL dan halaman /docs

### Tahap 2: kualitas data dan CDC

#### FEAT-4: G1 EXPECT dengan karantina

- [x] `CONSTRAINT <nama> EXPECT (<kondisi>) [ON VIOLATION DROP ROW | FAIL]` di stream pipeline: dicek di jalur tulis full dan keyed; tanpa `ON VIOLATION` baris ditulis dan dihitung. Migrasi engine 0049.
- [x] Hitungan baris gagal per expectation di `SHOW PIPELINE EVENTS` (kind `expectation`, kolom `row_count`)
- [x] `ON VIOLATION QUARANTINE INTO <tabel>`: baris gagal ditulis ke tabel Iceberg milik pengguna (kolom hasil menurut nama, plus `expectation` dan `run_id`), dengan hak `INSERT` pemilik pipeline. Run yang gagal setelah itu meninggalkan barisnya dengan `run_id`-nya.
- [ ] `EXPECT` di dynamic table dan COPY INTO
- [ ] Tes, docs, PR

#### FEAT-5: G5 APPLY CHANGES dan SCD tipe 1/2

- [x] `CREATE STREAM PIPELINE ... APPLY CHANGES KEYS (...) SEQUENCE BY kolom [APPLY AS DELETE WHEN ...] [COLUMNS * EXCEPT (...)] [STORED AS SCD TYPE 1 | 2]`: target adalah lipatan baris perubahan per kunci (satu plan window di `lakespace-sql`, dipakai run penuh dan run per kunci). Tipe 2 menambah `valid_from`/`valid_to`.
- [x] Event terlambat masuk sesuai urutan sequence, hapus menghapus kunci (tipe 1) atau menutup versi (tipe 2), sequence `NULL` dilewati, seri pada sequence yang sama: hapus menang lalu urutan kolom.
- [x] Tes unit lipatan, tes parser, tes stack (`apply_changes_fold_late_and_deleted_changes_by_key`), docs 13-stream-pipelines dan pipelines.md. Belum: `SCHEMA_EVOLUTION` dengan APPLY CHANGES; tiap run membaca ulang semua perubahan kunci yang tersentuh.

#### FEAT-6: G6 MERGE lanjutan

- [x] `MERGE WITH SCHEMA EVOLUTION INTO ...`: kolom sumber yang dibaca klausa `ALL BY NAME` dan belum ada di target ditambahkan lebih dulu seperti `ALTER TABLE ... ADD COLUMN` (hak `ALTER`, nullable). Belum di dalam `BEGIN`; kolom tetap ada bila tulisan kemudian gagal. `SCHEMA_EVOLUTION` pada stream pipeline tetap berlaku untuk target pipeline.
- [x] `WHEN NOT MATCHED BY SOURCE [AND <kondisi>] THEN UPDATE SET | DELETE` dilayani engine: kondisi dan nilai hanya membaca baris target, writer membaca semua file target dan commit sebagai satu snapshot. Belum tersedia di dalam `BEGIN`.

#### FEAT-7: I6 replay dan backfill pipeline

- [x] `ALTER STREAM PIPELINE p REPLAY FROM TIMESTAMP => ...` (migrasi engine 0047): run `replay` membaca ulang perubahan sumber sejak snapshot pada instant itu (atau input terbit, mana yang lebih lama) dan menulis ulang key/grup yang tersentuh. Mode `aggregate`/`incremental` atau riwayat yang sudah kedaluwarsa dihitung ulang penuh. Belum diuji end to end di stack Iceberg lokal.

#### FEAT-8: G3 monitor kualitas dan anomali per tabel

- [ ] Gabungkan volume, tingkat NULL dan kesegaran per snapshot dengan `CREATE MODEL TYPE=ANOMALY`. Pakai ulang pengukuran kesegaran per tabel dari FEAT-1.

### Tahap 3: alur dev ke prod

- [ ] FEAT-9: G19/I2 branch dan tag Iceberg, write-audit-publish (pipeline menulis ke branch, tes dijalankan, publikasi ke main kalau lolos)
  - [x] `ALTER TABLE t CREATE [OR REPLACE] BRANCH | TAG [IF NOT EXISTS] n [AT | BEFORE (...)] [RETAIN d]`, `DROP BRANCH | TAG [IF EXISTS]`, `SHOW BRANCHES IN TABLE t`, baca `AT (BRANCH => ...)` / `AT (TAG => ...)`, clone dan DIFF dari branch atau tag. Satu commit metadata di bawah commit gate; expire dan orphan menjaga snapshot yang dirujuk (NSQL-DDL-033, [tes stack](engine/crates/lakespace-gateway/tests/it/binary/refs.rs)).
  - [x] `INSERT INTO t AT (BRANCH => 'b')` lewat protokol intent (base, requirement dan recovery memakai branch itu; main tidak berubah), lalu `ALTER TABLE t PUBLISH BRANCH b` sebagai fast-forward ke main, ditolak kalau main sudah bergerak (NSQL-DDL-034, [tes stack](engine/crates/lakespace-gateway/tests/it/binary/wap.rs)).
  - [ ] Tulis ke branch untuk UPDATE, DELETE, MERGE, INSERT OVERWRITE, COPY INTO dan pipeline.
- [ ] FEAT-10: I1 lingkungan dev berbasis branch (`CREATE ENVIRONMENT dev FROM main`, `PROMOTE ENVIRONMENT`)
  - [x] `CREATE | DROP | PROMOTE ENVIRONMENT name [IN SCHEMA s]`, `USE ENVIRONMENT name | NONE`, `SHOW ENVIRONMENTS`: branch bernama sama di setiap tabel Iceberg schema; baca dan INSERT di sesi lewat branch; PROMOTE memeriksa semua tabel dulu lalu mempublikasikan per tabel, bisa diulang (NSQL-DDL-035, [tes stack](engine/crates/lakespace-gateway/tests/it/binary/environments.rs)).
  - [ ] UPDATE, DELETE, MERGE dan COPY INTO di dalam environment; PROMOTE atomik lintas tabel.
- [x] FEAT-11: I3 DIFF data bawaan. `SELECT * FROM DIFF(a, b) KEY (k)` dijabarkan planner Rust menjadi FULL JOIN pada kunci, dengan `diff$action`, nilai baru (lama untuk DELETE) dan `diff$changed`. Tiap input bisa tabel, tabel dengan AT/BEFORE atau query; grant dan kebijakan role berlaku per input (NSQL-QRY-020, [tes sesi](engine/crates/lakespace-sql/tests/it/diff.rs)). Contoh /docs dijalankan oleh job docs-examples di CI.
- [ ] FEAT-12: I5 tes pipeline di SQL dan CLI (`CREATE TEST ... FOR STREAM PIPELINE`, JUnit XML)
- [ ] FEAT-13. I14 masih memerlukan alur pengembangan lokal satu executable tanpa Docker. Penyatuan peran mesin di `dfb9573e` belum menyediakan seluruh layanan lokal.
- [ ] FEAT-14: G7 proyek transformasi dengan Git dan CI (adapter dbt lewat protokol MySQL sebagai langkah cepat)
- [ ] FEAT-15: G4 lanjutan, SQL scripting (DECLARE, IF, LOOP) dan stored procedure

### Tahap 4: keterbukaan dan lineage

- [ ] FEAT-16: G13 katalog Iceberg REST untuk Spark, Trino, DuckDB dengan kredensial per tabel; tabel berkebijakan baris/masking hanya lewat view aman
- [ ] FEAT-17. G24/I16. Gunakan kembali [Flight SQL](engine/crates/lakespace-gateway/src/flight.rs) dan pemeriksaan identitas yang ada. Tuntaskan kontrak publik Flight SQL/ADBC, protokol PostgreSQL, REST SQL API, SDK Python, CLI dan server MCP yang patuh role.
- [ ] FEAT-18. G15/I4. Lanjutkan [lineage sumber per statement](engine/crates/lakespace-gateway/src/lineage.rs) ke lineage per kolom, ekspor OpenLineage dan `SHOW IMPACT OF ...`.
  - [x] Lineage per kolom untuk `INSERT ... SELECT` dan CTAS: planner Rust (`plan/column_lineage.rs`) menelusuri kolom sumber tiap kolom target, disimpan di catatan lineage per statement (migrasi engine 0050). `SHOW COLUMN LINEAGE IN TABLE t` dan `SHOW IMPACT IN TABLE t` hanya menampilkan tabel yang boleh dibaca role (NSQL-SHOW-011, [tes stack](engine/crates/lakespace-gateway/tests/it/binary/column_lineage.rs)).
  - [ ] Lineage per kolom untuk MERGE, UPDATE, COPY INTO, transaksi eksplisit dan refresh dynamic table/pipeline.
  - [ ] Ekspor OpenLineage (facet columnLineage) dan panel kolom di Catalog.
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

- [x] Rancangan: tipe `VECTOR(FLOAT|INT, n)` (list Iceberg + `lakespace.declared-types`), fungsi jarak satu implementasi di `lakespace-sql` (`plan/vectors.rs`)
- [x] REV-5 — Setujui prototipe sesuai urutan di bagian 1.
- [x] Tipe, cast, cek tulis, pencarian tepat top-k, tes (NSQL-TYPE-015), docs; A/B cosine 100k x 768: 164 ms vs 503 ms jalur DataFusion lama
- [ ] Indeks ANN (HNSW per file data, Rust murni) dengan benchmark recall dan latensi
- [ ] Hybrid search (vektor + teks)

#### FEAT-25: geospasial

- [x] Rancangan: tipe `GEOGRAPHY` (WKB di kolom binary Iceberg) dan fungsi `ST_*` di engine Rust (GeoRust: `geo`, `wkb`); SedonaDB tidak dipakai agar tidak ada engine kedua
- [x] REV-5 — Setujui prototipe sesuai urutan di bagian 1.
- [x] Implementasi, tes, docs (NSQL-FN-009; grammar/query.md §3.5; /docs "Places and distances")
- [ ] `GEOMETRY` (koordinat datar) dan indeks spasial (filter `ST_DWITHIN` tanpa pruning)

#### FEAT-26: Python UDF

- [ ] Rancangan (OpenSandbox dengan batch Arrow, atau WASM lewat wasmtime)
- [x] REV-5 — Setujui prototipe sesuai urutan di bagian 1.
- [ ] Isolasi: tanpa kredensial infrastruktur, tanpa mount host
- [ ] Implementasi, tes, docs

#### FEAT-27: rewrite query ke materialized view

- [x] Rancangan: kesetaraan persis, aturan freshness, governance, A/B
- [x] REV-4 — Izinkan rewrite hanya untuk plan yang setara persis dengan sumber, snapshot dan kebijakan yang sama. Periksa akses ke sumber dan MV. Gunakan plan awal bila MV terlambat atau bukti tidak lengkap.
- [x] Implementasi v1 di planner Rust (`lakespace-sql` `plan/rewrite.rs`): query utuh yang teksnya (nama tabel lengkap, huruf kecil, tanpa spasi) sama dengan definisi dynamic table dibaca dari snapshot terbitnya, bila snapshot sumber sama persis dengan yang diikat query, role boleh membaca DT tanpa filter atau mask DT sendiri, dan digest kebijakan sumber sama. Selain itu query berjalan apa adanya (NSQL-QRY-021, [tes sesi](engine/crates/lakespace-sql/tests/it/answered.rs), [tes stack](engine/crates/lakespace-gateway/tests/it/binary/answered.rs)). Docs grammar query.md §2.8 dan /docs "Queries answered from a dynamic table".
- [ ] Rewrite sebagian: subquery atau query yang menambah filter, `ORDER BY`, `LIMIT` atau agregasi ulang di atas definisi.

### Celah lain yang belum dijadwalkan

- [ ] FEAT-28: G8 notebook terjadwal dan berparameter sebagai task (task type `NOTEBOOK`)
- [ ] FEAT-29: G12 baca Avro dan ORC
- [ ] FEAT-30: G21 bloom filter saat tulis dan indeks pencarian
- [ ] FEAT-31: I11 Astro untuk data engineer (menulis pipeline, menjelaskan run gagal)
- [ ] FEAT-32: I12 asisten migrasi dari dialek lain memakai hint per ejaan
- [ ] FEAT-33: I13 Autopilot untuk desain tabel (CLUSTER BY, partisi, TARGET_LAG)
- [ ] FEAT-34: I15 database contoh bawaan (TPC-H, SSB, data docs)
- [x] FEAT-35: `AI_EMBED` disebut di /docs (halaman AI providers) tapi tidak ada di engine: docs diperbaiki (tujuh fungsi yang bisa dipanggil, baris `AI_EMBED` hanya menyimpan model embedding)
- [x] FEAT-35b: fungsi SQL `AI_EMBED(teks)` sungguhan: model embedding dipilih di LakeStudio (baris `AI_EMBED`), hasil `ARRAY(REAL)` untuk di-cast ke `VECTOR` (FEAT-24)

**Ditunda tanpa jadwal** — Data sharing (G16) serta pembacaan Delta dan Hudi.

---

## 5. Batas fitur yang sudah ada

### LIM-1: stream pipeline

Dari #871 dan #888.

- [x] State agregat mencakup `MIN`, `MAX` dan `HAVING` atas kolom hasil: nilai ekstrem disimpan beserta hitungan non-NULL; grup dihitung ulang dari sumber hanya bila baris yang dihapus memegang ekstremnya atau `HAVING` mungkin menyembunyikannya sebelumnya. Tes unit membandingkan setiap langkah dengan hitung ulang penuh; tes end to end `extremes_and_having_keep_aggregate_state` di stack katalog.
- [ ] `SUM` atas `DOUBLE`/`REAL`, `HAVING` atas agregat yang tidak tampil, dan `SCHEMA_EVOLUTION = ON` masih `grouped` (hitung ulang grup yang tersentuh). Pipeline `grouped` yang sudah ada tetap `grouped` sampai dibuat ulang.
- [ ] Outer join, window, subquery, `UNION`, `LIMIT` dan agregat tanpa `GROUP BY` dihitung ulang penuh
- [ ] Pipeline membuat target sendiri; belum bisa `INTO` tabel yang sudah ada
- [ ] Sumber harus tabel LakeSpace di database yang sama; sumber dynamic table atau pipeline lain dihitung ulang penuh
- [x] REV-7 — Pertahankan kolom internal `lakespace$` pada target fisik. Publikasikan hanya proyeksi kolom bisnis melalui akses yang tunduk pada kebijakan. Pembaca Iceberg langsung masih bisa melihat kolom internal.

### LIM-2: Auto Loader

- [ ] Stage eksternal yang ditulis tool lain tetap di-poll sesuai jadwal pipe (tanpa notifikasi file dari storage)
- [x] REV-8 — Gunakan `CLEAN_SOURCE` hanya dengan persetujuan eksplisit untuk folder eksklusif. Biarkan nonaktif pada sumber bersama karena semua pembaca terkena dampaknya.

### LIM-3: perawatan tabel otomatis

- [x] REV-9 — Pertahankan retensi otomatis dari tabel, lalu schema, lalu satu hari. Lindungi pin dan konsumen. Pembersihan orphan tetap manual.
Pembersihan orphan dan TTL baris tetap manual sesuai keputusan Wave.

### LIM-4: governance

- [x] [Issue #385](https://github.com/dwickyfp/lakespace/issues/385) — Gateway memeriksa skema pada pembaruan policy store walaupun revisi PostgreSQL tetap. Kompilasi lama tidak dapat menimpa hasil yang lebih baru. Uji Iceberg menolak akses setelah nama kolom bermasker berubah dan kembali memberi hasil bermasker setelah nama dipulihkan, tanpa restart. Lihat [policy store](docs/architecture/native-engine/POLICY_STORE.md).
- [ ] Tinjau cakupan grant yang tersisa. Hak ALERT dilacak di FEAT-3. R2 selesai. Policy store PG sudah menerapkan row access dan masking.
- [x] `SHOW QUERIES` dan `DESCRIBE QUERY` menampilkan statement yang menunggu admission pool sebagai `queued`, dengan aturan `IN USER`/`IN ACCOUNT` yang sama. [Coordinator](engine/crates/lakespace-gateway/src/coordinator.rs) menyimpannya di memori sampai admission selesai, jadi jalur statement tidak menulis ke PostgreSQL tambahan. Batas: antrean instance gateway lain tidak terlihat.

---

## 6. Stabilitas, tes dan QA

### STAB-1: sisa temuan audit stabilitas

Audit 28 Desember; perbaikan pertama di #877 (merged), lanjutan di #882.

- [x] #906 membagi indeks menjadi 64 bagian untuk mengurangi perebutan mutex global.
- [x] #906 mempertahankan file yang masih dipakai saat EXPIRE. Jika inventaris gagal dibaca, seluruh lokasi masih dapat dikeluarkan.
- [x] [Dekode serentak](engine/crates/lakespace-iceberg/src/decoded.rs) menunggu pengisian oleh pembaca lain hingga satu detik. Counter baru `decoded_fill_waits`, `decoded_fill_wait_timeouts`, `decoded_fill_wait_misses`, `decoded_fill_wait_micros` dan `decoded_fill_unshared` mencatatnya. Dengan batas 32 penunggu, 64 dan 128 sesi dingin pada satu row group mendekodenya 8 kali. Batas naik ke 256, dan uji 1 sampai 256 sesi kini mendekode sekali tanpa timeout atau pembacaan ulang.
- [x] [Cache daftar berkas](engine/crates/lakespace-iceberg/src/planner.rs) kini memakai manifest list dan ID snapshot, maksimal 64 entri. [Uji fixture](engine/crates/lakespace-iceberg/tests/it/read_caches.rs) memastikan baca terkini sesudah commit memakai snapshot baru beserta deletion vector-nya. Time travel lewat metadata yang lebih baru tidak membaca manifest lagi dan merencanakan berkas yang sama.
- [x] Lease [batch konsumsi](engine/crates/lakespace-gateway/src/consume.rs) turun dari enam jam ke dua menit dan diperbarui tiap 30 detik selama statement berjalan. Stream milik proses mati kini dipulihkan dalam satu lease. [Uji stack](engine/crates/lakespace-gateway/tests/it/consume.rs) memeriksa klaim yang diperbarui tetap bertahan, klaim yang berhenti dipulihkan, dan empat pemulih serentak memajukan offset satu kali.
- [x] #910 mengizinkan perubahan yang menunggu setelah compaction gagal.
- [x] [Antrean ulang task](backend/app/modules/task_orchestration/worker_service.py) dulu memproses kandidat satu per satu: delapan run 0,2 detik butuh 1,6 detik, dan run panjang menahan pass berikutnya. Kini kandidat berjalan berdampingan dalam slot eksekusi (0,4 detik pada empat slot). Satu pass menunggu paling lama satu interval, dan run yang masih berjalan tidak digerakkan dua kali. Pengiriman ganda tetap dicegah oleh klaim graph run berbasis generasi lease.

### STAB-2: pembatalan job Ballista

- [x] Uji timeout dan putus koneksi melalui Flight SQL pada satu-satunya slot executor Ballista. Kueri berikutnya selesai di executor yang sama saat respons katalog pertama masih ditahan. Lihat [pengujian worker](docs/architecture/native-engine/DISTRIBUTED_WORKERS.md#tests).
- [x] Saat scheduler berhenti, gateway membaca secara lokal. Setelah scheduler pengganti aktif di alamat yang sama, sesi Flight SQL yang sama kembali memakai executor. Ketiga executor tetap hidup di satu host.
- [x] #882 menguji pembersihan direktori shuffle lama dan mempertahankan file baru.

### STAB-3: kebenaran setelah upgrade

- [x] #893 dan #882 mencatat 22/22 di semua jalur SF1 yang diuji. #893 juga memverifikasi 22/22 di SF5.
- [ ] [Versi yang dikunci](engine/Cargo.toml) adalah Ballista 56.0.0 dan DataFusion 56.1.0. Per 1 Januari 2027 keduanya versi terbaru di crates.io, jadi belum ada upgrade. Evaluasi versi Ballista berikutnya saat rilis, dengan uji hasil lokal dan terdistribusi.

### STAB-4: bug upstream yang memengaruhi kita

- [x] [DataFusion #25244](https://github.com/apache/datafusion/issues/25244) ditutup pada 15 September 2026. Isu ini menyangkut filter yang jatuh pada kolom lain dengan nama sama.
- [x] Pada DataFusion 56.1 yang dikunci, [uji fixture](engine/crates/lakespace-iceberg/tests/it/read_caches.rs) `join_filters_follow_columns_with_the_same_name` memeriksa filter dinamis join pada dua sisi tabel yang sama, termasuk sisi yang menukar `id` dan `qty` di bawah nama satu sama lain. Filter sampai di scan dan kedua jawaban sama dengan hasil yang dihitung langsung.
- [ ] Pertahankan pembatasan pushdown sampai biaya jalur terkait diukur di [PERF-2](#perf-2-read-path-fase-2).

### STAB-5: tes terdistribusi multi-host

- [x] REV-6 — Jalankan setelah hasil satu host benar dan stabil, saat tersedia dua host uji terisolasi atau lebih. Uji kegagalan executor dan pemulihan sebelum klaim HA.
- [x] Langkah benchmark multi-host, syarat lulus dan ukurannya tercatat di [runbook validasi produksi](deploy/production/PRODUCTION_VALIDATION.md#5-multi-host-benchmarks-stab-5-r23-r25-to-r27).
- [ ] Bangun TLS antara gateway, scheduler dan eksekutor. Eksekutor tidak boleh berjalan di host lain sebelum itu.
- [ ] Jalankan job Benchmarks multi-host pada dua host uji atau lebih (juga syarat R23 dan R25–R27)

Proses yang berjalan pada satu host hanya membuktikan pemulihan di host itu.
Pengalihan lintas host produksi dilacak di [validasi produksi](#validasi-produksi-di-luar-p0).

### STAB-6: QA fitur menyeluruh

[Matriks QA](docs/architecture/production-refactor/FEATURE_QA.csv) mencatat
750 baris dan 2.279 sel `NOT_RUN` pada empat dimensi. Satu baris dapat
memiliki beberapa sel terbuka. Hasil parsial, gagal dan pengecualian pemilik
tetap mengikuti [catatan QA](docs/architecture/production-refactor/DELIVERY_STATUS_AND_QA_BACKLOG.md#whole-feature-qa-still-outstanding).

| Dimensi | Skenario normal | Input tidak valid | Otorisasi | Kegagalan dependensi |
|---|---:|---:|---:|---:|
| Sel `NOT_RUN` | 680 | 736 | 128 | 735 |

- [ ] Identitas dan governance: login/logout, perubahan role bersamaan, masking/filter, audit, akses lintas user
- [ ] Data/SQL: Explorer, DDL/DML, view, stage, katalog, Pipes, proxy MySQL, termasuk kasus izin dan kegagalan dependensi
- [ ] Tasks/Streams: jadwal, DAG, overlap, cancel/retry, offset, pemulihan crash
- [ ] Workspace/Notebook, Studio/Dataviz, AI/ML, Operasi, UI/docs, Konkurensi/fault, Sandbox/keamanan (daftar lengkap di DELIVERY_STATUS)
- [x] Penguncian dan penghapusan akun lewat Users dan SQL membatalkan sesi web lama. Tes PG18 dengan FakeRedis memeriksa buka kunci dan pembuatan ulang akun.
- [x] Chromium mengirim permintaan HTTP ke dua proses FastAPI dengan PG18 dan Redis bersama pada satu host. Sesi lama ditolak setelah akun dibuka atau dibuat ulang. Sesi baru dan akun lain tetap berfungsi.
- [x] Uji MySQL lewat TLS pada koneksi aktif setelah akun dikunci, dihapus atau role dicabut. Perintah berikutnya ditolak. Statement yang sedang berjalan boleh selesai.
- [x] Delapan endpoint pengelolaan role diuji lewat FastAPI dengan PG18 dan FakeRedis.
  Tes memeriksa perubahan anggota, audit, pencabutan role aktif, penolakan saat
  role admin tidak aktif, dan respons 503 saat epoch metadata berubah.
- [x] Agen menunggu PostgreSQL mencatat permintaan sebelum menampilkan kartu.
  Izin percakapan berlaku setelah proses pemilik berhasil mengambil persetujuan.
  Proses lain atau proses yang masa sewanya habis tidak bisa mengambilnya.
- [ ] Pulihkan giliran agen yang dijeda setelah proses dimulai ulang.
  [Persetujuan](backend/app/modules/assistant/consent.py) kedaluwarsa saat
  masa sewa habis. Pastikan pemulihan tidak menggandakan efek tindakan agen.

### STAB-7: tes yang tidak stabil

- [x] Tes editor notebook frontend timeout di CI #897: tokenisasi Monaco lebih lama dari batas default `expect.poll` (1 detik) di runner sibuk; batasnya jadi 5 detik, asersi tidak diubah
- [x] #906 membatasi pemeriksaan CTAS pada nama tabel milik tes.
- [x] #909 menangani 502 saat upstream menutup koneksi sebelum header pada pembacaan tanpa body.

### STAB-8: gerbang M6 dan benchmark bertanda tangan W5 R14

- [x] REV-12 — Terima [laporan SF1 historis W5 R14](docs/architecture/native-engine/BASELINE.md#w5-r14-sign-off) setelah verifikasi log asli. Validasi produksi tercatat terpisah.
- [x] M6-001 sampai M6-005 dan M6-007 — Uji terisolasi untuk jaringan dan
  akses, pemulihan scheduler, batas beban kerja, observabilitas,
  pemulihan data serta pengalihan dan pemulihan rute canary.

Lihat [validasi produksi](#validasi-produksi-di-luar-p0) untuk tindak lanjut
di luar P0 dan [catatan yang ditunda](#catatan-di-luar-m6-dan-p0) untuk dua
keputusan yang ditangguhkan.

### STAB-9: oracle Iceberg Java di CI

Job CI "Engine stack gates (Iceberg Java oracle, ...)" memasang JDK 17 untuk
fixture Iceberg Java sebagai pembaca referensi. Engine tetap Rust.

- [x] REV-10 — Pertahankan Java di CI sebagai pembaca pembanding Iceberg. Engine produksi tetap Rust.

---

## 7. Operasi, upgrade dan deployment

### OPS-1: upgrade PostgreSQL 17 ke 18 untuk deployment lama

Perangkat upgrade #889 ada di `main`. Periksa versi per deployment sebelum
menjalankan langkah manual. Status di bawah memerlukan bukti dari operator
setiap lingkungan.

- [ ] Untuk deployment lama, ikuti [prosedur upgrade](scripts/postgres-upgrade.sh) saat layanan berhenti. `pg_upgrade` menyalin data ke volume baru dan mempertahankan volume PG17.
- [ ] Untuk stack lokal yang masih memakai PG17, gunakan alur `upgrade` di [skrip lokal](scripts/prod-local-up.sh).
- [x] [`postgres-release-pg17.sh`](scripts/postgres-release-pg17.sh) menyiapkan pelepasan: memeriksa versi, cluster 18 yang berhenti bersih dan tidak ada container yang memakai volume, lalu mengarsipkan volume 17 terenkripsi sebelum menghapusnya. Tanpa `POSTGRES_RELEASE_CONFIRM` skrip tidak menghapus apa pun. [Cek CI](deploy/production/check-postgres-upgrade.sh) mengujinya pada volume sekali pakai, termasuk pemulihan dari arsip.
- [ ] Lepas volume PG17 di deployment (hapus data butuh persetujuan Wave)

### OPS-2: backup kunci

- [x] [`backup-secrets.sh`](deploy/production/backup-secrets.sh) mencadangkan `secrets/` terenkripsi, termasuk `gateway_notification_key` dan `gateway_cache_key`. Skrip memverifikasi dan memulihkan berkas yang hilang tanpa menimpa yang berbeda. [Cek CI](deploy/production/check-backup-secrets.sh) menguji passphrase salah, arsip rusak, pemulihan pemilik dan mode, serta penolakan kunci yang berbeda.
- [x] Cek CI yang sama menjalankan `init-secrets.sh` dua kali dan memastikan kunci cache dan notifikasi tidak dibuat ulang.
- [ ] Jalankan backup ini di deployment bersama checkpoint off-host setiap malam (perlu operator).

### OPS-3: RustFS 1.1.0

- [x] [Compose satu host](deploy/production/compose.yaml) dan [multi-node](deploy/production/compose.multi-node.yaml) sudah mengunci image RustFS 1.1.0.
- [ ] Cadangkan data sebelum upgrade di tempat pada deployment lama. Catat versi yang benar-benar berjalan. Downgrade tidak didukung.
- [ ] Periksa kebijakan bucket di deployment. Kunci objek yang tidak ada dapat menghasilkan 403 bila pemanggil tidak memiliki `ListBucket`. Lihat [RustFS #9569](https://github.com/rustfs/rustfs/pull/9569).

### OPS-4: upgrade yang tersisa

- [x] iceberg-rust naik dari `1d4c20a0` ke `222ce2cc` (main 30 Desember 2026, 92 commit, tetap Arrow 60). #3784 hanya mengubah implementasi `Catalog`, dan LakeSpace memakai katalog REST. #3870 menyimpan manifest yang sudah di-parse di cache objek tiap tabel (32 MiB). Kesalahan commit kini dibedakan antara konflik dan hasil yang tidak diketahui. Status tidak diketahui dilaporkan sebagai `LAKESPACE_COMMIT_OUTCOME_UNKNOWN`, tidak pernah sebagai ajakan mengulang.
- [x] [Runtime notebook](docker/notebook-runtime/requirements.lock) naik ke DuckDB 2.0.1, sama dengan [benchmark](backend/tests/benchmark/engine/README.md). Hanya DuckDB yang berubah di lock.

### OPS-5: frontend setelah upgrade besar

- [ ] Periksa manual alur Dialog biasa setelah upgrade. #911 sudah menguji pembukaan ulang AlertDialog di Chromium.
- [ ] [Lockfile](frontend/pnpm-lock.yaml) masih memakai `@hookform/resolvers` 7.0.35. Tinjau upgrade yang memenuhi `minimumReleaseAge` pnpm.

### OPS-6: ukuran disk cache data per host

- [x] REV-2 — Anggarkan 16 GiB untuk setiap proses cache di host.
- [x] Pada konfigurasi proses, set `LAKESPACE_GATEWAY_DATA_DISK_CACHE_BYTES` atau `LAKESPACE_EXECUTOR_DATA_DISK_CACHE_BYTES` ke `0` untuk menonaktifkannya. Saat aktif, sisihkan juga memori antrean dan flusher sesuai `data_disk_memory` di `io_cache.rs`.

### OPS-7: pemulihan bencana

- [x] [Periksa Object Lock](engine/README.md#keep-a-copy-off-the-host)
  untuk setiap versi berkas dan objek unik. Verifikasi digest dan pastikan
  semua versi terlindungi bersama selama 90 hari sejak unggahan terakhir.
- [x] [Uji kehilangan layanan PG18](docs/architecture/native-engine/W5_CUTOVER_PLAN.md#recovery-drills-r13)
  hingga transaksi baru tercatat dan kedua snapshot terbaca.
- [ ] Retensi off-host 90 hari dengan object lock dikonfigurasi di produksi (keputusan 6 Desember)
- [x] Drill off-host pada ukuran terbesar yang bisa dijalankan satu host cloud (1 Januari 2027, `LAKESPACE_DR_ORDERS=50000000`): 50 juta baris, 31 objek, 151,6 MB. Checkpoint 2,9 detik, salin 5,1 detik, retensi COMPLIANCE 90 hari terverifikasi. Setelah checkpoint lokal dan objek tabel dihapus, fetch 2,3 detik, muat ulang objek 0,7 detik, restore 4,1 detik sampai `VERIFIED`, dan total serta jumlah per wilayah cocok. Pemulihan dari salinan 7,3 detik, dari kehilangan sampai baca 29 detik. Object store salinan masih berjalan di host yang sama.
- [ ] Restore site-loss berwaktu pada ukuran produksi di host terpisah (perlu lingkungan produksi, lihat [runbook](deploy/production/PRODUCTION_VALIDATION.md#3-disaster-recovery-at-production-size-ops-7))
- [ ] Replay konektor produksi dan DR-006. Uji #921 mencakup permintaan
  setelah peran dicabut. Periksa juga transaksi yang sudah diterima
  katalog ketika kendali beralih ke penulis pengganti.

### OPS-8: batas ukuran bundle frontend

- [x] REV-11 — Terima batas 4,2 MB untuk versi dependensi #886. Pertahankan pemeriksaan CI dan ukur setiap kenaikan.

---

## 8. Dokumentasi

### DOC-1: tindak lanjut setelah #875 merge

- [x] README, engine/README dan DATA_CACHE_DESIGN mencatat blok 256 KiB dan konfigurasi disk.
- [x] Panduan produksi menjelaskan ukuran cache sesuai pool dan backup sebelum upgrade RustFS 1.1.0.
- [x] Bagian Open risks dan Planned di PERFORMANCE_HISTORY sudah mengacu ke hasil #870 dan langkah berikutnya.

### DOC-2: dokumentasi fitur yang sedang jalan

- [x] #893 dan hasil akhir benchmark masuk dalam PERFORMANCE_HISTORY. Desain ada di DATA_CACHE_DESIGN.
- [x] #897 tercantum di panduan Tasks dan referensi SQL.
- [ ] Pengetahuan Astro untuk alert, notifikasi dan pipeline events
- [x] Perbaiki `AI_EMBED` di halaman AI providers (FEAT-35)
- [x] Lag dan durasi per run: kolom `duration_ms` (run, load, refresh yang selesai) dan `lag_ms` (refresh yang terbit: waktu publikasi dikurangi waktu commit snapshot sumber tertua yang diterapkan, kini dicatat juga oleh run per kunci; migrasi engine 0051). Baris yang di-drop atau dikarantina tetap event `expectation` dengan `row_count`.
- [x] Cocokkan baris I10 dan I9 pada dokumen riset eksternal dengan #897 dan #904. Dicocokkan (#953) dan dokumen riset diperbarui 2 Jan 2027 atas izin pemilik, revisi dokumen 18:
  - I9 (#904, di main): dokumen sekarang menulis `SET FRESHNESS = 1 HOUR`, `SHOW FRESHNESS`, `information_schema.table_freshness` dan notifikasi lewat `FRESHNESS_INTEGRATION`, sesuai [ddl.md](docs/architecture/native-engine/grammar/ddl.md). Baris status menulis I9 selesai.
  - I10 (#897, di main): dokumen sekarang menulis `SHOW PIPELINE EVENTS` dan `information_schema.pipeline_events` dengan kolom yang ada di [events.rs](engine/crates/lakespace-sql/src/plan/events.rs), termasuk baris yang gagal tiap expectation sebagai event `expectation` dengan `row_count` (#947), dan mencatat bahwa lag dan durasi per run belum ada.

### DOC-3: kesehatan kode

- [x] Tidak ada TODO atau FIXME di kode LakeSpace; satu-satunya ada di file proto Spark Connect bawaan upstream

---

## 9. Rebrand

### REB-1: fase R8 (guard akhir)

- [x] #908 mempertahankan 406 rujukan historis. Tinjauan 35 baris berikutnya memperbarui nama yang aktif dan membatasi pengecualian historis per file.
- [x] R8 selesai. Guard aktif dengan batas nol di semua area. Alias baca notebook lama tetap didukung.
- [x] Perbarui [catatan rebrand](docs/roadmap/REBRAND.md) dan status R8b di DELIVERY_STATUS_AND_QA_BACKLOG.
