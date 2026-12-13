# MEC WSM Task Offloading

Kontroler *task offloading* untuk jaringan 5G dengan Multi-access Edge Computing (MEC). Kontroler memilih situs
eksekusi task untuk trafik dari UE: **LOCAL** (edge gNB tempat UE terhubung), **NEIGHBOR** (edge gNB tetangga),
atau **CORE** (server di 5G core). Pemilihan memakai **Weighted Sum Model (WSM)** atas dua kriteria, yaitu RTT ke
setiap situs dan beban CPU layanan di setiap situs. Keputusan diterapkan lewat DNS: nama layanan
`<profil>.face.mec.local.` dijawab dengan IP situs yang terpilih.

Repositori ini berisi kode teknis yang dipakai pada eksperimen utama skripsi. Isinya kontroler, tiga Pod
Kubernetes, layanan uji `profile-svc`, generator trafik, skrip operasi testbed, evaluator per run, dan skrip
statistik. Hasil run, naskah, dan dokumen catatan tidak disertakan.

**Versi kode eksperimen.** Seluruh 28 run eksperimen utama memakai commit `fe13ebdcb49c` di repositori kerja. Kode di
repositori ini berasal dari commit tersebut setelah penamaan ulang komponen (`mec-ed` menjadi `mec-wsm`) dan perapian
komentar. Logika keputusan dan parameternya tidak berubah.

## Daftar isi

- [Gambaran sistem](#gambaran-sistem)
- [Cara kontroler mengambil keputusan](#cara-kontroler-mengambil-keputusan)
- [Struktur repositori](#struktur-repositori)
- [Prasyarat](#prasyarat)
- [Menjalankan satu run di testbed](#menjalankan-satu-run-di-testbed)
- [Desain eksperimen](#desain-eksperimen)
- [Log dan evaluasi](#log-dan-evaluasi)
- [Mencoba tanpa testbed](#mencoba-tanpa-testbed)
- [Batas keamanan](#batas-keamanan)
- [Catatan dan keterbatasan](#catatan-dan-keterbatasan)

## Gambaran sistem

Testbed terdiri dari tiga node Kubernetes (K3s): `gnb-2` (situs LOCAL, tempat UE terhubung lewat UERANSIM),
`gnb-3` (NEIGHBOR), dan `core-5g` (CORE). Setiap situs menjalankan satu replika layanan task `profile-svc`
dengan limit CPU 1 core. Kontroler berjalan sebagai tiga Pod di namespace `mec-task-offloading`:

| Pod | Node | Fungsi | Port |
|---|---|---|---|
| `mec-wsm-controller` | `core-5g` | Membaca CPU dari Metrics API dan RTT dari Pod probe, menghitung WSM, lalu menulis rute ke ConfigMap `mec-wsm-routing` | - |
| `mec-wsm-probe` | `gnb-2` (hostNetwork) | Mengukur RTT dari host `gnb-2` ke ketiga situs dan memeriksa jawaban DNS | TCP 18082 |
| `mec-wsm-dns` | `gnb-2` (hostNetwork) | DNS terisolasi yang menyajikan rute dari `mec-wsm-routing` | UDP/TCP 15353 (loopback), state HTTP 18766 |

Generator trafik (`tools/pod/wsm_pod_traffic.py`) berjalan di host `gnb-2`, bukan di Pod, karena tunnel UE
`uesimtun0` hanya ada di jaringan host itu. Trafik *foreground* yang diukur keluar lewat sesi PDU UE.
Trafik *background* dikirim langsung dari host untuk membuat beban di ketiga situs.

```mermaid
flowchart LR
    subgraph core-5g
        C[mec-wsm-controller]
        M[(Metrics API)]
        R[(ConfigMap<br/>mec-wsm-routing)]
        S3[profile-svc CORE]
    end
    subgraph gnb-2
        P[mec-wsm-probe]
        D[mec-wsm-dns<br/>127.0.0.1:15353]
        T[wsm_pod_traffic.py<br/>lewat uesimtun0]
        S1[profile-svc LOCAL]
    end
    subgraph gnb-3
        S2[profile-svc NEIGHBOR]
    end
    M -- CPU per Pod --> C
    P -- RTT per situs --> C
    C -- PATCH state.json --> R
    R -- dibaca tiap POLL_S --> D
    T -- query DNS --> D
    T -- POST /task --> S1 & S2 & S3
```

Satu siklus keputusan berlangsung setiap 15 detik:

1. Kontroler meminta probe mengukur RTT ke ketiga situs, lalu membaca pemakaian CPU `profile-svc` dari Metrics API.
2. Kontroler menghitung biaya WSM tiap situs, menghaluskannya dengan EWMA, lalu menjalankan gerbang stabilisasi.
3. Jika keputusannya pindah, kontroler menulis `state.json` baru ke `mec-wsm-routing`. Kontroler menunggu sampai
   DNS di `gnb-2` benar-benar menjawab IP baru (UDP dan TCP) sebelum siklus dianggap selesai.
4. Setiap request foreground membaca state DNS sebelum dan sesudah query. Dengan begitu satu baris log tidak
   pernah mencampur dua keputusan.

## Cara kontroler mengambil keputusan

### Biaya WSM

Untuk setiap situs *s* ∈ {LOCAL, NEIGHBOR, CORE}:

```
cost(s) = w_latency * RTT(s) / lat_ref  +  w_cpu * CPU(s)
```

- `RTT(s)`: waktu TCP connect minimum (ms) dari probe `/health` dalam satu siklus (`latency_signal: tcp_connect_min`).
- `lat_ref`: 5 ms, untuk menormalkan RTT ke skala yang sebanding dengan CPU.
- `CPU(s)`: pemakaian CPU Pod `profile-svc` di situs itu dibagi limit CPU-nya (1 core), sehingga bernilai 0–1.
- Bobot eksperimen utama seragam, `w_latency = w_cpu = 0.5`, untuk semua profil (`legacy_weights` di
  `controller/parameter-policy.json`). Blok `profile_weights` di file yang sama adalah bobot per profil dari tahap
  sebelumnya dan tidak dipakai Pod kontroler.

Situs dengan biaya terendah menjadi kandidat. Jika biaya sama persis, urutan prioritasnya LOCAL, NEIGHBOR, CORE.
Input yang NaN, tak hingga, atau negatif menghentikan siklus; input seperti itu tidak pernah dipakai untuk memilih.

Contoh dengan bobot 0.5/0.5:

| Situs | RTT (ms) | CPU | Biaya |
|---|---|---|---|
| LOCAL | 1.0 | 0.95 | 0.5·1/5 + 0.5·0.95 = **0.575** |
| NEIGHBOR | 2.0 | 0.30 | 0.5·2/5 + 0.5·0.30 = **0.350** |
| CORE | 3.0 | 0.30 | 0.5·3/5 + 0.5·0.30 = **0.450** |

LOCAL sedang *hotspot*, jadi kandidatnya NEIGHBOR.

### Stabilisasi

Biaya mentah berfluktuasi, jadi kontroler tidak langsung pindah ke kandidat. Biaya dihaluskan dengan EWMA
(α = 0.3). Setelah itu `controller.stabilize()` memeriksa gerbang berikut secara berurutan:

| Urutan | Gerbang | Aturan | Hasil jika gagal |
|---|---|---|---|
| 1 | Kandidat = rute saat ini | Tidak perlu pindah | `HOLD current_is_best` |
| 2 | Histeresis relatif | (cost_now − cost_kandidat) / cost_now ≥ 0.20 | `HOLD hysteresis` |
| 3 | Selisih absolut | cost_now − cost_kandidat ≥ 0.11 (`delta_abs`) | `HOLD delta_abs` |
| 4 | Kesesuaian biaya mentah | biaya mentah kandidat ≤ biaya mentah terendah + 0.05 (`eps_raw`) | `HOLD raw_disagree` |
| 5 | Waktu tinggal minimum | ≥ 60 s sejak perpindahan terakhir (`min_dwell_s`) | `HOLD dwell` |
| 6 | Konfirmasi | 3 siklus berturut-turut lolos gerbang 2–4 (`confirm_cycles`) | `HOLD confirmation` |

Gagal di gerbang 2, 3, atau 4 mengulang hitungan konfirmasi dari nol. Aturan konfirmasinya `any_candidate`:
hitungan tetap berjalan walaupun kandidat berganti antara NEIGHBOR dan CORE. Kedua situs itu menanggung beban
background yang sama sehingga biayanya hampir seri. Jika semua gerbang lolos, aksinya `WOULD_SWITCH` dan rute
pindah ke kandidat siklus itu.

Semua parameter ada di satu file, `controller/parameter-policy.json`. Setiap nilai disertai alasan dan data
asalnya. Kontroler mencatat SHA-256 dari isi JSON kanonik file ini di setiap baris keputusan, sehingga setiap run
bisa dicocokkan dengan kebijakan yang dipakainya.

## Struktur repositori

```
controller/
  controller.py              WSM, EWMA, aturan seri, stabilize(); juga klien API Kubernetes in-cluster
  parameter-policy.json      semua parameter keputusan (di-hash per keputusan)
  parameter-policy-v7.json   salinan policy eksperimen utama, dicari evaluator lewat hash di manifest run
  parameter-policy-v4.json   policy pembanding yang dipakai raw_gate_replay.py
  service-target.json        definisi tiga situs profile-svc, port, path, sinyal latensi
  mec_dns_isolated.py        server DNS kecil (UDP+TCP) yang dipakai Pod DNS
  kubernetes_cpu.py          validasi snapshot CPU dari Metrics API
  offline.py                 replay keputusan dari fixture, tanpa jaringan
  experiment_logger.py       pencatat event
workload/profile-svc/
  app.py                     layanan uji: POST /task memakai CPU sesuai cpu_ms, GET /health
  Dockerfile, requirements.txt
deployment/profile-svc.yaml  Deployment dan Service profile-svc di ketiga situs (limit CPU 1 core)
deployment/mec-wsm/
  00-namespace.yaml          namespace mec-task-offloading
  00-rbac.yaml               ServiceAccount + Role minimal untuk kontroler dan Pod edge
  10-configmaps.yaml         mec-wsm-routing (rute) dan mec-wsm-run (parameter run, armed=false)
  30-controller.yaml         Deployment kontroler di node site=core
  40-probe.yaml              Deployment probe RTT di gnb-2 (hostNetwork)
  50-dns.yaml                Deployment DNS terisolasi di gnb-2 (hostNetwork)
tools/pod/
  build_code_configmap.py    kemas kode dari git HEAD menjadi ConfigMap mec-wsm-code (+ BUNDLE.json berisi hash)
  unpack.py                  langkah pertama setiap Pod: bongkar ConfigMap kode dan cek sha256 tiap file
  wsm_pod_controller.py      loop kontroler di Pod
  wsm_pod_probe.py           endpoint /rtt dan /dns di gnb-2
  wsm_pod_dns.py             DNS terisolasi yang membaca state.json lewat API
  wsm_pod_traffic.py         generator trafik Poisson (foreground lewat UE, background dari host)
  pod-run.sh                 langkah operator: build, preflight, apply, up, start, stop, down, collect, merge, finalize
  main-session.sh            satu sesi eksperimen utama (desain awal)
  main-session-r90.sh        satu sesi desain rasio-90 (S1 + S2), urutan metode lewat undian
  smoke-r90.sh               smoke run singkat untuk desain rasio-90
  merge_run.py               gabungkan log sisi kontroler dan sisi trafik menjadi satu direktori run
  split_mixed_run.py         pecah run campuran (S2) menjadi satu run per profil
tools/shadow/
  wsm_prelim_gnb2_runner.py  inti pengukuran: probe RTT, trafik, verifikasi DNS (diimpor Pod dan generator trafik)
  wsm_prelim_core_gateway.py pembaca snapshot CPU read-only dengan pemeriksaannya
  profile-svc-target.json    target default runner dan gateway jika dijalankan langsung; Pod memakai controller/service-target.json
tools/logschema/
  schema.py                  skema log JSONL (probe, cpu, decision, request, load) + manifest
  recompute.py               hitung ulang tabel keputusan dari log mentah, terpisah dari kode kontroler
tools/tahap_c/
  evaluate.py                verdict per run: PASS / FAIL / BLOCKED
  evaluate_s1.py             evaluator S1: validitas hotspot dari run Static Local pasangannya
  profile_check.py           isolasi profil, pelanggaran SLO per fase, replay bobot
  gap_replay.py              replay kontrafaktual stabilizer pada run yang terekam
  raw_gate_replay.py         replay gerbang eps_raw
  analyze_r90.py             statistik eksperimen utama: median selisih p95, CI BCa 95%, Wilcoxon eksak, Holm
  analyze_main.py            fungsi statistik yang dipakai analyze_r90.py
  plot_calibration.py        pembaca run dan grafik yang dipakai analyze_main.py (butuh matplotlib)
  freeze_check.py            cek hash file yang dibekukan dan kecocokan manifest run
  guard.sh                   guard klaster read-only di core-5g (baseline / check)
  watchdog.sh                pantau guard tiap 20 s dan hentikan generator trafik jika ada pelanggaran
experiments/config/
  main-experiment-freeze.json  konfigurasi eksperimen utama yang dibekukan (hash file, beban, skenario)
  ratio90-design.json          desain rasio-90: jadwal fase, laju per profil, replikasi
integration/
  real_wsm_dns_detect_bridge.py, isolated_wsm_dns_integration_test.py
                             resolver dan uji integrasi DNS->HTTP yang dipakai ulang oleh runner
```

### Catatan penamaan folder

Nama folder tidak diubah karena path-nya tercatat di `main-experiment-freeze.json`. Selama nama tetap,
`freeze_check.py` bisa memastikan file di repo ini sama dengan yang dipakai saat eksperimen.

- `tools/pod/` dan `tools/shadow/` berisi kode yang berjalan di Pod dan di host `gnb-2`, bukan hanya alat bantu.
  Nama `shadow` dan `prelim` dari uji pendahuluan, waktu kode ini masih dijalankan langsung di host dan
  keputusannya hanya dicatat tanpa mengubah rute DNS.
- `tools/tahap_c/` berisi evaluator dan pengaman eksperimen. Tahap C adalah tahap kalibrasi sebelum eksperimen
  utama, tempat kebijakan kontroler disetel dari v1 sampai v8. Label `tahap-c-v8` dan file
  `tahap_c_verdict.json` di hasil run berasal dari tahap ini.

## Prasyarat

**Testbed**

- Klaster K3s dengan node berlabel `site=core` (core-5g) dan node `gnb-2`, `gnb-3`, serta Metrics API aktif.
- Deployment `profile-svc-gnb2`, `profile-svc-gnb3`, dan `profile-svc-core` di namespace `mec-task-offloading`,
  masing-masing dengan limit CPU 1 core, `POST /task`, dan `GET /health` di port 8080. Kodenya ada di
  `workload/profile-svc/` dan manifestnya di `deployment/profile-svc.yaml`.
- UERANSIM di `gnb-2` dengan interface UE `uesimtun0` yang aktif.
- Image Python 3.11 untuk ketiga Pod. Manifest merujuk image registry lokal testbed dengan digest tetap. Ganti
  dengan image Python 3.11 milikmu jika memakai klaster lain; kode Pod hanya memakai standard library.
- Jam `core-5g` dan `gnb-2` tersinkron NTP.

**Laptop operator**

- Git Bash (atau shell POSIX lain), `ssh` dengan alias host ke `core-5g` dan `gnb-2`, serta Python 3.11.
- Clone repositori ini di `gnb-2` pada commit yang sama dengan ConfigMap kode (default `~/skripsi-wsm-mec/repos/mec-wsm`,
  bisa diubah lewat `GNB2_REPO`).
- `kubectl` di `core-5g` dengan hak membuat objek di namespace `mec-task-offloading`.

IP situs ada di `controller/controller.py` (`TARGETS`) dan `controller/service-target.json`. Sesuaikan keduanya
dengan klastermu sebelum build.

## Menjalankan satu run di testbed

`pod-run.sh` berjalan dalam **dry run** secara default: semua perintah dicetak, tidak ada yang dieksekusi. Set
`RUN=1` untuk benar-benar menjalankan. Hanya langkah `apply`, `up`, `start`, `stop`, dan `down` yang menulis ke
klaster, dan hanya ke objek berlabel `app.kubernetes.io/part-of=mec-wsm`.

```bash
export CORE_SSH=mec-core GNB2_SSH=mec-gnb2     # alias ssh ke core-5g dan gnb-2

# 1. Kemas kode dari git HEAD (kode harus sudah di-commit)
tools/pod/pod-run.sh build

# 2. Cek read-only: node, namespace, izin, NTP, port bebas di gnb-2
RUN=1 tools/pod/pod-run.sh preflight

# 3. Pasang RBAC, ConfigMap, ConfigMap kode, dan tiga Deployment (semua replika 0)
RUN=1 tools/pod/pod-run.sh apply

# 4. Naikkan DNS, probe, lalu kontroler ke 1 replika (sekali per sesi)
RUN=1 tools/pod/pod-run.sh up

# 5. Mulai satu run: RUN_ID PROFIL METODE REPLIKASI FG_RPS [HOT%]
#    contoh S1 urllc desain rasio-90: background 23.15 rps, porsi LOCAL 27.4 % (normal) dan 75.8 % (hotspot)
RUN=1 BG_TOTAL_RPS=23.15 NORMAL_SHARE=27.4 tools/pod/pod-run.sh start 20261124T080000Z urllc ED_DIAGNOSTIC 100 17 75.8

# 6. Setelah jadwal 30 menit selesai: matikan run, kontroler mengembalikan rute ke LOCAL
RUN=1 tools/pod/pod-run.sh stop 20261124T080000Z

# 7. Ambil log dari core dan gnb-2, gabungkan, lalu evaluasi
RUN=1 tools/pod/pod-run.sh collect 20261124T080000Z
RUN=1 tools/pod/pod-run.sh merge 20261124T080000Z guard-before.txt
RUN=1 tools/pod/pod-run.sh finalize 20261124T080000Z guard-after.txt run-notes.txt

# 8. Akhir sesi: turunkan ketiga Deployment ke 0
RUN=1 tools/pod/pod-run.sh down
```

Penjelasan argumen `start`:

- `METODE`: `STATIC_LOCAL` sebagai baseline (rute selalu LOCAL) atau `ED_DIAGNOSTIC` (kontroler WSM aktif).
  Label `ED_DIAGNOSTIC` dipertahankan di log agar kompatibel dengan run lama.
- `PROFIL`: `urllc`, `embb`, `mmtc`, atau `mixed`. Untuk `mixed`, `FG_RPS` berisi campuran laju, misalnya
  `urllc:5.67,embb:0.67,mmtc:9`.
- `HOT%`: porsi background ke LOCAL saat HOTSPOT (default 65).
- Variabel lingkungan `SCHEDULE`, `BG_TOTAL_RPS` (default 16), dan `NORMAL_SHARE` (default 22) mengatur jadwal
  fase, total laju background, dan porsi LOCAL di luar HOTSPOT. Nilai per profil desain rasio-90 ada di
  `experiments/config/ratio90-design.json`.
- `run-notes.txt` untuk `finalize` harus diawali `NO_EVENTS` atau berisi baris `EVENT:`; tanpa itu verdict menjadi BLOCKED.

Untuk satu sesi penuh, `main-session-r90.sh REP` menjalankan semua langkah per run secara otomatis: guard 10/10,
guard-before, start, watchdog, stop, guard-after, collect, merge, finalize, dan `freeze_check`. Urutan
Static Local dan WSM ditentukan undian sekali di awal sesi. `DRY=1` hanya menjalankan pemeriksaan.

## Desain eksperimen

Setiap run berlangsung 30 menit dalam empat fase (`WARMUP:180, NORMAL:540, HOTSPOT:540, RECOVERY:540`, dalam
detik). Beban background tersebar ke ketiga situs. Saat HOTSPOT, sebagian besar beban dipusatkan ke LOCAL,
tetapi total laju background tetap sama.

| Skenario | Isi | Pembagian background LOCAL:NEIGHBOR:CORE |
|---|---|---|
| S1 | Satu profil per run (urllc, embb, atau mmtc) | NORMAL/RECOVERY 30:30:30, HOTSPOT 70:10:10 |
| S2 | Tiga profil sekaligus (`mixed`), satu rute untuk semua profil | sama dengan S1 |

Beban foreground per profil (dari `main-experiment-freeze.json`):

| Profil | Laju foreground (rps) | CPU per task (ms) | Payload / respons (byte) | SLO (ms) |
|---|---|---|---|---|
| urllc | 17 | 5 | 256 / 256 | 84 |
| embb | 2 | 68 | 33300 / 256 | 373 |
| mmtc | 27 | 2 | 64 / 64 | 75 |

Setiap replikasi membandingkan sepasang run, `STATIC_LOCAL` dan `ED_DIAGNOSTIC`. Kedatangan request hanya
bergantung pada seed, nama stream, laju, dan jadwal, sehingga kedua metode menerima trace yang sama.
Jadwal, laju, dan replikasi untuk desain rasio-90 ada di `experiments/config/ratio90-design.json`.

## Log dan evaluasi

Setiap run menghasilkan satu direktori dengan file JSONL per jenis log dan satu `manifest.json`:

| File | Isi per baris |
|---|---|
| `probe.jsonl` | Satu probe RTT ke satu situs |
| `cpu.jsonl` | Snapshot CPU satu situs per siklus |
| `decision.jsonl` | Satu siklus: biaya mentah, EWMA, kandidat, aksi, alasan, hash kebijakan |
| `request.jsonl` | Satu request foreground: keputusan yang berlaku, jawaban DNS, backend, waktu respons |
| `load.jsonl` | Request background |

Skema ini ketat: setiap baris harus punya tepat field yang ditentukan, dan nilai yang tidak diketahui ditulis
`null`. Alat untuk memeriksa run:

```bash
python -I tools/logschema/recompute.py RUN_DIR      # hitung ulang semua keputusan dari log mentah; exit 0 jika cocok
python -I tools/tahap_c/evaluate.py RUN_DIR         # exit 0 PASS, 1 FAIL, 2 BLOCKED (run tidak valid)
python -I tools/tahap_c/evaluate_s1.py ...          # evaluator S1 (validitas hotspot dari run Static Local pasangannya)
python -I tools/tahap_c/profile_check.py report RUN_DIR
python -I tools/tahap_c/gap_replay.py OUT.json RUN_DIR...
python tools/tahap_c/analyze_r90.py OUT_DIR RUNS_DIR   # statistik seluruh pasangan run; butuh matplotlib
```

Replay pada run `STATIC_LOCAL` bersifat eksak, karena inputnya tidak bergantung pada keputusan. Replay pada run
`ED_DIAGNOSTIC` hanya perkiraan.

## Mencoba tanpa testbed

Fungsi keputusan bisa dicoba tanpa klaster:

```bash
python -I -c "
import sys; sys.path.insert(0, '.')
from controller import controller as c
cpu = {'LOCAL': 0.95, 'NEIGHBOR': 0.30, 'CORE': 0.30}
rtt = {'LOCAL': 1.0, 'NEIGHBOR': 2.0, 'CORE': 3.0}
print(c.calculate(None, cpu, rtt))
"
# ('NEIGHBOR', 0.35, {'LOCAL': 0.575, 'NEIGHBOR': 0.35, 'CORE': 0.45})
```

`python tools/pod/build_code_configmap.py OUT.json` juga berjalan offline. Perintah ini mengemas 17 file dari
git HEAD dan mencatat sha256 tiap file di `BUNDLE.json`.

## Batas keamanan

- Kontroler hanya punya izin `get`/`list` pod dan metrik, `get`/`patch` ke ConfigMap `mec-wsm-routing`, serta
  `get` ke `mec-wsm-run`. Pod edge hanya bisa membaca `mec-wsm-routing`.
- Kontroler, DNS, dan ConfigMap asli di testbed bersama (`mec-dns-v2`, `mec-dns-profile-*`) tidak pernah dibaca
  atau diubah. DNS terisolasi hanya mendengarkan di loopback `gnb-2`.
- Kode di Pod selalu berasal dari commit git, dan setiap file dicek sha256-nya sebelum dijalankan.
- `guard.sh` dan `watchdog.sh` menghentikan generator trafik begitu ada Pod lain di klaster yang restart,
  hilang, atau muncul baru. Tujuannya agar beban eksperimen tidak mengganggu pengguna testbed lain.

## Catatan dan keterbatasan

- Repositori ini hanya berisi kode teknis. Hasil run (`results/`), naskah, dokumen desain di `docs/`, dan skrip
  grafik Bab 5 tidak disertakan. Akibatnya `freeze_check.py` akan melaporkan
  file yang hilang, dan `main-session*.sh` (yang menjalankan `freeze_check` serta merujuk
  `docs/praregistrasi-eksperimen-utama.md`) tidak bisa melakukan run nyata dari repositori ini apa adanya.
  Langkah `pod-run.sh` satu per satu tetap bisa dipakai.
- Beberapa komentar dan field status di file JSON merujuk dokumen (`docs/...`) dan direktori hasil
  (`results/...`) yang ada di repositori kerja asli, tidak di sini.
- IP situs, alamat registry image, nama node, dan alias SSH spesifik untuk testbed tempat eksperimen dijalankan.
- Pemakaian CPU dinormalkan secara linear terhadap limit 1 core, dan RTT diukur sebagai waktu TCP connect
  dari host `gnb-2`, bukan dari dalam UE.

## Penulis

Dikembangkan oleh [vvianne](https://github.com/vvianne) sebagai bagian dari penelitian skripsi tentang
*task offloading* berbasis WSM pada 5G MEC.
