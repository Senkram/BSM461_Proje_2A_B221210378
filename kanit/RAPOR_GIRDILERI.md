# Rapor Girdi Paketi — BSM 461 · Grup B221210378 · Şube 2A · Şablon 2 (satış/stok)

Üyeler: Kadir Tuna Yiğit (B221210378) · M. Yusuf Derdiyok (G231210381)

> Raporu ve sunumu yazacak kişi/araç için hazırlandı. **Her sayının yanında kaynağı var** (`kanit/…`, ölçümler için
> `kanit/olcumler.csv` içindeki `id`). Rapora bu dosyada olmayan bir sayı girmemeli. Ölçüm tarihi: 11 Aralık 2026
> (UTC 13:20–14:50), Windows 11 + Docker Desktop (20 CPU, Docker VM 8 GB), sürümler `kanit/bilesen_surumleri.txt`.

---

## Z0 — Mimari ve garanti tablosu (8 puan, sunumun ilk slaytı)

**Omurga (sürümlerle, `?` yok):**
Olay kaynağı `araclar/uretici.py` (sentetik, grup B221210378) → Toplama/kuyruk **Kafka 4.0.0** (KRaft, tek düğüm;
konu `satislar`, 3 bölüm, anahtar `magaza_id:urun_id`) → Akış işleme **Spark 3.5.3 Structured Streaming**
(`is/satis_akis.py`, 10 s tetikleme, 11 dk watermark) → Servis deposu **Elasticsearch 8.15.3** (5 indeks) →
Sunum **Kibana 8.15.3** + `analiz/grafikler.py`. Ham depolama **SeaweedFS 4.48 (S3)**: `ham` (JSON), `islenmis`
(Parquet, karantina, checkpoint), `tablolar` (Delta 3.2.1). Toplu işleme **Spark 3.5.3** (`is/toplu_is.py`).
Ara konu: `satis_kararlari_v2` (stok kararları → ciro akışı). MongoDB 7.0 kitte var, **kullanılmadı**.

Ölçümler bu makinede yerel override ile alındı: Kafka için `apache/kafka-native:4.0.0` (aynı Kafka sürümü, GraalVM),
SeaweedFS `linux/386` yapısı — nedeni Docker katman bozulması (README §5). Sonradan Docker'ın imaj deposu
yenilendi; override kaldırılıp depodaki compose resmî imajlarla `./dogrula.sh --tam` tamamen ✅ geçti.

**Garanti tablosu** (kit = `docker-compose.yml`'deki gerçek ayar; üretim = olması gereken):

| Ok | ① Kopya (kit → üretim) | ② Sıra garantisi | ③ Ağ bölünürse / bileşen düşerse |
|---|---|---|---|
| Kaynak → Kafka | RF=1 → RF=3, `min.insync.replicas=2`; üretici `acks=all` + idempotent. Kit ayarında Kafka diske bile kalıcı yazmıyordu (`/tmp/kafka-logs`, container yeniden oluşunca 1000/1000 mesaj kayıp) → `KAFKA_LOG_DIRS` ile volume'a alındı (1000/1000 kaldı) | Aynı `magaza_id:urun_id` aynı bölüme → çift başına sıra; bölümler arası yok | Üretici tamponlar ve yeniden dener (E6: 60 s kesinti, 48.000/48.000 teslim, `kanit/kirilma-deneyi.txt`); `message.timeout.ms` (librdkafka varsayılanı 300 s) aşılırsa mesaj düşer — ölçülmedi |
| Kafka → Spark akış | Spark `local[*]` tek süreç → küme + checkpoint S3'te | Bölüm içinde ofset sırası; stok kodu (`_write_stock_batch`) `(partition, offset)` ile sıralar, eski ofseti atlar | Kafka düşünce sorgu bekler, hata vermeden toparlanır (E6: 74–78 s yığın); akış çökerse checkpoint'ten devam (E4: 0 kayıp, 0 çift karar) |
| Kafka → Delta ham arşiv | S3 tek düğüm → çoğaltmalı nesne deposu | Ofset sırası korunmaz (append) — arşiv için gerekmez | Delta commit atomik; yarım mikro-yığın görünmez (Z7 deneyi aynı mekanizma) |
| Spark akış → ES | ES tek düğüm, replika 0 → ≥1 replika | Çift başına ofset sırası (`son_kafka_offset` belgede) | ES düşerse `foreachBatch` hata → sorgu durur, yeniden başlatınca aynı yığın tekrar (Z11 betiği: tekrar `olay_id` ile zararsız) |
| Spark stok → Kafka karar konusu → ciro | RF=1 → 3 | Karar konusu anahtarı `magaza_id:urun_id` | Yeniden denemede kararlar **iki kez** yazılabilir (Z11: 4 mesaj/2 olay) → ciro akışı `olay_id` ile tekilleştirir |
| S3/Delta → Spark toplu | S3 tek düğüm → çoğaltmalı | Yok (toplu) | Okuma Delta günlüğüne göre: tutarlı anlık görüntü |
| Spark toplu → CSV/grafik | — | — | Yeniden çalıştırılabilir (idempotent overwrite) |
| ES → Kibana | Kibana tek → ≥2 arkasında yük dengeleyici | — | ES düşerse pano boş, veri kaybı yok |

**Kit sadeleştirmeleri:** Kafka tek düğüm RF=1, S3 tek düğüm, Spark `local[*]` (1 GB sürücü), ES replika 0,
güvenlik kapalı. Üretimde: Kafka 3 broker RF=3; S3 çoğaltmalı; Spark kümesi; ES 3 düğüm replika 1; TLS + kimlik.

---

## Senaryo kartı ve verilen ödünler

Kart (`kanit/senaryo.txt`): 200 olay/s, tepe 2×, uyarı ≤120 s, %1 geç ≤10 dk, kayıp ≤%1, saklama 1095 gün, p99 ≤200 ms.

| Koşul | Karar | Ödün / gerekçe | Kanıt |
|---|---|---|---|
| Geç ≤10 dk, kayıp ≤%1 | Watermark **11 dk** (10 + 1 dk pay) | Kart koşulunda kayıp **0** (E1, E2). Bedel: kesin ciro ≥11 dk gecikmeli, dedup durumu 11 dk tutulur. Kart dışı 30 dk gecikmede kayıp %18,95 (E3) | `akis_deneyleri.csv` |
| Uyarı ≤120 s | Uyarı watermark'a **bağlı değil**, mikro-yığın sonunda (10 s) | Watermark ile çelişmez: uyarı hızlı, ciro kesinliği yavaş. p99 13,5–14,5 s (E1–E5); çökme (E4) 60,1 s; Kafka kesintisi (E6) 78,0 s | `akis_deneyleri.csv` |
| p99 ≤200 ms | Servis deposu ES (nokta GET `_id=magaza:urun`) | p99 1,1–8,5 ms; ama tek istemci, tek düğüm — eşzamanlı yük ölçülmedi | `z6_sorgu.csv`, `z6_ciro_sorgu.csv` |
| Saklama 1095 gün | Ham veri S3/Delta'da (Kafka saklaması kit varsayılanı) | Parquet ile 3,44 TiB → 0,40 TiB (snappy) / 0,30 TiB (zstd) | `z1_olcek.csv`, `olcumler.csv` Z1-* |
| Satış > stok | Satışın **tamamı reddedilir** | Kısmi satış yok; reddedilen satış ayrı indekste izlenir. Başlangıç stokları küçük ve talep çarpık olduğundan red çok: E1'de 12.665 red / 71.861 geçerli olay | `akis_deneyleri.csv` |

---

## Z1 — Ölçek (3 puan) ✅

- Ölçülen olay boyutu: akış **199,76 B** (olay_id dahil), toplu 152,76 B; 1×: ortalama 200,4 olay/s (tekrar dahil),
  tepe 400,8, günde 17.314.560 olay, **3,22 GiB/gün**, 1095 günde **3,44 TiB** ham JSON. 10×: 34,4 TiB; 100×: 344,5 TiB.
  (`kanit/z1_olcek.csv`)
- Parquet'e geçince (ölçülen oran 0,1153 snappy / 0,0861 zstd): 1× **0,40 TiB** / 0,30 TiB; 10× 3,97 / 2,97 TiB; 100×
  39,7 / 29,7 TiB (`olcumler.csv` Z1-saklama-*). Not: oran olay_id'siz toplu JSON'dan ölçüldü → iyimser alt sınır.
- Tepe yük kararı: E5'te 400 ve **800 olay/s** (2× tepe) tek makinede kayıpsız, uyarı p99 ≤14 s.
- **H1 eşik tablosu (tek makine mi dağıtık mı?) ders notlarından eklenmeli — [DOLDURULACAK, depoda yok].**

## Z2 — Dosya biçimi (5 puan) ✅ · Z4 — Nesne deposu ve dosya düzeni (3 puan) ✅

| Ölçüm | Değer | id |
|---|---|---|
| Ham JSON (14 dosya, 2.000.001 satır) | 307.534.234 B (293,3 MiB) | Z2-json-bayt |
| Parquet snappy (14 dosya, 1.993.352 satır) | 35.456.951 B (33,8 MiB) — oran **0,115** | Z2-parquet-snappy-bayt |
| Aynı sorgu (mağaza cirosu) JSON ↔ Parquet, 3 tekrar | **0,860 s ↔ 0,216 s** (4,0×) | Z2-sorgu-* |
| Codec boyut: snappy / zstd / gzip / none | 33,8 / 25,2 / 24,6 / 60,0 MiB | `z2_codec.csv` |
| Codec okuma ort. (3 tekrar) | 0,179 / 0,174 / 0,192 / 0,194 s | Z2-codec-*-okuma-ort |
| Codec yazma | 4,69 / 2,70 / 3,53 / 2,57 s (tek ölçüm; ilk codec ısınma etkisi içerir) | Z2-codec-*-yazma |

**Karar:** Parquet + `tarih=` bölümleme. Codec önerisi: **zstd** (snappy'den %25 küçük, okuma aynı ya da hızlı; gzip
%3 daha küçük ama okuma %10 yavaş). Kodda varsayılan snappy kaldı (`toplu_is.py`); zstd'ye geçiş tek seçenek.
Alternatif: JSON'da kalmak — 8,7× daha büyük ve 4× yavaş. Sütun budama/pushdown kanıtı `explain-1.txt` (aşağıda Z5).

**Z4:** `s3a://islenmis/satis/tarih=YYYY-MM-DD/` — gün başına **1 dosya**, ort. 2,53 MB (14 dosya).

| Düzen | Dosya | Ort. dosya | S3 listeleme | Sorgu (3 tekrar) |
|---|---|---|---|---|
| tarih başına 1 dosya | 14 | 2,53 MB | 0,018 s | — |
| küçük dosyalı (`repartition(200)`) | **2.800** | 18,0 KB | **2,384 s** | **4,703 s** |
| birleştirilmiş (compaction) | 14 | 2,65 MB | — | **0,283 s** (16,6× hızlı) |

(`kanit/z4_dosya_duzeni.csv`, Z4-*). Nesne deposunun bedeli: listeleme dosya sayısıyla doğrusal (2.800 dosyada 2,4 s);
**atomik rename yok** → çıplak Parquet'te commit dosyaları tek tek görünür: kesilmeden izlenen overwrite'ta eski
dosyalar silindikten sonra ~9 s boyunca **0 görünür dosya**, sonra 1,5 s içinde 4 → 17 → 31 → 40 dosya
(`kanit/z7_parquet_commit_izleme.txt`) — bu aralıkta okuyan biri boş ya da yarım tablo görür. Akış ham arşivi her 10 s'de 3 dosya ekliyor (194 sürüm,
dosya başı ~130 KB, `delta-surumler.txt`) → günde 3 × 8.640 = 25.920 küçük dosya: üretimde düzenli `OPTIMIZE` gerekir
(yapılmadı).

## Z3 — Bölümleme, çoğaltma, tutarlılık (7 puan) ✅

**Kafka (akış) anahtarı `magaza_id:urun_id`:** 540.967 kayıtta bölüm payları %30,05 / %41,17 / %28,79, en yüksek/en
düşük **1,430** (`kanit/z3_partition.csv`, 11 Aralık); 4 Aralık'ta 50.475 kayıtta 1,432
(`z3_partition_2026-12-04_50475kayit.csv`) → dağılım kararlı. 318 anahtarsız (kirli) kayıt. Gerekçe: `urun_id` tek
başına çarpık; bileşik anahtar sırayı çift başına korur — stok kararı yalnızca aynı mağaza-ürünün sırasına ihtiyaç duyar.

**Toplu tarafta aday anahtarlar** (8 bölüm, AQE kapalı, `kanit/z3_toplu_sicak_nokta.csv`):

| Aday | Farklı değer | En büyük anahtar payı | En dolu ÷ ortalama | repartition+sort süresi (3 tekrar) |
|---|---|---|---|---|
| `urun_id` | 500 | %24,67 | **3,164** | 1,194 s |
| `magaza_id` | 20 | %10,75 | 2,002 | 0,889 s |
| `tarih` | 14 | %9,64 | 2,410 | 1,133 s |
| `magaza_id:urun_id` | 10.000 | %2,65 | **1,396** | 0,728 s |
| `urun_id` + tuz (0..7) | 4.000 | %3,10 | **1,157** | 0,794 s |

Önce/sonra: `urun_id` → bileşik anahtar dengesizliği 3,16 → 1,40, süre 1,19 → 0,73 s (%39 kısa). Tuzlama dengeyi
en iyi yapıyor (1,16) ama ürün bazında toplamayı iki aşamalı yapmayı gerektirir.

**İdempotentlik (tekrarın etkisi):** toplu veride 3.927 birebir kopya; tekilleştirilmezse net ciro **10.804.548,62 TL
(%0,198)** fazla, stoktan **10.596 adet** fazla düşülürdü (`Z3-idempotent-*`). Akışta: kasıtlı tekrarlar (E1: 116)
`olay_id` ile atılıyor → her olay için tek karar (`birden_fazla_karari_olan_olay = 0`, tüm deneyler).

**Çoğaltma tablosu:** yukarıdaki Z0 tablosu (① sütunu).

**C mi A mı + PACELC (gerekçeli öneri — ölçüm değil):**
- **Kafka (stok/para olayları): C** — `acks=all` + `min.insync.replicas=2`: bölünmede yazma reddedilir (kullanılabilirlik
  ödünü), onaylanmış olay kaybolmaz. PACELC: P→C, E→L yerine C (acks=all gecikmesi; tek düğümde ölçülen bedel
  p99 +1,3 ms, `z8_acks.csv`).
- **Elasticsearch (servis/pano): A** — replikadan okuma, birkaç saniye eski stok görmek kabul (uyarı kaynağı akış, ES
  değil). PACELC: P→A, E→L.
- **S3/Delta: C** (Delta commit atomik, okuyucu tutarlı anlık görüntü görür); PACELC: P→C, E→C.

## Z5 — Toplu hat (10 puan) ✅ (Spark UI: `kanit/spark-ui-1.png`, `spark-ui-2-sql.png`)

`is/toplu_is.py` (çıktı `kanit/toplu_is.txt`, 47 s): şema elle (çıkarım yok) → kirli veri ayrımı → Parquet → Delta
→ **join** (`urunler.csv`, `magazalar.csv`) → 2 soru.
- **Soru 1** — en çok satan/iade edilen ürün ve kategori: `toplu_soru1_urun.csv`, `toplu_soru1_kategori.csv`.
- **Soru 2** — mağaza karşılaştırması ve gün/saat deseni: `toplu_soru2_magaza.csv`, `toplu_soru2_gun_saat.csv`, `toplu_soru2_gun.csv`.

**explain (`kanit/explain-1.txt`, Soru 1):** `Scan parquet` → `PushedFilters: [In(tur,[iade,satis]), IsNotNull(urun_id)]`
ve `ReadSchema` yalnızca 4 sütun (**sütun budama + filtre pushdown**). `BroadcastExchange` (6): 500 satırlık
`urunler.csv` her göreve yayınlanır → olay tablosu join için **shuffle edilmez** (`BroadcastHashJoin` (7)).
`Exchange (10) hashpartitioning(kategori, marka, urun_id, 8)`: `groupBy` için shuffle (öncesinde kısmi
`HashAggregate (9)` — yerel ön toplama). `Exchange (13) rangepartitioning(satilan_adet DESC, 8)`: `orderBy` için.
Soru 1'de tarih filtresi olmadığı için `PartitionFilters` boş — bölüm budaması bu planda gösterilmiyor.

**Ölçülü performans kararı — join stratejisi** (1 ısınma + 3 tekrar, `olcumler.csv` Z5-join-*):

| | Ortalama | Süreler | Shuffle Exchange |
|---|---|---|---|
| Broadcast hash join (varsayılan) | **0,032 s** | 0,03 / 0,03 / 0,04 | 1 |
| Sort-merge join (`autoBroadcastJoinThreshold=-1`) | 0,330 s | 0,32 / 0,40 / 0,27 | 2 (`explain-2.txt`: iki taraf `hashpartitioning(urun_id, 8)`) |

Karar: boyut tabloları küçük (500 ve 20 satır) → **broadcast**, ~10× hızlı. Alternatifler: `shuffle.partitions`
(8, kit ayarı), önbellek, tuzlama (Z3'te ölçüldü). Süreler çok kısa (yerel, sıcak JVM) — mutlak değil oransal yorum.

**Veride desenler** (sorgu + ölçüm): Cumartesi Pazartesi'nin 1,60×, Pazar 1,50×, Cuma 1,20×; en yoğun saat 19.00 TR;
mağazalar 3 kademe (14 mağaza 1×, 4 mağaza 2×, 2 mağaza 3× ciro); en çok satan ürün adedin %24,7'si, ilk 10 ürün
%60,3'ü (`grafik_bulgulari.txt`).

## Z7 — Tablo biçimi (5 puan) ✅

- `s3a://tablolar/satis`: **sürüm 0** = 1.873.253 satır (son gün hariç, overwrite), **sürüm 1** = +120.099 satır
  (son gün 2026-12-10, append) = 1.993.352. `versionAsOf=0` → 1.873.253 (`kanit/delta-surumler.txt`).
- Akış ham arşivi (`s3a://tablolar/akis/satis/kafka_ham`): 194 `STREAMING UPDATE` sürümü (her mikro-yığın bir commit).
- **Yarıda kesme deneyi** (`kanit/delta-atomik-deney.txt`, `analiz/z7_atomik_deney.sh`): ~20 M satırlık overwrite,
  yeni dosyalar yazılırken `kill -9`.
  - Çıplak Parquet: overwrite eski 14 dosyayı **iş başında siliyor** → kesildikten sonra **0 görünür dosya**,
    `_temporary` altında 19 yarım dosya, `_SUCCESS` yok, okuma `UNABLE_TO_INFER_SCHEMA` → **veri kaybı**.
  - Delta: 16 yeni dosya yazılmışken öldürüldü → tablo **son commit'te**, `count()` = 1.993.352 (değişmedi);
    commit edilmemiş dosyalar okuyucuya görünmez (VACUUM ile temizlenir).
  - Deney tablosunun geçmişinde 7 sürüm var: deney ayarlanırken yapılan hazırlık/denemeler (OOM, şema hatası, erken
    biten yazma) — dürüstçe raporlayın; son çalıştırma sürüm 6'yı korudu.
- **Yan bulgu — şema zorlaması:** fazladan sütunlu overwrite Delta tarafından reddedildi, tablo değişmedi
  (`kanit/delta-sema-zorlama.txt`); çıplak Parquet aynı yazmayı sessizce kabul ederdi.
- "Tablo biçimi olmasaydı": yarıda kalan gece işi tabloyu boş/yarım bırakırdı; aynı anda okuyan pano yarım veri
  görürdü (`z7_parquet_commit_izleme.txt`: 0 → 4 → 17 → 31 → 40 dosya ardışık görünür). Iceberg da aynı garantiyi (atomik metadata commit, zaman yolculuğu)
  verir; Delta seçildi çünkü kit Spark + Delta 3.2.1 ile hazır geliyor.

## Z8 — Akış hattı (10 puan) ✅

Deneyler (`kanit/akis_deneyleri.csv`, zamanlar `akis_deney_zamanlari.txt`, ölçüm `analiz/z8_akis_olcum.py`). **Tanım:**
*sayıma girmeyen* = geçerli benzersiz olay olup `satis_kararlari_v2`'de kararı olmayan (watermark'tan geç kaldığı için
atılan). Geçersiz (kirli) olaylar ayrı sayılır.

| Deney | Koşul | Geçerli olay | >11 dk geç | Sayıma girmeyen | Uyarı gecikmesi p50 / p95 / p99 / max (s) |
|---|---|---|---|---|---|
| E1 | kart: %1 geç ≤10 dk, 200/s, 6 dk | 71.861 | 0 | **0 (%0)** | 8,0 / 13,0 / **14,0** / 15,0 |
| E2 | %30 geç ≤10 dk | 71.896 | 0 | **0 (%0)** | 7,9 / 12,6 / 14,0 / 14,1 |
| E3 | **kart dışı**: %30 geç ≤**30 dk** | 71.896 | 13.802 | **13.622 (%18,95)** | 8,0 / 13,1 / 14,5 / 15,1 |
| E4 | akış `kill -9`, 30 s kapalı, aynı checkpoint | 59.880 | 0 | **0**, çift karar 0 | 8,8 / 48,8 / 60,1 / 61,1 |
| E5 | 400/s (kart tepesi), 3 dk | 71.861 | 0 | 0 | 8,3 / 13,1 / 14,0 / 14,2 |
| E5 | **800/s** (2× tepe), 3 dk | 143.742 | 0 | 0 | 8,3 / 13,1 / 13,5 / 13,9 |
| E6 | Kafka 60 s durduruldu | 47.912 | 0 | 0, çift karar 0 | 10,4 / 75,2 / 78,0 / 78,7 |

- **Watermark yorumu:** E2'de geç oranı 30 katına çıksa da gecikme ≤10 dk < 11 dk → kayıp 0 (beklenen). E3 ön hesabı
  0,3 × (30−11)/(30−0,5) ≈ %19,3; ölçülen **%18,95**; atılan en erken gecikme **671 s** (11,2 dk) = watermark sınırı.
  >11 dk geç gelen 13.802 olaydan 180'i yine de sayıldı (watermark yığın başında ilerler). Kısa watermark denemesi
  (ör. 2 dk) **yapılmadı**.
- **Bölüm sayısı:** tepe 400,8 olay/s × 199,76 B ≈ 80 KB/s — bir Kafka bölümü için çok küçük. 3 bölümle 800 olay/s
  ölçüldü, kayıpsız ve p99 13,5 s. Darboğaz Kafka değil `foreachBatch` (sürücüde Python + ES `_mget`/`_bulk`): bazı
  yığınlar 10,3–11,5 s sürdü (`satis_akis_calisma.log`, "falling behind"). **Karar: 3 bölüm yeter**; 10× (4.008/s)
  ve üstü için bölüm ve Spark çekirdeği artırılmalı — 800/s üstü **ölçülmedi**.
- **Üretici ayarları** (`kanit/z8_acks.csv`, 1.000 msg/s sabit hız, 3 tekrar): teslim p99 acks=all+idempotent
  **6,97 ms**, acks=all 6,71, acks=1 6,66, acks=0 5,63 ms; hata 0. Tek düğümde (RF=1) güvenliğin bedeli ≤1,3 ms;
  RF=3'te ISR kopyalaması eklenir (ölçülmedi). "verim" sütunu tek tip, çok iyi sıkışan mesajla ölçüldü — kullanmayın.
  İlk deneme (`z8_acks_ilk_deneme_istemci_darbogazi.txt`) yeni üreticinin metaveri beklemesini ölçtüğü için geçersiz.
- **Teslim garantisi:** Kafka → Spark **en az bir kez** (checkpoint'e yazılmadan çöken yığın tekrar işlenir) +
  `olay_id` ile `dropDuplicatesWithinWatermark` + stokta `son_kafka_offset` kontrolü + ES'te deterministik `_id`
  (`magaza:urun`, `olay_id`, `magaza:saat`) ⇒ **etkin tam bir kez** sonuç. Kanıt: Z11 betiği (karar konusunda 4
  mesaj/2 olay, ES'te tekil: stok 9, 1 uyarı, 1 red; ham ciro 220 ↔ tekil 110) ve E4 (0 kayıp, 0 çift karar).
  "En fazla bir kez" olmaz: kayıp sınırı %1 ve stok/para verisi — kaybolan satış stoku yanlış bırakır.

## Z6 — Servis deposu (4 puan) ✅ · Z9 — Pano (3 puan) ✅ (`kanit/kibana-pano.png`)

**Erişim desenleri** (`kanit/z6_ciro_sorgu.csv` — akış ES'e yazarken, 100 ısınma + 1000 ölçüm, tek istemci):

| Desen | Sorgu | Sıklık | p50 / p95 / p99 / max (ms) |
|---|---|---|---|
| (a) stok noktası | `GET stok_guncel/_doc/{magaza:urun}` | çok sık (kasa/uygulama) | 0,395 / 0,722 / **1,100** / 1,748 |
| (a′) aynı, 4 Aralık, akış yok | `z6_sorgu.csv` | | 0,712 / 1,127 / **1,448** / 13,315 |
| (b) mağaza saatlik ciro | term magaza + son 24 s, sıralı | pano, ~10 s | 0,978 / 2,524 / **3,290** / 10,068 |
| (c) zincir ciro toplamı | son 24 s, mağaza başına terms+sum | pano | 1,110 / 2,316 / **3,344** / 5,998 |
| (d) son 50 uyarı | `stok_uyarilari` algilama_zamani desc | sık | 1,832 / 5,048 / **8,542** / 28,663 |

Hepsi p99 ≤200 ms. **Sınır:** tek düğüm, replika 0, sıralı tek istemci — eşzamanlı okuma yükü ve üretim garantisi değil.
**Alternatifler:** Redis (nokta sorgusu için daha hızlı, ama toplama/pano yok), PostgreSQL (satır kilidiyle stok
tutarlılığı güçlü, ama Kibana yok ve 10 s'de 10.000 belge upsert'i), MongoDB (kitte hazır; belge modeli uygun, toplama
var, pano yok). ES seçildi: nokta GET + toplama + Kibana tek yerde. Anahtar tasarımı: `_id = magaza_id:urun_id`
(kategorik, monoton değil → sıcak shard yok); ciro belgesi `magaza:saat`. Bedel: ES işlem garantisi yok → stok
tutarlılığı tek yazıcıya (akış işi) dayanıyor.

**Z9:** Pano `analiz/kibana_pano_kur.py` ile API'den kurulur (5 veri görünümü + 8 Lens paneli; elle tıklama yok, tekrar
çalıştırılabilir). Paneller: kritik stoktaki mağaza·ürün **3.663** / 10.000, stok uyarısı **5.140**, uyarı gecikmesi
p99 **36.921 ms** (E1–E6 birlikte — E4 çökme ve E6 Kafka kesintisi dahil; kart koşulu E1'de p99 13.954 ms), reddedilen
satış **79.092**, uyarılar ve redler zaman içinde, en yüksek net cirolu 10 mağaza (ilk: mağaza 16, 132.070.347 TL),
en çok reddedilen ürünler (ilk: ürün 14, 1.296). Değerlerin ES sorgusu: `kanit/kibana_pano_degerleri.txt`.
Güncelleme: akış 10 s'de bir yazar; veri ES'ten. Görüntü: `kanit/kibana-pano.png`. Anlık belge sayıları (14:45 UTC): stok_guncel 10.000,
stok_uyarilari 5.140, satis_reddedilen 79.092, ciro_saatlik_gecici 38, ciro_saatlik_kesin 18.

## Z10 — Veri kalitesi (7 puan) ✅

**Kirli veri tablosu (toplu)** — `kanit/toplu_kirli_veri.csv` (sayılar ham satırlarda):

| Kusur | Kayıt | Karar | Neden |
|---|---|---|---|
| Tekrar (birebir kopya) | 3.927 (%0,196) | at (`dropDuplicates`) | olay_id yok; tekilleştirme sonrası aynı `siparis_id`'li grup **0** → gerçekten kopya |
| magaza_id / urun_id / adet / tur boş | 687 / 668 / 660 / 711 | **karantina** `s3a://islenmis/satis_karantina/` (tekilleştirme sonrası **2.722** satır) | kime/neye ait bilinmez; uydurulamaz, silinmez |
| birim_fiyat boş | 672 (tekil 671) | **düzelt** | veride fiyat ürün başına sabit (en fazla 1 farklı fiyat) → ürün fiyatı |
| siparis_id boş | 705 (tekil 704) | tut (işaretli) | analizde kullanılmıyor |
| JSON ayrıştırılamayan / geçersiz değer | 0 / 0 | — | PERMISSIVE kip ile sayıldı |

Sonuç: 2.000.001 ham → **1.993.352** temiz satır.

**Akış tarafı:** geçersiz olaylar filtrelenir (E1: 139 / 72.000), satır olarak ayrı tutulmaz ama **ham Delta
arşivinde durur** (yeniden işlenebilir); Kafka'da 318 anahtarsız kayıt (`z3_partition.csv`); 79.092 red
`satis_reddedilen` indeksinde (veri kusuru değil, iş kuralı).

**KVKK:** şema `olay_id, olay_zamani, siparis_id, magaza_id, urun_id, adet, birim_fiyat, tur` — müşteri kimliği, ad,
telefon, IP, kart bilgisi **yok** (`toplu_is.py` SEMA, `satis_akis.py` event_schema). `siparis_id` sayaç
(`S000000001`), kişiyle eşleşmez. Gerçek müşteri/kart verisi olsaydı: kart numarası hiç saklanmaz (ödeme sağlayıcı
belirteci), müşteri kimliği tuzlu hash ile takma adlandırılır, ham veri 1095 gün kuralı ve silme talebi için
müşteri anahtarına göre bölümlenir, erişim rol tabanlı olur.

**Grafikler** (`kanit/grafik_bulgulari.txt` — cümleler CSV'den hesaplanır):
- Şekil 1 `grafik1_kategori_ciro_iade.png` (Soru 1): elektronik net cironun %33,1'i; iade oranı %4,38–%4,57 arası dar.
- Şekil 2 `grafik2_urun_carpiklik.png` (Soru 1): en çok satan ürün adedin %24,7'si, ilk 10 ürün %60,3'ü.
- Şekil 3 `grafik3_gun_saat_isi.png` (Soru 2): Cumartesi Pazartesi'nin 1,60×; en yoğun saat 19.00 TR.
- Şekil 4 `grafik4_magaza_ciro.png` (Soru 2): 3 ciro kademesi; m² ile ciro arasında kademe içinde belirgin ilişki yok.

## Z11 — Nerede kırılır? (20 puan) ✅ (≥2 sayfa yazılmalı)

| Kırılma noktası | Tetikleyen | Belirti (neye bakınca) | Ölçülen | Ne yaparız |
|---|---|---|---|---|
| Akış işi çöker (gerçek deney E4) | `kill -9` (OOM, düğüm kaybı) | ES `guncelleme_zamani` durur; Spark UI yok; uyarı gecikmesi artar | 30 s kesinti: kayıp 0, çift karar 0, uyarı p99 60,1 s | Checkpoint ile otomatik yeniden başlatma (supervisor/K8s); 120 s'yi korumak için kesinti < ~100 s |
| Yazım ortasında hata (Z11 betiği, gerçek deney) | karar konusu yazıldı, ES yazımı başarısız | Karar konusunda aynı `olay_id` iki kez | 4 mesaj/2 olay; ham ciro 220 ↔ tekil 110; ES tekil (stok 9, 1 uyarı, 1 red) — PASS | Tüm çıktılar `olay_id`/deterministik `_id` ile idempotent; ciro akışı dedup |
| Kafka kesintisi (gerçek deney E6) | broker düşer (tek düğüm, RF=1) | Spark `KafkaOffsetReaderAdmin` uyarıları, 74–78 s yığınlar; üretici tamponu | 60 s: 48.000/48.000 teslim, kayıp 0, uyarı max 78,7 s | RF=3 + `min.insync.replicas=2`; kesinti > ~105 s → uyarı SLA aşılır; > `message.timeout.ms` (300 s) → üretici mesaj düşürür (ölçülmedi) |
| Geç veri patlaması (gerçek deney E3) | gecikme > watermark (11 dk) | `sayima_girmeyen`, Spark `numRowsDroppedByWatermark` | %30 geç ≤30 dk → **%18,95 kayıp** (sınır %1) | Watermark'ı büyüt (bedel: durum belleği + kesin ciro gecikmesi) ya da geç olayları ham arşivden toplu düzeltme |
| Yarıda kesilen toplu yazma (Z7 deneyi) | overwrite sırasında çökme | Parquet klasörü boş/okunamaz | çıplak Parquet: 0 dosya, okunamaz; Delta: değişmedi | Delta (atomik commit); gerekirse `replaceWhere` |
| Bellek (gözlendi) | 1 GB sürücü + 20 çekirdek + 20 M satır | `OutOfMemoryError: Java heap space` | `kanit/kirilma-bellek-oom.txt` | `--driver-memory 2g`, daha az eşzamanlı görev (`local[4]`) |
| Sıcak anahtar | `urun_id` ile bölümleme | Spark UI'da tek uzun görev | en dolu bölüm ortalamanın 3,16 katı | bileşik anahtar (1,40) ya da tuzlama (1,16) |
| Küçük dosyalar | akış her 10 s'de 3 dosya; `repartition(200)` | listeleme ve sorgu süresi | 2.800 dosyada sorgu 4,70 s ↔ 0,28 s | compaction / Delta `OPTIMIZE` |
| Tepe yük | 800/s (2× tepe) | "falling behind", uyarı gecikmesi | kırılmadı: p99 13,5 s; bazı yığınlar 10,3–11,5 s | 800/s üstü ölçülmedi; bölüm + çekirdek artır |
| Kafka verisi volume'da değil (kit ayarı, gerçek deney) | container yeniden oluşturma (`down`, `up --force-recreate`, imaj güncelleme) | Konu listesi boş; akış checkpoint'indeki ofsetler artık yok; projeksiyon yeniden kurma (`satis_projeksiyon_yenile.py`) kaynaksız kalır | kit: 1000 mesaj → **0**; `KAFKA_LOG_DIRS=/var/lib/kafka/data` ile 1000 → 1000 (`kanit/kafka-kalicilik-*.txt`). `stop`/`start` veriyi korur (E6 geçerli) | `KAFKA_LOG_DIRS` volume'a (yapıldı); üretimde RF=3 — tek diskin kaybı da tolere edilsin. Ders: "volume bağlı" ≠ "veri kalıcı"; kalıcılık yeniden oluşturma testiyle doğrulanmalı |
| Docker katman bozulması (ortamda yaşandı) | Docker Desktop çökmesi (imaj açılırken) | JVM "Bus error" (çıkış 135), `failed to stat parent` | kafka `libjvm.so` 20.971.520 B'ta kesik (sağlam: 26.749.200 B); silip yeniden çekmek düzeltmedi (bozuk alt katman yeniden kullanıldı) — `kanit/docker-katman-bozulmasi.txt` | Geçici: yerel override; kalıcı: imaj deposu yenilendi (README §5). Üretimde imaj özeti/sağlık kontrolü |

Ortam deneylerden sonra sağlıklı: Kafka `healthy` (`kirilma-deneyi.txt` sonu), akış işi çalışıyor.

## Z12 — YZ beyanı

`kanit/yz-kullanim.md` — `[DOLDURULACAK]` alanları üyeler doldurmalı.

---

## Eksik / yarım kalanlar (dürüst gerekçe)

| Kalem | Durum | Neden |
|---|---|---|
| H1 eşik tablosu (Z1) | Yok | Ders notunda; depoda değil |
| Kısa watermark (2 dk) deneyi | Yapılmadı | Zaman; E3 ödünleşimi gösteriyor |
| 800 olay/s üstü kırılma noktası, RF=3 acks bedeli, eşzamanlı ES okuma yükü | Ölçülmedi | Tek makine / zaman |
| `message.timeout.ms` aşımında üretici kaybı | Ölçülmedi | Kafka 5 dk+ kapatılmadı |
| Delta `OPTIMIZE`/`VACUUM` | Yapılmadı | Küçük dosya problemi ölçüldü, çözüm compaction ile gösterildi (Z4) |
| Sıfırdan deneme (boş klasör, `down -v`) | **Kısmen** — bu makinede resmî imajlar temiz indirilip `./dogrula.sh --tam` ✅ (imaj ve container'lar sıfırdan; volume'lar eski). Temiz klonla tam deneme bir üye tarafından yapılmalı | `down -v` ölçüm ortamını silerdi |
| Katkı beyanı (kim ne yaptı) | `[DOLDURULACAK]` | Üyeler: Kadir Tuna Yiğit (B221210378), M. Yusuf Derdiyok (G231210381) |

## Ekran görüntüleri — rapordaki yerleri

| Dosya | Yer |
|---|---|
| `kanit/ortam.png` — resmî imajlarla `docker compose ps` + `./dogrula.sh --tam` çıktısı (gerçek çıktı terminal görünümlü sayfaya basılıp görüntülendi; metni `dogrula-tam.txt`) | Ek: ortam kanıtı |
| `kanit/spark-ui-1.png` (Jobs), `kanit/spark-ui-2-sql.png` (SQL/DataFrame, 36 sorgu) — `toplu_is.py --ui-bekle` sırasında | Bölüm 7 (Z5) — işler, süreler |
| `kanit/kibana-pano.png` — "BSM 461 — Satış/Stok Takibi" panosu | Bölüm 9 (Z9) |

Görüntüler `analiz/ekran_goruntusu.py` ile ekransız Chromium'da (Playwright) alındı; sayfalar gerçek Spark UI ve Kibana.
| `kanit/grafik1..4_*.png` | Bölüm 10 (Z10), Şekil 1–4 |
