# BSM 461 Dönem Projesi — Gerçek Zamanlı Satış/Stok Takibi (Şablon 2)

| | |
|---|---|
| Ders | BSM 461 Büyük Veriye Giriş · Dr. Öğr. Üyesi Sümeyye Kaynak |
| Grup kodu | **B221210378** (veri ve senaryo bu koddan türetilir) |
| Şube | **2A** |
| Şablon | **Şablon 2 — satış/stok** (`--sablon satis`) |
| Üyeler | Kadir Tuna Yiğit (B221210378) · M. Yusuf Derdiyok (G231210381) |
| Depo | https://github.com/Senkram/BSM461_Proje_2A_B221210378 |
| Teslim etiketi | [`teslim`](https://github.com/Senkram/BSM461_Proje_2A_B221210378/tree/teslim) — değerlendirilen commit bu etiketin gösterdiği commit'tir ([etiketler](https://github.com/Senkram/BSM461_Proje_2A_B221210378/tags); yerelde `git rev-parse teslim^{commit}`). Commit kimliği raporun kapağında ve SABIS'tedir. |
| Rapor / sunum | SABIS: `BSM461_Proje_2A_B221210378.pdf`, `BSM461_Proje_2A_B221210378_sunum.pdf` |

Bir mağaza zincirinin (20 mağaza, 500 ürün) satış, iade ve stok girişi olaylarından **anlık stok, kritik stok
uyarısı, reddedilen satış ve saatlik net ciro** üreten akış hattı ile **geçmiş günleri analiz eden** toplu hat.
Senaryo kartı (`kanit/senaryo.txt`): ortalama **200 olay/s**, tepe **2×** (≈400 olay/s), uyarı en geç **120 s**,
olayların **%1'i en fazla 10 dk** geç gelir, kayıp sınırı **%1**, ham veri **1095 gün** saklanır,
servis sorgusu **p99 ≤ 200 ms**.

```
 uretici.py ──► Kafka 4.0 "satislar" (3 bölüm, anahtar magaza_id:urun_id)
   (sentetik)      │
                   ├──► Spark 3.5.3 Structured Streaming (is/satis_akis.py, 10 s tetikleme, 11 dk watermark)
                   │       ├─► S3/Delta ham arşiv  s3a://tablolar/akis/satis/kafka_ham
                   │       ├─► stok kararları ─► Kafka "satis_kararlari_v2" ─► saatlik ciro (geçici/kesin)
                   │       └─► Elasticsearch 8.15.3: stok_guncel · stok_uyarilari · satis_reddedilen ·
                   │                                ciro_saatlik_gecici · ciro_saatlik_kesin ─► Kibana 8.15.3
 uretici.py --toplu ──► S3 (SeaweedFS 4.48) s3a://ham/satis/tarih=…/*.jsonl
                   └──► Spark toplu (is/toplu_is.py): JSON ─► temizlik/karantina ─► Parquet (tarih=) ─► Delta
                              ─► boyut join (urunler, magazalar) ─► 2 toplu soru ─► kanit/*.csv, grafikler
```

## Öne çıkan sonuçlar

Sayıların hepsi `kanit/` dosyalarından gelir; ayrıntı ve kaynak dosyası için [`kanit/RAPOR_GIRDILERI.md`](kanit/RAPOR_GIRDILERI.md).

| Konu | Sonuç | Kanıt |
|---|---|---|
| Kart koşulu (200 olay/s, %1 geç ≤10 dk) | geç kalıp atılan olay **0**; uyarı gecikmesi p99 **14,0 s** (sınır 120 s) | `kanit/akis_deneyleri.csv` (E1) |
| Kart dışı geç veri (%30 geç, ≤30 dk) | **%18,95** kayıp — 11 dk watermark'ın bedeli (ön hesap ≈%19,3) | `kanit/akis_deneyleri.csv` (E3) |
| Akış işi çöker (`kill -9`, 30 s) / Kafka 60 s kesilir | ikisinde de kayıp 0; E4 çift karar 0, uyarı p99 60,1 s · E6 48.000/48.000 teslim, uyarı max 78,7 s | `kanit/akis_E4_yeniden_baslatma.txt`, `kanit/kirilma-deneyi.txt` |
| Yazım ortasında hata (Z11 betiği) | **PASS** — ham ciro 220 ↔ tekilleştirilmiş 110 | `kanit/z11_hata_deneyi.csv` |
| JSON ↔ Parquet (aynı sorgu) | 0,860 s ↔ 0,216 s | `kanit/z2_z4_depolama.txt` |
| Küçük dosya (2.800 dosya) ↔ birleştirilmiş | sorgu 4,703 s ↔ 0,283 s | `kanit/z4_dosya_duzeni.csv` |
| Yarıda kesilen yazma | çıplak Parquet okunamaz hâle geldi; Delta tablosu değişmedi | `kanit/delta-atomik-deney.txt` |
| Servis sorgusu (ES, 4 erişim deseni) | p99 1,1–8,5 ms (sınır 200 ms) | `kanit/z6_ciro_sorgu.csv` |
| Kafka kalıcılığı (kit ayarı ↔ düzeltme) | container yeniden oluşunca 1000 mesajdan 0 ↔ 1000 kaldı | `kanit/kafka-kalicilik-*.txt` |

**Pano (Z9)** — `kanit/kibana-pano.png`:

![Kibana panosu](kanit/kibana-pano.png)

**Toplu hat (Z5)** — Spark UI: [`kanit/spark-ui-1.png`](kanit/spark-ui-1.png), [`kanit/spark-ui-2-sql.png`](kanit/spark-ui-2-sql.png) ·
**Veri kalitesi / analiz (Z10)** — [`grafik1`](kanit/grafik1_kategori_ciro_iade.png), [`grafik2`](kanit/grafik2_urun_carpiklik.png),
[`grafik3`](kanit/grafik3_gun_saat_isi.png), [`grafik4`](kanit/grafik4_magaza_ciro.png) · **Ortam** — [`kanit/ortam.png`](kanit/ortam.png)

**YZ beyanı ve iş bölümü:** [`kanit/yz-kullanim.md`](kanit/yz-kullanim.md) — araç Claude Opus 5.5; Z0–Z6 Kadir Tuna Yiğit,
Z7–Z12 M. Yusuf Derdiyok.

---

## 1. Gereksinimler

- Docker Desktop (Windows: WSL 2 arka ucu) ya da Docker Engine + Compose. Docker'a en az **5 GB**, satış akışı
  Elasticsearch + Kibana ile çalıştığı için **7–8 GB** önerilir (`%UserProfile%\.wslconfig` → `memory=8GB`).
- ~15 GB boş disk; ilk kurulumda imajlar (~6 GB) ve Spark kütüphaneleri (~300 MB) indirilir.
- Komutlar **depo kökünden** çalıştırılır. Windows'ta Git Bash kullanıyorsanız önce `export MSYS_NO_PATHCONV=1`
  (yoksa Git Bash `/kit/...` ve `^/...` gibi argümanları Windows yoluna çevirir; `dogrula.sh` bundan etkilenir).

## 2. Sıfırdan kurulum ve çalıştırma (sırayla)

```bash
# 0) Depoyu teslim etiketiyle al
git clone https://github.com/Senkram/BSM461_Proje_2A_B221210378.git
cd BSM461_Proje_2A_B221210378
git checkout teslim                  # değerlendirilen sürüm
export MSYS_NO_PATHCONV=1            # yalnızca Windows Git Bash

# 1) Çekirdek + Elasticsearch + Kibana (ilk seferde imajlar iner, araclar imajı derlenir)
docker compose --profile pano up -d --build
docker compose --profile pano ps     # kafka, s3, elasticsearch "healthy"

# 2) Ortam doğrulama (ilk --tam çalıştırmada Spark kütüphaneleri iner)
./dogrula.sh --tam | tee kanit/dogrula-tam.txt
#   PowerShell: docker compose exec araclar python araclar/dogrula.py

# 3) Senaryo kartı ve mağaza bazlı başlangıç stoğu (ikisi de depoda hazır; yeniden üretmek için)
docker compose exec araclar python araclar/senaryo.py --grup B221210378 --sablon satis > kanit/senaryo.txt
docker compose exec araclar python araclar/stok.py --grup B221210378      # → kanit/stok_baslangic_magaza.csv
docker compose exec araclar python -m unittest discover -s araclar -v     # stok ve üretici birim testleri
```

### 2.1 Toplu hat (Z1, Z5, Z2, Z4, Z7, Z10)

```bash
# Ölçek hesabı (Z1): örnek olay boyutundan günlük/yıllık hacim (kanit/z1_olcek.csv)
docker compose exec araclar python analiz/z1_olcek.py

# Ham veri: 14 günde 2.000.000 olay (s3://ham/satis/ önce silinir)
docker compose exec araclar python araclar/uretici.py --grup B221210378 --sablon satis --toplu 2000000 --gun 14 | tee kanit/uretim-toplu.txt

# Toplu hat: şema elle · kirli veri (at/düzelt/karantina) · Parquet · Delta (2 sürüm) · join · 2 soru · explain · join stratejisi ölçümü
docker compose exec spark spark-submit is/toplu_is.py --sablon satis 2>&1 | tee kanit/toplu_is.txt
#   Spark UI ekran görüntüsü için: ... is/toplu_is.py --sablon satis --ui-bekle 300   → http://localhost:4040

docker compose exec spark spark-submit analiz/z2_z4_depolama_olcum.py 2>&1 | tee kanit/z2_z4_depolama.txt
docker compose exec spark spark-submit analiz/z3_toplu_sicak_nokta.py 2>&1 | tee kanit/z3_toplu_sicak_nokta.txt
docker compose exec spark spark-submit analiz/z7_delta_deney.py --kip gecmis 2>&1 | tee kanit/delta-surumler.txt
bash analiz/z7_atomik_deney.sh 2>&1 | tee kanit/delta-atomik-deney.txt     # yarıda kesilen yazma: Parquet ↔ Delta
docker compose exec araclar python analiz/grafikler.py                       # kanit/grafik*.png + grafik_bulgulari.txt
```

### 2.2 Akış hattı (Z8, Z6, Z9, Z11)

```bash
# Konu: 3 bölüm (gerekçe: kanit/RAPOR_GIRDILERI.md Z8). Yoksa üretici de otomatik açar (KAFKA_NUM_PARTITIONS=3).
docker compose exec araclar python -c "from confluent_kafka.admin import AdminClient,NewTopic; a=AdminClient({'bootstrap.servers':'kafka:29092'}); 'satislar' in a.list_topics(timeout=10).topics or a.create_topics([NewTopic('satislar',3,1)])['satislar'].result()"

# Terminal 1 — akış işi (Elasticsearch'e yazar; Ctrl+C ile durur, aynı checkpoint ile kaldığı yerden devam eder)
docker compose exec spark spark-submit is/satis_akis.py --cikti es

# Terminal 2 — kart koşullarında üretici (geç oranı/gecikmesi senaryo kartından gelir)
docker compose exec araclar python araclar/uretici.py --grup B221210378 --sablon satis --hiz 200 --sure 360

# Bir deney penceresini ölç (üreticinin başlangıç/bitiş UTC zamanı; sonuç kanit/akis_deneyleri.csv)
docker compose exec spark spark-submit analiz/z8_akis_olcum.py --etiket E1-kart --bas <UTC> --bit <UTC> --gonderilen 72000
```

Yapılan akış deneyleri, zamanları ve komutları `kanit/akis_deney_zamanlari.txt` ve `kanit/RAPOR_GIRDILERI.md`
içindedir (E1 kart koşulu, E2 geç oranı %30, E3 geç oranı %30 + 30 dk gecikme, yeniden başlatma, tepe yük, Kafka
kesintisi).

```bash
docker compose exec araclar python analiz/z6_sorgu_olcum.py          # stok nokta sorgusu p99 (kanit/z6_sorgu.csv)
docker compose exec araclar python analiz/z6_ciro_sorgu_olcum.py     # 4 erişim deseni p99 (kanit/z6_ciro_sorgu.csv)
docker compose exec araclar python analiz/z3_partition_olcum.py      # Kafka bölüm dağılımı (kanit/z3_partition.csv)
docker compose exec araclar python analiz/z8_acks_olcum.py           # acks/idempotent bedeli (kanit/z8_acks.csv)
docker compose exec spark spark-submit analiz/z11_hata_deneyi.py 2>&1 | tee kanit/z11_hata_deneyi.log
bash analiz/kafka_kalicilik_testi.sh 2>&1 | tee kanit/kafka-kalicilik-sonra-duzeltme.txt   # Kafka verisi yeniden oluşturmada kalıyor mu
```

**Pano (Z9):** `docker compose exec araclar python analiz/kibana_pano_kur.py [--bas ISO --bit ISO]` veri görünümlerini ve
panoyu kurar → `http://localhost:5601/app/dashboards#/view/bsm461-satis-pano`. Veriyi Elasticsearch'ten alır; akış 10 s'de bir yazar.
Ekran görüntüleri: `analiz/ekran_goruntusu.py` (Playwright imajında, `--network bsm461_default`; kullanım dosyanın başında).

**Projeksiyonları Kafka geçmişinden yeniden kurmak:** önce akışı durdurun, sonra
`spark-submit is/satis_projeksiyon_yenile.py` (kuru deneme) → `... --execute`. Beş ES indeksini silip yeniden kurar
ve `satis_kararlari_v2`'yi doldurur; ham `satislar` konusu ve S3/Delta arşivi değişmez.

## 3. Akış hattının iş kuralları

- Stok olayları mağaza-ürün anahtarı için **Kafka ofset sırasıyla** uygulanır (aynı anahtar aynı bölüme gider;
  farklı mağaza-ürünler arasında sıra garantisi yoktur ve gerekmez).
- Satış adedi mevcut stoktan büyükse satışın **tamamı reddedilir** (stok ve ciro değişmez, `satis_reddedilen`).
  İade stoğu değiştirmez, net cirodan düşülür. `stok_girisi` stoğu artırır.
- Başlangıç stoğu kitte yalnızca ürün bazındadır; `araclar/stok.py` bunu mağazalara **m² ile orantılı**
  dağıtır (`kanit/stok_baslangic_magaza.csv`, 10.000 mağaza-ürün). Kritik eşik = başlangıç stoğunun %10'u.
- Uyarı, mikro-yığın sonunda kritik olmayan → kritik geçişinde üretilir; `uyari_gecikmesi_ms` = Kafka kayıt
  zamanı → uyarının hazırlanması, `olay_gecikmesi_ms` = olayın geçliği.
- Tekrar: `olay_id` ile `dropDuplicatesWithinWatermark`. **Watermark 11 dk** = karttaki 10 dk geç sınırı + 1 dk pay.
  Geçici ciro her yığında güncellenir; kesin ciro pencere sonu watermark'ı geçince (≥11 dk sonra) yazılır.
- Her sorgunun ayrı kalıcı S3 checkpoint'i vardır; yeniden başlatma Kafka ofsetlerinden devam eder.

## 4. `kanit/` dosyaları ve üreten komut

| Dosya | Üreten |
|---|---|
| `senaryo.txt` | `araclar/senaryo.py --grup B221210378 --sablon satis` |
| `dogrula-tam.txt` | `./dogrula.sh --tam` |
| `stok_baslangic_magaza.csv` | `araclar/stok.py --grup B221210378` |
| `uretim-toplu.txt` | `uretici.py … --toplu 2000000 --gun 14` |
| `toplu_is.txt`, `explain-1.txt`, `explain-2.txt`, `toplu_kirli_veri.csv`, `toplu_soru*.csv` | `is/toplu_is.py` |
| `z1_olcek.csv` | `analiz/z1_olcek.py` |
| `z2_z4_depolama.txt`, `z2_codec.csv`, `z4_dosya_duzeni.csv` | `analiz/z2_z4_depolama_olcum.py` |
| `z3_partition.csv` | `analiz/z3_partition_olcum.py` (konudaki **mevcut** kayıtları ölçer; sayı veri hacmiyle değişir) |
| `z3_toplu_sicak_nokta.txt/.csv` | `analiz/z3_toplu_sicak_nokta.py` |
| `z6_sorgu.csv` | `analiz/z6_sorgu_olcum.py` |
| `z6_ciro_sorgu.csv/.txt` | `analiz/z6_ciro_sorgu_olcum.py` |
| `delta-surumler.txt` | `analiz/z7_delta_deney.py --kip gecmis` |
| `delta-atomik-deney.txt`, `delta-sema-zorlama.txt` | `analiz/z7_atomik_deney.sh` |
| `z7_parquet_commit_izleme.txt` | `analiz/z7_s3_izle.py` + kesilmeyen Parquet overwrite (komut dosyanın içinde) |
| `akis_deneyleri.csv`, `akis_deney_zamanlari.txt`, `uretici_E*.txt` | akış deneyleri + `analiz/z8_akis_olcum.py` |
| `akis_E4_yeniden_baslatma.txt`, `akis_E5_tepe.txt`, `kirilma-deneyi.txt` | `analiz/akis_deneyi.sh yeniden-baslatma \| tepe \| kafka-kesinti` |
| `satis_akis_calisma.log` | deneyler boyunca `is/satis_akis.py --cikti es` günlüğü |
| `z8_acks.csv/.txt` | `analiz/z8_acks_olcum.py` (`z8_acks_ilk_deneme_*.txt`: geçersiz ilk deneme) |
| `z11_hata_deneyi.csv/.log` | `analiz/z11_hata_deneyi.py` (`z11_hata_deneyi_*_deneme_*.log`: düzeltme öncesi başarısız denemeler) |
| `kafka-kalicilik-once-kit.txt`, `kafka-kalicilik-sonra-duzeltme.txt` | `analiz/kafka_kalicilik_testi.sh` (kit ayarı ↔ `KAFKA_LOG_DIRS` düzeltmesi) |
| `ortam.png`, `spark-ui-1.png`, `spark-ui-2-sql.png`, `kibana-pano.png`, `kibana_pano_degerleri.txt` | `analiz/ekran_goruntusu.py`, `analiz/kibana_pano_kur.py` |
| `docker-katman-bozulmasi.txt` | bozuk imaj belirtileri (oturum çıktısından) + depo yenilendikten sonra canlı kontrol |
| `kirilma-bellek-oom.txt` | 1 GB sürücüyle `z7_delta_deney.py --kip yaz` (OOM) |
| `z3_partition_2026-12-04_50475kayit.csv` | 4 Aralık'taki ilk Kafka bölüm ölçümü (karşılaştırma için) |
| `birim_testleri.txt`, `bilesen_surumleri.txt` | `python -m unittest discover` · `docker compose images` vb. |
| `grafik*.png`, `grafik_bulgulari.txt` | `analiz/grafikler.py` |
| `olcumler.csv` | yukarıdaki ölçüm betiklerinin hepsi (`analiz/olcum_kayit.py`, ölçüm başına bir satır) |
| `RAPOR_GIRDILERI.md`, `yz-kullanim.md` | rapor girdi paketi ve YZ kullanım günlüğü |

## 5. Kitten değişenler

| Dosya | Değişiklik |
|---|---|
| `araclar/uretici.py` | Satış Kafka anahtarı `magaza_id:urun_id` (eksikse anahtarsız); akışta her özgün olaya `olay_id` (kasıtlı tekrar aynı kimlik) |
| `araclar/ortak.py`, `is/akis_iskelet.py` | Satış anahtarı/şeması (`olay_id`) |
| `araclar/Dockerfile` | `matplotlib` eklendi (grafikler) — imaj etiketi `bsm461-araclar:3` |
| `docker-compose.yml` | (1) `bsm461-araclar:3` etiketi; (2) Kafka'ya `KAFKA_LOG_DIRS: /var/lib/kafka/data`. Kit ayarında bu yoktu: `kafka-veri` volume'u bağlı ama boş kalıyor, Kafka varsayılan `/tmp/kafka-logs`'a yazıyordu → container yeniden oluşunca (`down`, `up --force-recreate`, imaj güncelleme) **bütün Kafka geçmişi siliniyordu**. Ölçüm: 1000 mesaj → yeniden oluşturma sonrası 0 (kit) ↔ 1000 (düzeltme) — `kanit/kafka-kalicilik-*.txt`. `stop`/`start` veriyi korur (E6 deneyi bu yüzden geçerli). |
| `is/toplu_is.py` | Kit iskeleti yerine Şablon 2 toplu hattı |
| `analiz/z11_hata_deneyi.py` | (1) bekleme koşulu `lastProgress` yerine `recentProgress` (boş tetiklemeler `numInputRows=0` yazıyordu → yanlış zaman aşımı); (2) `z11_` ES indeksleri her çalıştırmada `run_id` ile ayrılır (önceki denemenin belgeleri sayıma karışıyordu). Başarısız iki deneme `kanit/z11_hata_deneyi_*.log` |
| Yeni | `is/satis_akis.py`, `is/satis_projeksiyon_yenile.py`, `araclar/stok.py`, `araclar/test_*.py`, `analiz/*.py`, `analiz/*.sh` |
| `.gitignore` | `docker-compose.override.yml` (makineye özel ayar, depoya girmez) |
| `README.md` | Proje README'si; kitin orijinal README'si `docs/KIT_README.md` |

**Ölçüm makinesine özel not:** Ölçümlerin yapıldığı Windows makinede Docker Desktop bir çökme sırasında
containerd katmanlarını yarım bıraktı (`apache/kafka:4.0.0` içinde `libjvm.so` 20 MiB'ta kesik → JVM "Bus error";
seaweedfs amd64 taban katmanı "failed to stat parent"). O sırada yerel (depoda olmayan) `docker-compose.override.yml` ile aynı
sürümün `apache/kafka-native:4.0.0` (GraalVM yerel derleme) ve seaweedfs `linux/386` yapısı kullanıldı; bu
README'deki ölçümler bu düzenle alındı. 11 Aralık'ta Docker Desktop'ın imaj deposu containerd'den klasik `overlay2`'ye
alınarak (Settings → General → "Use containerd for pulling and storing images" kapalı) imajlar temiz indirildi; override
kaldırıldı ve depodaki `docker-compose.yml` resmî imajlarla `./dogrula.sh --tam` tamamen ✅ geçti. Temiz bir makinede
override gerekmez.

## 6. Bilinçli sadeleştirmeler ve bilinen sınırlar

- Kafka **tek düğüm, RF=1** (`min.insync.replicas` anlamsız): düğüm kaybı = veri kaybı. Üretimde RF=3, `min.insync.replicas=2`.
- S3 (SeaweedFS) **tek düğüm**, çoğaltma yok. Spark `local[*]` (sürücü ve yürütücü aynı JVM, 1 GB sürücü belleği).
- Elasticsearch **tek düğüm, replika 0**; güvenlik (parola/TLS) kapalı — yalnızca yerel geliştirme.
- Akış `foreachBatch` içinde stok durumunu ES'ten okuyup yazar (`_mget` + `_bulk`): tek yazıcı varsayar; iki akış
  örneği aynı anda çalıştırılmamalı.
- Z6 ölçümleri tek istemcili, sıralı sorgulardır (eşzamanlı okuma yükü testi değildir).
- `z3_partition.csv` konudaki mevcut kayıtları ölçer; sıfırdan çalıştırmada sayılar değişir.

## 7. Durdurma ve temizlik

```bash
docker compose --profile pano stop                                        # durdur (veri durur)
docker compose --profile arama --profile pano --profile servis down       # kapsayıcıları kaldır (veri volume'larda durur; Kafka için KAFKA_LOG_DIRS gerekli, §5)
docker compose --profile arama --profile pano --profile servis down -v    # ⚠️ BÜTÜN VERİYİ siler (geri alınamaz)
```

## 8. Sık karşılaşılan sorunlar

| Belirti | Çözüm |
|---|---|
| `dogrula.sh` "bsm461-kafka çalışmıyor" ama kapsayıcı ayakta (Git Bash) | `export MSYS_NO_PATHCONV=1` |
| Elasticsearch `exited (137)` / Spark `OutOfMemoryError` | Docker belleğini 8 GB'a çıkarın, Kibana'yı kapatın, aynı anda tek `spark-submit` |
| Akış işi hiçbir şey yazmıyor | Akışı üreticiden **önce** başlatın (yeni checkpoint `latest` ofsetten başlar) |
| Kesin ciro boş | Normal: pencere sonu + 11 dk watermark geçmeden kesin sonuç yazılmaz |
| `dogrula.sh: /bin/bash^M` | Dosyayı LF satır sonuyla kaydedin ya da `python araclar/dogrula.py` |

Kitin ayrıntılı kurulum notları ve servis tablosu: `docs/KIT_README.md`.
