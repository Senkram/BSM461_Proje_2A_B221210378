# YZ Kullanım Günlüğü (rapor Z12 için)

> Bu dosya, projede yapay zekâ araçlarının **nerede, ne kadar** kullanıldığını ve çıktıları **kimin doğruladığını**
> kayda geçirir. Doğrulayan üye ve iş bölümü grubun beyanıdır (bkz. §5).

## 1. Kullanılan araçlar

| Araç | Model | Ne için |
|---|---|---|
| Claude Code (VS Code eklentisi) | Claude Opus 5.5 (`claude-opus-5-5`) | 11 Aralık 2026 oturumu: ortam kurulumu ve hata ayıklama, toplu hat ve ölçüm betiklerinin yazılması, deneylerin çalıştırılması, README ve rapor girdi paketi |
| Claude (sohbet) | Claude Opus 5.5 | Görev planı (`BSM461_Claude_Code_Gorev_Plani.md`), rapor ve sunum metni (`RAPOR_GIRDILERI.md`'den) |
| Claude | Claude Opus 5.5 | 11 Aralık öncesi kod (`is/satis_akis.py`, `is/satis_projeksiyon_yenile.py`, `araclar/stok.py`, `analiz/z1/z3/z6/z11` ilk sürümleri; "Protatip" commit'i) |

## 2. 11 Aralık 2026 Claude Code oturumu — adım adım

| # | Adım | YZ'nin yaptığı | Çıktı | Doğrulayan üye |
|---|---|---|---|---|
| 1 | Ortam (Faz A) | Docker Desktop çökmesi sonrası bozuk imaj katmanlarını teşhis etti (kafka `libjvm.so` 20 MiB'ta kesik); yerel `docker-compose.override.yml` ile `apache/kafka-native:4.0.0` ve seaweedfs `linux/386` kullandı; `dogrula.sh --tam` çalıştırdı | `kanit/dogrula-tam.txt`, `kanit/bilesen_surumleri.txt` | M. Yusuf Derdiyok |
| 2 | Z11 betiği | Çalıştırdı; iki hata buldu ve düzeltti: `lastProgress` yarışı → `recentProgress`; sabit `z11_` indeks adları → `run_id`'li | `kanit/z11_hata_deneyi.csv` (PASS) + 2 başarısız deneme günlüğü | Kadir Tuna Yiğit |
| 3 | Toplu hat (Z5/Z10) | `is/toplu_is.py`'yi Şablon 2 için baştan yazdı (şema, kirli veri kararı, Parquet, Delta 2 sürüm, join, 2 soru, explain, join stratejisi ölçümü) | `kanit/toplu_is.txt`, `explain-1/2.txt`, `toplu_*.csv` | Kadir Tuna Yiğit |
| 4 | Z2/Z4 | `analiz/z2_z4_depolama_olcum.py` yazdı ve çalıştırdı | `kanit/z2_z4_depolama.txt`, `z2_codec.csv`, `z4_dosya_duzeni.csv` | M. Yusuf Derdiyok |
| 5 | Z3 toplu | `analiz/z3_toplu_sicak_nokta.py` yazdı ve çalıştırdı | `kanit/z3_toplu_sicak_nokta.*` | Kadir Tuna Yiğit |
| 6 | Z7 | `analiz/z7_delta_deney.py`, `z7_atomik_deney.sh`, `z7_s3_izle.py` yazdı; deneyi 5 kez ayarlayarak tekrarladı (OOM, şema uyuşmazlığı, zamanlama) — son geçerli çalıştırma kanıtta | `kanit/delta-surumler.txt`, `delta-atomik-deney.txt`, `delta-sema-zorlama.txt` | M. Yusuf Derdiyok |
| 7 | Z8/Z11 akış deneyleri | `analiz/z8_akis_olcum.py`, `analiz/akis_deneyi.sh`, `analiz/z8_acks_olcum.py` yazdı; E1–E6 deneylerini çalıştırdı | `kanit/akis_deneyleri.csv`, `akis_E*.txt`, `kirilma-deneyi.txt`, `z8_acks.csv` | M. Yusuf Derdiyok |
| 8 | Z6 | `analiz/z6_ciro_sorgu_olcum.py` yazdı ve çalıştırdı | `kanit/z6_ciro_sorgu.csv` | Kadir Tuna Yiğit |
| 9 | Z10 grafikler | `analiz/grafikler.py` yazdı; bulgu cümleleri CSV'den hesaplanıyor | `kanit/grafik*.png`, `grafik_bulgulari.txt` | Kadir Tuna Yiğit |
| 10 | README + rapor girdileri | Proje README'sini yazdı; `kanit/RAPOR_GIRDILERI.md` | — | Kadir Tuna Yiğit + M. Yusuf Derdiyok |
| 11 | Git / teslim | Yerel geçmişi GitHub'daki "Protatip" commit'inin üstüne taşıdı (üyenin commit'i korundu), betiklerin çalıştırma iznini geri verdi, `main` ve `teslim` etiketini gönderdi | `git log` | M. Yusuf Derdiyok |
| 12 | Docker onarımı + Kafka kalıcılığı | Bozulmayı teşhis etti (üye Docker Desktop ayarını değiştirdi); resmî imajlarla doğrulama; kitte `KAFKA_LOG_DIRS` eksikliğini buldu, `analiz/kafka_kalicilik_testi.sh` ile önce/sonra ölçtü ve `docker-compose.yml`'yi düzeltti | `kanit/docker-katman-bozulmasi.txt`, `kanit/kafka-kalicilik-*.txt` | M. Yusuf Derdiyok |
| 13 | Z9 pano + ekran görüntüleri | Kibana panosunu API ile kurdu (`analiz/kibana_pano_kur.py`); Spark UI, Kibana ve ortam görüntülerini ekransız Chromium ile aldı (`analiz/ekran_goruntusu.py`) — planın "elle" kuralından sapma, üyenin isteğiyle | `kanit/kibana-pano.png`, `spark-ui-*.png`, `ortam.png`, `kibana_pano_degerleri.txt` | Kadir Tuna Yiğit |

## 3. YZ'nin yapmadığı / insanın yapması gereken

- Ekran görüntülerinin içeriğinin doğruluğunu bir üyenin kontrol etmesi (görüntüleri YZ aldı, bkz. madde 13).
- Rapor ve sunumdaki gerekçelerin savunulması; sayıların `kanit/` dosyalarıyla çapraz kontrolü.

## 4. İş bölümü ve katkı beyanı

Deneyler ve rapor bölümleri iki üye arasında ders puanlarına göre yaklaşık eşit bölündü. Her üye kendi bölümlerinin
deneyini yürüttü, YZ çıktısını `kanit/` dosyalarıyla karşılaştırarak doğruladı ve sunumda savunmaktan sorumludur.

| Üye | Bölümler (puan) | Deneyler / betikler |
|---|---|---|
| Kadir Tuna Yiğit (B221210378) | Z5 toplu hat (10), Z10 veri kalitesi (7), Z3 bölümleme/sıcak nokta (7), Z6 servis deposu (4), Z9 pano (3), Z11 hata deneyi betiği (Z11'in yarısı, 10) — **41** | `is/toplu_is.py`, `analiz/z3_toplu_sicak_nokta.py`, `analiz/z3_partition_olcum.py`, `analiz/z6_*`, `analiz/grafikler.py`, `analiz/kibana_pano_kur.py`, `analiz/z11_hata_deneyi.py` |
| M. Yusuf Derdiyok (G231210381) | Z8 akış hattı (10), Z11 akış kırılma deneyleri E1–E6 (Z11'in yarısı, 10), Z2 dosya biçimi (5), Z4 nesne deposu (3), Z7 tablo biçimi (5), Z1 ölçek (3), ortam/Docker/Kafka kalıcılığı — **36 + ortam** | `analiz/z8_akis_olcum.py`, `analiz/akis_deneyi.sh`, `analiz/z8_acks_olcum.py`, `analiz/z2_z4_depolama_olcum.py`, `analiz/z7_*`, `analiz/z1_olcek.py`, `analiz/kafka_kalicilik_testi.sh` |
| Birlikte | Z0 mimari ve garanti tablosu (8), Z12 YZ beyanı, README, rapor ve sunum | `kanit/RAPOR_GIRDILERI.md` |

## 5. Kural

Rapordaki her sayı bir komut çıktısından gelir ve `kanit/` altında dosya olarak bulunur (`kanit/olcumler.csv` + ayrıntı
dosyaları). YZ hiçbir sayıyı elle yazmadı; ölçülemeyen kalemler `RAPOR_GIRDILERI.md` içinde "ölçülmedi" olarak belirtildi.
