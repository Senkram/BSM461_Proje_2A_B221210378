# -*- coding: utf-8 -*-
"""Z2 (dosya biçimi, sıkıştırma) ve Z4 (nesne deposunda dosya düzeni) ölçümleri.

Önce: is/toplu_is.py çalışmış olmalı (s3a://islenmis/satis/ temiz Parquet).
  docker compose exec spark spark-submit analiz/z2_z4_depolama_olcum.py 2>&1 | tee kanit/z2_z4_depolama.txt

Ölçülenler (her süre: 1 ısınma + --tekrar ölçüm, ortalama):
  Z2  ham JSON ↔ Parquet toplam bayt; aynı sorgunun iki biçimdeki süresi
  Z2  Parquet codec: snappy / zstd / gzip / none → bayt, yazma süresi, aynı sorgunun okuma süresi
  Z1  Parquet oranının 3 yıllık saklama hacmine (kanit/z1_olcek.csv) uygulanması
  Z4  tarih=…/ başına 1 dosya ↔ küçük dosyalı düzen (200 parça): dosya sayısı, ortalama boyut,
      listeleme süresi, sorgu süresi; küçük dosyaları birleştirme (compaction) önce/sonra
"""
import argparse
import csv
import sys
import time

from pyspark.sql import SparkSession, functions as F

sys.path.insert(0, "/kit/analiz")
from olcum_kayit import csv_yaz, kaydet, olcum  # noqa: E402

ap = argparse.ArgumentParser()
ap.add_argument("--tekrar", type=int, default=3)
a = ap.parse_args()

KAYNAK = "analiz/z2_z4_depolama_olcum.py → kanit/z2_z4_depolama.txt"
HAM = "s3a://ham/satis/"
PARQUET = "s3a://islenmis/satis/"
DENEY = "s3a://islenmis/_z2_z4/"

spark = SparkSession.builder.appName("z2-z4-depolama").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
spark.conf.set("spark.sql.session.timeZone", "UTC")
jvm = spark._jvm
hconf = spark._jsc.hadoopConfiguration()


def fs_ozet(yol):
    """S3 üzerindeki bir klasörün veri dosyası sayısı ve toplam baytı (_delta_log/_SUCCESS hariç)."""
    p = jvm.org.apache.hadoop.fs.Path(yol)
    fs = p.getFileSystem(hconf)
    t = time.time()
    it = fs.listFiles(p, True)
    sayi, bayt = 0, 0
    while it.hasNext():
        st = it.next()
        ad = st.getPath().getName()
        yol_str = st.getPath().toString()
        if ad.startswith("_") or ad.startswith(".") or "/_" in yol_str.replace(yol, ""):
            continue
        sayi += 1
        bayt += st.getLen()
    return sayi, bayt, time.time() - t


def sil(yol):
    p = jvm.org.apache.hadoop.fs.Path(yol)
    p.getFileSystem(hconf).delete(p, True)


def zamanla(fonk, tekrar=a.tekrar):
    fonk()                                     # ısınma
    sureler = []
    for _ in range(tekrar):
        t = time.time()
        fonk()
        sureler.append(time.time() - t)
    return sum(sureler) / len(sureler), sureler


def sorgu(df):
    """Karşılaştırmalarda kullanılan sabit sorgu: mağaza başına satış cirosu (3 sütun okunur)."""
    return (df.filter(F.col("tur") == "satis").groupBy("magaza_id")
              .agg(F.sum(F.col("adet") * F.col("birim_fiyat")).alias("ciro")).collect())


def fmt(s):
    return "|".join(f"{x:.3f}" for x in s)


olcumler = []
MB = 1024 ** 2

# ── Z2-a: ham JSON ↔ Parquet ────────────────────────────────────────────────
SEMA = ("olay_zamani STRING, siparis_id STRING, magaza_id INT, urun_id INT, adet INT, "
        "birim_fiyat DOUBLE, tur STRING")
json_sayi, json_bayt, _ = fs_ozet(HAM)
pq_sayi, pq_bayt, _ = fs_ozet(PARQUET)
json_df = spark.read.schema(SEMA).json(HAM)
pq_df = spark.read.parquet(PARQUET)
ort_json, s_json = zamanla(lambda: sorgu(json_df))
ort_pq, s_pq = zamanla(lambda: sorgu(pq_df))
oran = pq_bayt / json_bayt
print(f"JSON   : {json_sayi} dosya, {json_bayt / MB:.1f} MiB, sorgu ort {ort_json:.2f} s {s_json}")
print(f"Parquet: {pq_sayi} dosya, {pq_bayt / MB:.1f} MiB, sorgu ort {ort_pq:.2f} s {s_pq}  (oran {oran:.3f})")
olcumler += [
    olcum("Z2-json-bayt", "Z2", "ham JSON toplam boyut (2.000.001 satir)", json_bayt, "bayt", 1, "Hadoop FS listFiles", KAYNAK),
    olcum("Z2-parquet-snappy-bayt", "Z2", "temiz Parquet (snappy) toplam boyut", pq_bayt, "bayt", 1, "Hadoop FS listFiles", KAYNAK),
    olcum("Z2-parquet-json-orani", "Z2", "Parquet(snappy)/JSON boyut orani", round(oran, 4), "oran", 1, "", KAYNAK),
    olcum("Z2-sorgu-json-ort", "Z2", "magaza cirosu sorgusu - JSON (sema elle)", round(ort_json, 3), "s", a.tekrar,
          "1 isinma; " + fmt(s_json), KAYNAK),
    olcum("Z2-sorgu-parquet-ort", "Z2", "magaza cirosu sorgusu - Parquet", round(ort_pq, 3), "s", a.tekrar,
          "1 isinma; " + fmt(s_pq), KAYNAK),
]

# ── Z2-b: codec karşılaştırması ─────────────────────────────────────────────
codec_satirlari = []
for codec in ["snappy", "zstd", "gzip", "none"]:
    hedef = f"{DENEY}codec_{codec}/"
    sil(hedef)
    t = time.time()
    (pq_df.repartition("tarih").write.mode("overwrite").option("compression", codec)
     .partitionBy("tarih").parquet(hedef))
    yazma = time.time() - t
    n, b, _ = fs_ozet(hedef)
    df = spark.read.parquet(hedef)
    ort, ss = zamanla(lambda: sorgu(df))
    print(f"codec {codec:<6}: {n} dosya, {b / MB:.2f} MiB, yazma {yazma:.1f} s, okuma ort {ort:.3f} s {ss}")
    codec_satirlari.append([codec, n, b, round(b / json_bayt, 4), round(yazma, 2), round(ort, 3), fmt(ss)])
    olcumler += [
        olcum(f"Z2-codec-{codec}-bayt", "Z2", f"Parquet {codec} toplam boyut", b, "bayt", 1, "", KAYNAK),
        olcum(f"Z2-codec-{codec}-yazma", "Z2", f"Parquet {codec} yazma suresi", round(yazma, 2), "s", 1, "", KAYNAK),
        olcum(f"Z2-codec-{codec}-okuma-ort", "Z2", f"Parquet {codec} magaza cirosu sorgusu", round(ort, 3), "s",
              a.tekrar, "1 isinma; " + fmt(ss), KAYNAK),
    ]
csv_yaz("z2_codec.csv", ["codec", "dosya", "bayt", "json_orani", "yazma_s", "okuma_ort_s", "okuma_sureleri_s"],
        codec_satirlari)

# ── Z1: Parquet oranını saklama hacmine uygula ─────────────────────────────
with open("/kit/kanit/z1_olcek.csv", encoding="utf-8") as f:
    z1 = {r["senaryo"]: r for r in csv.DictReader(f)}
zstd_oran = next(r[3] for r in codec_satirlari if r[0] == "zstd")
for senaryo in ["1x", "10x", "100x"]:
    tib = float(z1[senaryo]["saklama_tib"])
    # Not: z1 saklama hacmi akış olayı baytıyla (olay_id dahil, 199,76 B) hesaplandı; oran toplu JSON'a göre
    # ölçüldü (olay_id yok). olay_id 32 karakterlik onaltılık metindir ve iyi sıkışmaz → oran iyimser bir alt sınırdır.
    olcumler.append(olcum(f"Z1-saklama-parquet-{senaryo}", "Z1",
                          f"{senaryo} 1095 gun saklama - Parquet snappy ile (JSON {tib:.2f} TiB x oran)",
                          round(tib * oran, 4), "TiB", 1, f"oran={oran:.4f}; iyimser (olay_id yok)", KAYNAK))
    olcumler.append(olcum(f"Z1-saklama-zstd-{senaryo}", "Z1",
                          f"{senaryo} 1095 gun saklama - Parquet zstd ile", round(tib * zstd_oran, 4), "TiB", 1,
                          f"oran={zstd_oran}", KAYNAK))

# ── Z4: dosya düzeni ve küçük dosya problemi ────────────────────────────────
iyi_sayi, iyi_bayt, iyi_liste = fs_ozet(PARQUET)
KUCUK = DENEY + "kucuk_dosyalar/"
BIRLESIK = DENEY + "birlestirilmis/"
sil(KUCUK)
sil(BIRLESIK)
t = time.time()
pq_df.repartition(200).write.mode("overwrite").partitionBy("tarih").parquet(KUCUK)   # her gün ~200 parça
kucuk_yazma = time.time() - t
k_sayi, k_bayt, _ = fs_ozet(KUCUK)
liste_k, liste_k_s = zamanla(lambda: fs_ozet(KUCUK))
liste_i, liste_i_s = zamanla(lambda: fs_ozet(PARQUET))
kucuk_df = spark.read.parquet(KUCUK)
ort_k, s_k = zamanla(lambda: sorgu(spark.read.parquet(KUCUK)))   # okuma her seferinde yeniden listeler
t = time.time()
spark.read.parquet(KUCUK).repartition("tarih").write.mode("overwrite").partitionBy("tarih").parquet(BIRLESIK)
birlestirme = time.time() - t
b_sayi, b_bayt, _ = fs_ozet(BIRLESIK)
ort_b, s_b = zamanla(lambda: sorgu(spark.read.parquet(BIRLESIK)))
print(f"tarih başına 1 dosya : {iyi_sayi} dosya, ort {iyi_bayt / iyi_sayi / MB:.2f} MiB, listeleme ort {liste_i:.3f} s")
print(f"küçük dosyalı       : {k_sayi} dosya, ort {k_bayt / k_sayi / 1024:.1f} KiB, listeleme ort {liste_k:.3f} s, "
      f"sorgu ort {ort_k:.2f} s {s_k}")
print(f"birleştirilmiş      : {b_sayi} dosya, ort {b_bayt / b_sayi / MB:.2f} MiB, sorgu ort {ort_b:.2f} s {s_b}, "
      f"birleştirme {birlestirme:.1f} s")
csv_yaz("z4_dosya_duzeni.csv",
        ["duzen", "dosya_sayisi", "toplam_bayt", "ortalama_dosya_bayt", "listeleme_ort_s", "sorgu_ort_s", "sorgu_sureleri_s"],
        [["tarih basina 1 dosya (toplu_is.py)", iyi_sayi, iyi_bayt, iyi_bayt // iyi_sayi, round(liste_i, 3), "", ""],
         ["kucuk dosyali (repartition 200)", k_sayi, k_bayt, k_bayt // k_sayi, round(liste_k, 3), round(ort_k, 3), fmt(s_k)],
         ["birlestirilmis (repartition tarih)", b_sayi, b_bayt, b_bayt // b_sayi, "", round(ort_b, 3), fmt(s_b)]])
olcumler += [
    olcum("Z4-duzen-dosya", "Z4", "islenmis/satis dosya sayisi (tarih=/ basina 1)", iyi_sayi, "dosya", 1, "", KAYNAK),
    olcum("Z4-duzen-ort-bayt", "Z4", "islenmis/satis ortalama dosya boyutu", iyi_bayt // iyi_sayi, "bayt", 1, "", KAYNAK),
    olcum("Z4-kucuk-dosya", "Z4", "kucuk dosyali duzen dosya sayisi", k_sayi, "dosya", 1, "repartition(200)", KAYNAK),
    olcum("Z4-kucuk-ort-bayt", "Z4", "kucuk dosyali duzen ortalama dosya", k_bayt // k_sayi, "bayt", 1, "", KAYNAK),
    olcum("Z4-liste-kucuk-ort", "Z4", "S3 listeleme suresi - kucuk dosyali", round(liste_k, 3), "s", a.tekrar,
          "listFiles recursive; " + fmt(liste_k_s), KAYNAK),
    olcum("Z4-liste-iyi-ort", "Z4", "S3 listeleme suresi - tarih basina 1 dosya", round(liste_i, 3), "s", a.tekrar,
          "listFiles recursive; " + fmt(liste_i_s), KAYNAK),
    olcum("Z4-sorgu-kucuk-ort", "Z4", "magaza cirosu sorgusu - kucuk dosyali (once)", round(ort_k, 3), "s", a.tekrar,
          "okuma+listeleme dahil; " + fmt(s_k), KAYNAK),
    olcum("Z4-sorgu-birlesik-ort", "Z4", "magaza cirosu sorgusu - birlestirilmis (sonra)", round(ort_b, 3), "s",
          a.tekrar, "okuma+listeleme dahil; " + fmt(s_b), KAYNAK),
    olcum("Z4-birlesik-dosya", "Z4", "birlestirme sonrasi dosya sayisi", b_sayi, "dosya", 1, "", KAYNAK),
    olcum("Z4-birlestirme-sure", "Z4", "birlestirme (compaction) suresi", round(birlestirme, 2), "s", 1, "", KAYNAK),
]
kaydet(olcumler)
spark.stop()
