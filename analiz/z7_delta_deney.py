# -*- coding: utf-8 -*-
"""Z7 — Delta Lake: sürüm geçmişi, zaman yolculuğu ve yarıda kesilen yazma (atomiklik) deneyi.

Kipler (analiz/z7_atomik_deney.sh hepsini sırayla çalıştırır):
  --kip gecmis   : s3a://tablolar/satis geçmişi + versionAsOf, akış ham arşivinin geçmişi → kanit/delta-surumler.txt
  --kip hazirla  : deney tabloları: çıplak Parquet klasörü ve Delta tablo (aynı 1.993.352 satır, sürüm 0)
  --kip yaz --hedef parquet|delta : ~20 milyon satırlık OVERWRITE başlatır ("YAZMA BASLADI" yazar);
                   dışarıdan süreç öldürülerek yarıda kesilir
  --kip kontrol  : yarıda kesmeden sonra iki tablonun okunabilirliği, satır sayısı, dosyaları
"""
import argparse
import sys
import time

from pyspark.sql import SparkSession, functions as F

sys.path.insert(0, "/kit/analiz")
from olcum_kayit import kaydet, olcum  # noqa: E402

ap = argparse.ArgumentParser()
ap.add_argument("--kip", required=True, choices=["gecmis", "hazirla", "yaz", "kontrol"])
ap.add_argument("--hedef", choices=["parquet", "delta"])
ap.add_argument("--carpan", type=int, default=10)
a = ap.parse_args()

TABLO = "s3a://tablolar/satis"
ARSIV = "s3a://tablolar/akis/satis/kafka_ham"
D_PARQUET = "s3a://islenmis/_z7/ciplak_parquet"
D_DELTA = "s3a://tablolar/_z7/delta_tablo"
KAYNAK = "analiz/z7_delta_deney.py → kanit/delta-atomik-deney.txt"

spark = SparkSession.builder.appName(f"z7-{a.kip}-{a.hedef or ''}").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
jvm = spark._jvm
hconf = spark._jsc.hadoopConfiguration()


def dosyalar(yol):
    p = jvm.org.apache.hadoop.fs.Path(yol)
    fs = p.getFileSystem(hconf)
    if not fs.exists(p):
        return []
    it = fs.listFiles(p, True)
    sonuc = []
    while it.hasNext():
        st = it.next()
        sonuc.append((st.getPath().toString().replace(yol, ""), st.getLen()))
    return sonuc


if a.kip == "gecmis":
    print(f"== {TABLO} — DESCRIBE HISTORY ==")
    spark.sql(f"DESCRIBE HISTORY delta.`{TABLO}`") \
        .select("version", "timestamp", "operation", "operationParameters", "operationMetrics") \
        .show(truncate=False)
    for v in [0, 1]:
        df = spark.read.format("delta").option("versionAsOf", v).load(TABLO)
        print(f"versionAsOf={v}: {df.count():,} satır · en son tarih {df.agg(F.max('tarih')).first()[0]}")
    print(f"son sürüm: {spark.read.format('delta').load(TABLO).count():,} satır")
    p = jvm.org.apache.hadoop.fs.Path(ARSIV)
    if p.getFileSystem(hconf).exists(p):
        g = spark.sql(f"DESCRIBE HISTORY delta.`{ARSIV}`")
        print(f"\n== {ARSIV} (akış ham arşivi) — {g.count()} sürüm, ilk ve son 5 ==")
        g.select("version", "timestamp", "operation", "operationMetrics").orderBy("version").show(5, truncate=False)
        g.select("version", "timestamp", "operation", "operationMetrics").orderBy(F.desc("version")).show(5, truncate=False)
    else:
        print(f"\n{ARSIV} henüz yok (akış hattı çalıştırılmadı)")

elif a.kip == "hazirla":
    kaynak = spark.read.parquet("s3a://islenmis/satis/")
    kaynak.write.mode("overwrite").parquet(D_PARQUET)
    kaynak.write.format("delta").mode("overwrite").save(D_DELTA)
    print(f"hazır: Parquet {spark.read.parquet(D_PARQUET).count():,} satır · "
          f"Delta {spark.read.format('delta').load(D_DELTA).count():,} satır, "
          f"{spark.sql(f'DESCRIBE HISTORY delta.`{D_DELTA}`').count()} sürüm")

elif a.kip == "yaz":
    kaynak = spark.read.parquet("s3a://islenmis/satis/")
    buyuk = (kaynak.crossJoin(spark.range(a.carpan).withColumnRenamed("id", "kopya"))
             .drop("kopya")                                        # şema aynı kalsın (Delta şema zorlaması)
             .repartition(40))                                     # ~20 M satır, 40 dosya: yazma birkaç on saniye sürer
    hedef = D_PARQUET if a.hedef == "parquet" else D_DELTA
    print(f"YAZMA BASLADI {a.hedef} {hedef} {time.strftime('%H:%M:%S')}", flush=True)
    if a.hedef == "parquet":
        buyuk.write.mode("overwrite").parquet(hedef)
    else:
        buyuk.write.format("delta").mode("overwrite").save(hedef)
    print(f"YAZMA BITTI {a.hedef} {time.strftime('%H:%M:%S')}  (deney kesilmedi!)", flush=True)

elif a.kip == "kontrol":
    olcumler = []
    # Çıplak Parquet
    pq = dosyalar(D_PARQUET)
    veri = [d for d in pq if d[0].endswith(".parquet") and "/_temporary" not in d[0]]
    gecici = [d for d in pq if "/_temporary" in d[0]]
    print(f"== Çıplak Parquet {D_PARQUET} ==")
    print(f"  görünen veri dosyası: {len(veri)} · _temporary altında yarım iş dosyası: {len(gecici)} · "
          f"_SUCCESS var mı: {any(d[0].endswith('_SUCCESS') for d in pq)}")
    try:
        n_pq = spark.read.parquet(D_PARQUET).count()
        print(f"  okuma: {n_pq:,} satır (önce 1.993.352 idi)")
    except Exception as e:                                       # klasör boşsa şema çıkarılamaz
        n_pq = -1
        print(f"  okuma HATASI: {str(e).splitlines()[0][:200]}")
    # Delta
    print(f"== Delta {D_DELTA} ==")
    g = spark.sql(f"DESCRIBE HISTORY delta.`{D_DELTA}`")
    g.select("version", "timestamp", "operation", "operationMetrics").show(truncate=False)
    n_delta = spark.read.format("delta").load(D_DELTA).count()
    dl = dosyalar(D_DELTA)
    veri_d = [d for d in dl if d[0].endswith(".parquet")]
    print(f"  okuma: {n_delta:,} satır · klasördeki parquet dosyası: {len(veri_d)} "
          f"(yarım yazmadan kalan, commit edilmemiş dosyalar dahil; okuyucu _delta_log'a göre seçer)")
    olcumler += [
        olcum("Z7-atomik-parquet-satir", "Z7", "yarida kesilen overwrite sonrasi ciplak Parquet satir (-1 = okunamadi)",
              n_pq, "satir", 1, "once 1.993.352", KAYNAK),
        olcum("Z7-atomik-parquet-dosya", "Z7", "yarida kesme sonrasi ciplak Parquet gorunen veri dosyasi",
              len(veri), "dosya", 1, "", KAYNAK),
        olcum("Z7-atomik-delta-satir", "Z7", "yarida kesilen overwrite sonrasi Delta satir", n_delta, "satir", 1,
              "once 1.993.352", KAYNAK),
        olcum("Z7-atomik-delta-surum", "Z7", "yarida kesme sonrasi Delta surum sayisi", g.count(), "surum", 1, "", KAYNAK),
        olcum("Z7-atomik-delta-yetim-dosya", "Z7", "Delta klasorundeki parquet dosyasi (commit edilmemisler dahil)",
              len(veri_d), "dosya", 1, "VACUUM ile temizlenir", KAYNAK),
    ]
    kaydet(olcumler)

spark.stop()
