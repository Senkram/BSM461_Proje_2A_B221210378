# -*- coding: utf-8 -*-
"""Z3 (toplu taraf) — aday bölümleme anahtarlarında sıcak nokta ölçümü ve tuzlama önce/sonra.

Önce: is/toplu_is.py (s3a://islenmis/satis/).
  docker compose exec spark spark-submit analiz/z3_toplu_sicak_nokta.py 2>&1 | tee kanit/z3_toplu_sicak_nokta.txt

Her aday anahtar için:
  • en büyük anahtar değerinin toplam satırlar içindeki payı
  • repartition(8, anahtar) sonrası en dolu bölüm ÷ ortalama bölüm (1,0 = kusursuz denge)
  • anahtara göre bölümleyip bölüm içinde sıralayan işin süresi (noop yazma; 1 ısınma + --tekrar ölçüm)
Ayrıca idempotentlik: tekrarlı ham veri ile tekilleştirilmiş veri arasında net ciro farkı.
"""
import argparse
import sys
import time

from pyspark.sql import SparkSession, functions as F

sys.path.insert(0, "/kit/analiz")
from olcum_kayit import csv_yaz, kaydet, olcum  # noqa: E402

ap = argparse.ArgumentParser()
ap.add_argument("--tekrar", type=int, default=3)
ap.add_argument("--bolum", type=int, default=8)
a = ap.parse_args()
KAYNAK = "analiz/z3_toplu_sicak_nokta.py → kanit/z3_toplu_sicak_nokta.txt"
N = a.bolum

spark = SparkSession.builder.appName("z3-toplu-sicak-nokta").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
spark.conf.set("spark.sql.adaptive.enabled", "false")   # AQE bölümleri birleştirip ölçümü gizlemesin
df = (spark.read.parquet("s3a://islenmis/satis/")
      .withColumn("magaza_urun", F.concat_ws(":", "magaza_id", "urun_id"))
      .withColumn("tuz", (F.rand(461) * N).cast("int"))
      .withColumn("urun_tuzlu", F.concat_ws("#", "urun_id", "tuz"))
      .cache())
toplam = df.count()

ADAYLAR = [("urun_id", "urun_id"), ("magaza_id", "magaza_id"), ("tarih", "tarih"),
           ("magaza_id:urun_id", "magaza_urun"), (f"urun_id + tuz(0..{N - 1})", "urun_tuzlu")]


def zamanla(fonk):
    fonk()
    s = []
    for _ in range(a.tekrar):
        t = time.time()
        fonk()
        s.append(time.time() - t)
    return sum(s) / len(s), s


satirlar, olcumler = [], []
for etiket, kolon in ADAYLAR:
    en_buyuk = df.groupBy(kolon).count().agg(F.max("count")).first()[0]
    farkli = df.select(kolon).distinct().count()
    bolumler = (df.repartition(N, kolon).groupBy(F.spark_partition_id().alias("p")).count().collect())
    sayilar = [r["count"] for r in bolumler] + [0] * (N - len(bolumler))
    ort = toplam / N
    dengesizlik = max(sayilar) / ort
    ort_s, ss = zamanla(lambda: df.repartition(N, kolon).sortWithinPartitions(kolon, "olay_zamani")
                        .write.format("noop").mode("overwrite").save())
    print(f"{etiket:<22} farklı={farkli:>6}  en büyük pay=%{100 * en_buyuk / toplam:5.2f}  "
          f"en dolu/ortalama={dengesizlik:.3f}  bölümler={sorted(sayilar, reverse=True)}  süre ort={ort_s:.2f} s")
    satirlar.append([etiket, farkli, en_buyuk, round(100 * en_buyuk / toplam, 3), round(dengesizlik, 3),
                     max(sayilar), min(sayilar), round(ort_s, 3), "|".join(f"{x:.3f}" for x in ss)])
    kisa = kolon.replace("_", "-")
    olcumler += [
        olcum(f"Z3-toplu-{kisa}-enbuyuk-pay", "Z3", f"{etiket}: en buyuk anahtarin payi",
              round(100 * en_buyuk / toplam, 3), "%", 1, "groupBy count", KAYNAK),
        olcum(f"Z3-toplu-{kisa}-dengesizlik", "Z3", f"{etiket}: en dolu bolum / ortalama ({N} bolum)",
              round(dengesizlik, 3), "oran", 1, f"repartition({N}) + spark_partition_id", KAYNAK),
        olcum(f"Z3-toplu-{kisa}-sure", "Z3", f"{etiket}: repartition+sortWithinPartitions suresi",
              round(ort_s, 3), "s", a.tekrar, "noop yazma; AQE kapali", KAYNAK),
    ]
csv_yaz("z3_toplu_sicak_nokta.csv", ["aday_anahtar", "farkli_deger", "en_buyuk_anahtar_satir", "en_buyuk_pay_yuzde",
                                     "en_dolu_bolum_ortalama_orani", "en_dolu_bolum", "en_bos_bolum", "sure_ort_s",
                                     "sureler_s"], satirlar)

# ── İdempotentlik: tekrar eden olayların etkisi (önce/sonra) ─────────────────
SEMA = ("olay_zamani STRING, siparis_id STRING, magaza_id INT, urun_id INT, adet INT, "
        "birim_fiyat DOUBLE, tur STRING")
ham = spark.read.schema(SEMA).json("s3a://ham/satis/").dropna(subset=["magaza_id", "urun_id", "adet", "tur",
                                                                      "birim_fiyat"])
ciro = (F.sum(F.when(F.col("tur") == "satis", F.col("adet") * F.col("birim_fiyat"))
              .when(F.col("tur") == "iade", -F.col("adet") * F.col("birim_fiyat")).otherwise(0.0)))
adet = F.sum(F.when(F.col("tur") == "satis", F.col("adet")).otherwise(0))
once = ham.agg(ciro.alias("c"), adet.alias("a"), F.count("*").alias("n")).first()
sonra = ham.dropDuplicates().agg(ciro.alias("c"), adet.alias("a"), F.count("*").alias("n")).first()
print(f"tekilleştirmeden: satır={once.n:,} net ciro={once.c:,.2f} satılan adet={once.a:,}")
print(f"tekilleştirince : satır={sonra.n:,} net ciro={sonra.c:,.2f} satılan adet={sonra.a:,}")
print(f"fark            : satır={once.n - sonra.n:,} ciro={once.c - sonra.c:,.2f} adet={once.a - sonra.a:,}")
olcumler += [
    olcum("Z3-idempotent-ciro-fark", "Z3", "tekrarlar tekillestirilmezse fazla sayilan net ciro",
          round(once.c - sonra.c, 2), "TL", 1, "ham (kritik alanlari dolu) - dropDuplicates", KAYNAK),
    olcum("Z3-idempotent-ciro-fark-yuzde", "Z3", "fazla sayilan net ciro orani",
          round(100 * (once.c - sonra.c) / sonra.c, 4), "%", 1, "", KAYNAK),
    olcum("Z3-idempotent-adet-fark", "Z3", "tekrarlar tekillestirilmezse fazla dusulen stok (satilan adet)",
          once.a - sonra.a, "adet", 1, "", KAYNAK),
]
kaydet(olcumler)
spark.stop()
