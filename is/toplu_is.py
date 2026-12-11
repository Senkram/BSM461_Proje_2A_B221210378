# -*- coding: utf-8 -*-
"""TOPLU HAT — Şablon 2 (satış/stok) · grup B221210378

  ham JSON (s3a://ham/satis/) ─► şema elle ─► kirli veri ayrımı (at / düzelt / karantina)
     ─► Parquet (s3a://islenmis/satis/, tarih=…) ─► Delta (s3a://tablolar/satis, 2 sürüm)
     ─► boyut join (urunler.csv, magazalar.csv) ─► iki toplu soru ─► explain + join stratejisi ölçümü

Çalıştırma (önce toplu veri üretin):
  docker compose exec araclar python araclar/uretici.py --grup B221210378 --sablon satis --toplu 2000000 --gun 14
  docker compose exec spark spark-submit is/toplu_is.py --sablon satis 2>&1 | tee kanit/toplu_is.txt

Çıktılar: kanit/olcumler.csv (Z5/Z10 satırları), kanit/explain-1.txt, kanit/explain-2.txt,
          kanit/toplu_kirli_veri.csv, kanit/toplu_soru1_*.csv, kanit/toplu_soru2_*.csv
Spark UI ekran görüntüsü için iş sonunda arayüzü açık tutmak: --ui-bekle 300 (saniye)
"""
import argparse
import sys
import time
from pathlib import Path

from pyspark.sql import SparkSession, functions as F, types as T

sys.path.insert(0, "/kit/analiz")
from olcum_kayit import csv_yaz, kaydet, olcum  # noqa: E402

ap = argparse.ArgumentParser()
ap.add_argument("--sablon", default="satis", choices=["satis"],
                help="bu hat yalnızca Şablon 2 (satis) için yazıldı")
ap.add_argument("--tekrar", type=int, default=3, help="performans ölçümünde her varyantın tekrar sayısı")
ap.add_argument("--ui-bekle", type=int, default=0, help="iş bitince Spark UI'yı kaç saniye açık tut")
a = ap.parse_args()

HAM = "s3a://ham/satis/"
BOYUT = "s3a://ham/boyut/satis/"
PARQUET = "s3a://islenmis/satis/"
KARANTINA = "s3a://islenmis/satis_karantina/"
TABLO = "s3a://tablolar/satis"
KANIT = Path("/kit/kanit")
KAYNAK = "is/toplu_is.py → kanit/toplu_is.txt"

spark = SparkSession.builder.appName("toplu-satis").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.session.timeZone", "UTC")
olcumler = []

# ── 1. Ham veriyi ŞEMA ELLE vererek oku ──────────────────────────────────────
# Şema çıkarımı (inferSchema) bütün JSON'u bir kez fazladan okur; ayrıca alan bazen eksik/boş geldiği
# için tür kayabilir. Elle şema: tek okuma, sabit tür. Toplu üretimde olay_id YOKTUR.
SEMA = T.StructType([
    T.StructField("olay_zamani", T.StringType()),
    T.StructField("siparis_id", T.StringType()),
    T.StructField("magaza_id", T.IntegerType()),
    T.StructField("urun_id", T.IntegerType()),
    T.StructField("adet", T.IntegerType()),
    T.StructField("birim_fiyat", T.DoubleType()),
    T.StructField("tur", T.StringType()),
    T.StructField("_bozuk_kayit", T.StringType()),     # JSON olarak hiç ayrıştırılamayan satır
])
t0 = time.time()
ham = (spark.read.schema(SEMA)
       .option("mode", "PERMISSIVE").option("columnNameOfCorruptRecord", "_bozuk_kayit")
       .json(HAM)
       .drop("tarih")                                   # klasör adındaki tarih=… yerine olay_zamani'ndan türetilir
       .withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
       .withColumn("tarih", F.to_date("olay_zamani"))
       .cache())
ham_satir = ham.count()
sure_okuma = time.time() - t0
print(f"ham satır: {ham_satir:,}   ({sure_okuma:.1f} s, şema elle)")

# ── 2. Kirli veri: ölç, sonra karar ver ─────────────────────────────────────
ALANLAR = ["olay_zamani", "siparis_id", "magaza_id", "urun_id", "adet", "birim_fiyat", "tur"]
bos = ham.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in ALANLAR]
                 + [F.sum(F.col("_bozuk_kayit").isNotNull().cast("int")).alias("_bozuk_kayit")]).first()
tekil = ham.drop("_bozuk_kayit").dropDuplicates()
tekil_satir = tekil.count()
tekrar = ham_satir - tekil_satir
# Tekrarlar birebir kopya mı? siparis_id üreticide sayaçtır (her olay için benzersiz). Tekilleştirmeden
# sonra hâlâ aynı siparis_id'yi taşıyan iki satır varsa "birebir kopya" varsayımı yanlış olurdu.
siparis_cakisma = (tekil.filter(F.col("siparis_id").isNotNull())
                   .groupBy("siparis_id").count().filter("count > 1").count())
gecersiz_deger = ham.filter((F.col("adet") <= 0) | (F.col("birim_fiyat") <= 0)
                            | (~F.col("tur").isin("satis", "iade", "stok_girisi"))).count()
print(f"tekrar (birebir kopya): {tekrar:,} · tekilleştirme sonrası aynı siparis_id'li satır grubu: {siparis_cakisma}")
print("boş/eksik alan sayıları:", bos.asDict())
print(f"geçersiz değer (adet<=0, fiyat<=0, bilinmeyen tur): {gecersiz_deger}")

# Ürün fiyatı veride ürün başına sabit mi? Öyleyse boş birim_fiyat ürünün fiyatıyla DÜZELTİLEBİLİR.
fiyat_tablosu = (tekil.filter(F.col("birim_fiyat").isNotNull() & F.col("urun_id").isNotNull())
                 .groupBy("urun_id").agg(F.countDistinct("birim_fiyat").alias("farkli_fiyat"),
                                         F.first("birim_fiyat").alias("urun_fiyati")))
en_cok_farkli_fiyat = fiyat_tablosu.agg(F.max("farkli_fiyat")).first()[0]
print(f"bir üründe görülen en fazla farklı birim_fiyat: {en_cok_farkli_fiyat} (1 ise fiyat ürün başına sabit)")

# Karar:
#   tekrar                → AT (birebir kopya; olay_id olmadığı için tüm sütunlarla tekilleştir)
#   magaza_id/urun_id/adet/tur boş → KARANTİNA (kime/neye ait olduğu bilinmez; uydurulamaz, silinmez)
#   birim_fiyat boş       → DÜZELT (ürünün sabit fiyatıyla doldur; ciroya girer)
#   siparis_id boş        → TUT (analizde kullanılmıyor; işaretle)
kritik_bos = (F.col("magaza_id").isNull() | F.col("urun_id").isNull()
              | F.col("adet").isNull() | F.col("tur").isNull() | F.col("olay_zamani").isNull())
karantina = (tekil.filter(kritik_bos)
             .withColumn("neden", F.concat_ws(",", *[F.when(F.col(c).isNull(), F.lit(c + "_bos"))
                                                     for c in ["olay_zamani", "magaza_id", "urun_id", "adet", "tur"]])))
duzeltilecek = tekil.filter(~kritik_bos)
temiz = (duzeltilecek.join(F.broadcast(fiyat_tablosu.select("urun_id", "urun_fiyati")), "urun_id", "left")
         .withColumn("fiyat_duzeltildi", F.col("birim_fiyat").isNull())
         .withColumn("birim_fiyat", F.coalesce("birim_fiyat", "urun_fiyati"))
         .drop("urun_fiyati")
         .withColumn("siparis_id_bos", F.col("siparis_id").isNull())
         .select("olay_zamani", "siparis_id", "magaza_id", "urun_id", "adet", "birim_fiyat", "tur",
                 "fiyat_duzeltildi", "siparis_id_bos", "tarih"))

karantina.write.mode("overwrite").parquet(KARANTINA)
karantina_satir = spark.read.parquet(KARANTINA).count()
duzeltilen = temiz.filter("fiyat_duzeltildi").count()
siparis_bos_tutulan = temiz.filter("siparis_id_bos").count()

kirli_tablo = [
    ["tekrar (birebir kopya)", tekrar, "atildi", "olay_id yok; tum sutunlar ayni → dropDuplicates()"],
    ["magaza_id bos", bos["magaza_id"], "karantina", "kime ait oldugu bilinmez"],
    ["urun_id bos", bos["urun_id"], "karantina", "urun bilinmez; fiyat/kategori bulunamaz"],
    ["adet bos", bos["adet"], "karantina", "ciro ve stok hesaplanamaz"],
    ["tur bos", bos["tur"], "karantina", "satis/iade/stok_girisi ayrimi yapilamaz"],
    ["birim_fiyat bos", bos["birim_fiyat"], "duzeltildi", "urun basina fiyat sabit → urun fiyatiyla dolduruldu"],
    ["siparis_id bos", bos["siparis_id"], "tutuldu (isaretli)", "analizde kullanilmiyor"],
    ["olay_zamani bos", bos["olay_zamani"], "karantina", "uretici bu alani kirletmiyor"],
    ["JSON ayristirilamadi", bos["_bozuk_kayit"], "karantina", "PERMISSIVE kip ile sayildi"],
    ["gecersiz deger", gecersiz_deger, "-", "adet<=0, fiyat<=0 ya da bilinmeyen tur"],
]
csv_yaz("toplu_kirli_veri.csv", ["kusur", "ham_kayit_sayisi", "karar", "gerekce"], kirli_tablo)
print(f"karantina: {karantina_satir:,} · fiyatı düzeltilen: {duzeltilen:,} · siparis_id boş tutulan: {siparis_bos_tutulan:,}")

olcumler += [
    olcum("Z10-ham-satir", "Z10", "toplu ham satir sayisi", ham_satir, "satir", 1, "count()", KAYNAK),
    olcum("Z10-tekrar", "Z10", "birebir kopya (tekrar) satir", tekrar, "satir", 1, "ham - dropDuplicates()", KAYNAK),
    olcum("Z10-tekrar-oran", "Z10", "tekrar orani", round(100 * tekrar / ham_satir, 4), "%", 1, "tekrar/ham", KAYNAK),
    olcum("Z10-siparis-cakisma", "Z10", "tekillestirme sonrasi ayni siparis_id'li grup", siparis_cakisma, "grup", 1,
          "groupBy(siparis_id) count>1", KAYNAK),
    olcum("Z10-karantina", "Z10", "karantinaya alinan satir", karantina_satir, "satir", 1, KARANTINA, KAYNAK),
    olcum("Z10-fiyat-duzeltilen", "Z10", "birim_fiyat'i duzeltilen satir", duzeltilen, "satir", 1,
          "urun basina sabit fiyat ile coalesce", KAYNAK),
    olcum("Z10-siparis-bos", "Z10", "siparis_id bos tutulan satir", siparis_bos_tutulan, "satir", 1, "", KAYNAK),
    olcum("Z10-fiyat-sabit", "Z10", "bir urunde gorulen en fazla farkli fiyat", en_cok_farkli_fiyat, "adet", 1,
          "countDistinct(birim_fiyat) by urun_id", KAYNAK),
    olcum("Z2-okuma-json-semali", "Z2", "ham JSON okuma+count (sema elle, cache)", round(sure_okuma, 2), "s", 1,
          "spark.read.schema().json()", KAYNAK),
]

# ── 3. Parquet: tarih'e göre bölümle ────────────────────────────────────────
# Sorgular gün aralığına göre filtreliyor → tarih bölümü dosya budamasını (partition pruning) sağlar.
# 14 gün × 1 dosya: repartition("tarih") ile her güne tek dosya (küçük dosya problemi yok, Z4).
t0 = time.time()
temiz.repartition("tarih").write.mode("overwrite").partitionBy("tarih").parquet(PARQUET)
sure_parquet = time.time() - t0
temiz_satir = spark.read.parquet(PARQUET).count()
print(f"Parquet yazıldı: {PARQUET}  {temiz_satir:,} satır ({sure_parquet:.1f} s)")
olcumler += [
    olcum("Z5-temiz-satir", "Z5", "temiz (Parquet) satir", temiz_satir, "satir", 1, "count()", KAYNAK),
    olcum("Z5-parquet-yazma", "Z5", "Parquet yazma suresi (tarih bolumlu)", round(sure_parquet, 2), "s", 1, "", KAYNAK),
]

# ── 4. Delta: iki sürüm (ilk yükleme + yeni gün) ve zaman yolculuğu ─────────
# Sürüm 0: son gün HARİÇ tüm günler (ilk yükleme). Sürüm 1: son gün eklenir (gece çalışan toplu iş gibi).
parquet = spark.read.parquet(PARQUET)
son_gun = parquet.agg(F.max("tarih")).first()[0]
parquet.filter(F.col("tarih") < F.lit(son_gun)).write.format("delta").mode("overwrite") \
       .partitionBy("tarih").save(TABLO)
parquet.filter(F.col("tarih") == F.lit(son_gun)).write.format("delta").mode("append") \
       .partitionBy("tarih").save(TABLO)
gecmis = spark.sql(f"DESCRIBE HISTORY delta.`{TABLO}`").select("version", "timestamp", "operation",
                                                                 "operationMetrics")
gecmis.show(truncate=False)
v0 = spark.read.format("delta").option("versionAsOf", 0).load(TABLO).count()
son = spark.read.format("delta").load(TABLO).count()
print(f"Delta: sürüm 0 = {v0:,} satır · son sürüm = {son:,} satır (eklenen gün {son_gun})")

# ── 5. Boyut tabloları ile join ─────────────────────────────────────────────
urunler = (spark.read.option("header", True)
           .schema("urun_id INT, kategori STRING, marka STRING, birim_maliyet DOUBLE").csv(BOYUT + "urunler.csv"))
magazalar = (spark.read.option("header", True)
             .schema("magaza_id INT, sehir STRING, metrekare INT").csv(BOYUT + "magazalar.csv"))
tablo = spark.read.format("delta").load(TABLO)

# Soru 1: Hangi kategori/marka/ürün en çok satıyor ve en çok iade ediliyor? İade oranı ve brüt kâr.
satis_iade = (tablo.filter(F.col("tur").isin("satis", "iade"))
              .join(urunler, "urun_id")
              .groupBy("kategori", "marka", "urun_id")
              .agg(F.sum(F.when(F.col("tur") == "satis", F.col("adet")).otherwise(0)).alias("satilan_adet"),
                   F.sum(F.when(F.col("tur") == "iade", F.col("adet")).otherwise(0)).alias("iade_adet"),
                   F.sum(F.when(F.col("tur") == "satis", F.col("adet") * F.col("birim_fiyat"))
                         .otherwise(-F.col("adet") * F.col("birim_fiyat"))).alias("net_ciro"),
                   F.sum(F.when(F.col("tur") == "satis", F.col("adet") * (F.col("birim_fiyat") - F.col("birim_maliyet")))
                         .otherwise(0.0)).alias("brut_kar"))
              .withColumn("iade_orani", F.col("iade_adet") / F.col("satilan_adet"))
              .orderBy(F.desc("satilan_adet")))

# Soru 2: Mağazalar nasıl karşılaştırılıyor (m² başına ciro) ve satış gün/saate göre nasıl değişiyor?
tr = F.from_utc_timestamp("olay_zamani", "Europe/Istanbul")
magaza_sorgu = (tablo.filter(F.col("tur") == "satis")
                .join(magazalar, "magaza_id")
                .groupBy("magaza_id", "sehir", "metrekare")
                .agg(F.sum(F.col("adet") * F.col("birim_fiyat")).alias("ciro"), F.count("*").alias("satis_olayi"))
                .withColumn("m2_basina_ciro", F.col("ciro") / F.col("metrekare"))
                .orderBy(F.desc("ciro")))
saat_sorgu = (tablo.filter(F.col("tur") == "satis")
              .withColumn("gun", F.date_format(tr, "E")).withColumn("gun_no", F.dayofweek(tr))
              .withColumn("saat", F.hour(tr))
              .groupBy("gun_no", "gun", "saat").agg(F.count("*").alias("satis_olayi"),
                                                     F.sum(F.col("adet") * F.col("birim_fiyat")).alias("ciro"))
              .orderBy("gun_no", "saat"))


def plan_metni(df):
    return spark._jvm.org.apache.spark.sql.api.python.PythonSQLUtils.explainString(
        df._jdf.queryExecution(), "formatted")


(KANIT / "explain-1.txt").write_text(
    "# Soru 1 — kategori/marka/ürün satış-iade (varsayılan: broadcast hash join)\n"
    "# is/toplu_is.py · spark.sql.autoBroadcastJoinThreshold = varsayılan (10 MB)\n\n" + plan_metni(satis_iade),
    encoding="utf-8")
print("→ kanit/explain-1.txt")

# ── 6. Sonuçları yaz (grafikler için) ───────────────────────────────────────
t0 = time.time()
s1 = satis_iade.collect()
sure_s1 = time.time() - t0
csv_yaz("toplu_soru1_urun.csv", ["kategori", "marka", "urun_id", "satilan_adet", "iade_adet", "net_ciro",
                                 "brut_kar", "iade_orani"],
        [[r.kategori, r.marka, r.urun_id, r.satilan_adet, r.iade_adet, round(r.net_ciro, 2), round(r.brut_kar, 2),
          round(r.iade_orani or 0, 5)] for r in s1])
kategori = (satis_iade.groupBy("kategori")
            .agg(F.sum("satilan_adet").alias("satilan_adet"), F.sum("iade_adet").alias("iade_adet"),
                 F.sum("net_ciro").alias("net_ciro"), F.sum("brut_kar").alias("brut_kar"),
                 F.count("*").alias("urun_sayisi"))
            .withColumn("iade_orani", F.col("iade_adet") / F.col("satilan_adet"))
            .orderBy(F.desc("net_ciro")).collect())
csv_yaz("toplu_soru1_kategori.csv", ["kategori", "urun_sayisi", "satilan_adet", "iade_adet", "iade_orani",
                                     "net_ciro", "brut_kar"],
        [[r.kategori, r.urun_sayisi, r.satilan_adet, r.iade_adet, round(r.iade_orani, 5), round(r.net_ciro, 2),
          round(r.brut_kar, 2)] for r in kategori])
csv_yaz("toplu_soru2_magaza.csv", ["magaza_id", "sehir", "metrekare", "ciro", "satis_olayi", "m2_basina_ciro"],
        [[r.magaza_id, r.sehir, r.metrekare, round(r.ciro, 2), r.satis_olayi, round(r.m2_basina_ciro, 2)]
         for r in magaza_sorgu.collect()])
csv_yaz("toplu_soru2_gun_saat.csv", ["gun_no", "gun", "saat_tr", "satis_olayi", "ciro"],
        [[r.gun_no, r.gun, r.saat, r.satis_olayi, round(r.ciro, 2)] for r in saat_sorgu.collect()])
# Hafta içi günlerine göre günlük ortalama (her gün kaç kez görüldüğüne bölünür: 14 gün = her gün 2 kez)
gunluk = (tablo.filter(F.col("tur") == "satis").withColumn("gun_no", F.dayofweek(tr))
          .withColumn("gun", F.date_format(tr, "E")).withColumn("tr_tarih", F.to_date(tr))
          .groupBy("gun_no", "gun").agg(F.count("*").alias("satis_olayi"),
                                        F.countDistinct("tr_tarih").alias("gun_adedi"))
          .withColumn("gunluk_ortalama", F.col("satis_olayi") / F.col("gun_adedi")).orderBy("gun_no").collect())
csv_yaz("toplu_soru2_gun.csv", ["gun_no", "gun", "satis_olayi", "gun_adedi", "gunluk_ortalama"],
        [[r.gun_no, r.gun, r.satis_olayi, r.gun_adedi, round(r.gunluk_ortalama, 1)] for r in gunluk])
print("En çok satan 10 ürün:")
for r in s1[:10]:
    print(f"  urun {r.urun_id:>3} {r.kategori:<10} {r.marka}  satılan={r.satilan_adet:,}  iade oranı={r.iade_orani:.3%}")

# ── 7. Ölçülü performans kararı: join stratejisi (broadcast ↔ sort-merge) ───
# urunler.csv 500 satır (~20 KB) → Spark onu her yürütücüye yayınlayabilir (broadcast hash join, olay
# tablosu için shuffle YOK). Alternatif: sort-merge join (iki taraf da join anahtarına göre shuffle + sort).


def say_exchange(df):
    """Fiziksel plandaki shuffle (Exchange) düğümü sayısı; BroadcastExchange ayrı sayılmaz."""
    import re
    p = plan_metni(df)
    return len(re.findall(r"^\(\d+\) Exchange\b", p, flags=re.M)), p


def olc(etiket, esik):
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", esik)
    spark.catalog.clearCache()
    sorgu = (tablo.filter(F.col("tur").isin("satis", "iade")).join(urunler, "urun_id")
             .groupBy("kategori", "marka", "urun_id")
             .agg(F.sum("adet").alias("adet")))
    exch, plan = say_exchange(sorgu)
    sorgu.collect()                                    # ısınma (dosya listesi, JIT)
    sureler = []
    for _ in range(a.tekrar):
        t = time.time()
        sorgu.collect()
        sureler.append(time.time() - t)
    ort = sum(sureler) / len(sureler)
    print(f"{etiket:<12} exchange={exch}  süreler={[round(s, 2) for s in sureler]}  ortalama={ort:.2f} s")
    return ort, sureler, exch, plan


ort_b, s_b, ex_b, _ = olc("broadcast", "10485760")
ort_m, s_m, ex_m, plan_m = olc("sort-merge", "-1")
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "10485760")
(KANIT / "explain-2.txt").write_text(
    "# Join stratejisi ölçümündeki sorgu — sort-merge join (spark.sql.autoBroadcastJoinThreshold = -1)\n\n" + plan_m,
    encoding="utf-8")
print(f"→ kanit/explain-2.txt · broadcast {ort_b:.2f} s ↔ sort-merge {ort_m:.2f} s")
olcumler += [
    olcum("Z5-soru1-sure", "Z5", "soru 1 sorgu suresi (ilk calistirma, collect)", round(sure_s1, 2), "s", 1, "", KAYNAK),
    olcum("Z5-join-broadcast-ort", "Z5", "join sorgusu ortalama sure - broadcast hash join", round(ort_b, 3), "s",
          a.tekrar, "1 isinma + tekrar; sureler=" + "|".join(f"{s:.3f}" for s in s_b), KAYNAK),
    olcum("Z5-join-sortmerge-ort", "Z5", "join sorgusu ortalama sure - sort-merge join", round(ort_m, 3), "s",
          a.tekrar, "autoBroadcastJoinThreshold=-1; sureler=" + "|".join(f"{s:.3f}" for s in s_m), KAYNAK),
    olcum("Z5-join-broadcast-exchange", "Z5", "fiziksel plandaki shuffle Exchange sayisi - broadcast", ex_b, "adet", 1,
          "explain formatted", "kanit/toplu_is.txt"),
    olcum("Z5-join-sortmerge-exchange", "Z5", "fiziksel plandaki shuffle Exchange sayisi - sort-merge", ex_m, "adet", 1,
          "explain formatted", "kanit/explain-2.txt"),
    olcum("Z7-delta-v0-satir", "Z7", "Delta surum 0 satir (son gun haric)", v0, "satir", 1, "versionAsOf=0", KAYNAK),
    olcum("Z7-delta-son-satir", "Z7", "Delta son surum satir (+ son gun)", son, "satir", 1, "", KAYNAK),
]
kaydet(olcumler)

if a.ui_bekle:
    print(f"Spark UI http://localhost:4040 adresinde {a.ui_bekle} s açık kalacak (ekran görüntüsü: kanit/spark-ui-1.png)")
    time.sleep(a.ui_bekle)
spark.stop()
