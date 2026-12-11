# -*- coding: utf-8 -*-
"""Z8/Z11 akış deneyi ölçümü — bir zaman aralığında Kafka'ya gelen olaylar ile akışın verdiği kararları karşılaştırır.

  docker compose exec spark spark-submit analiz/z8_akis_olcum.py --etiket E1-kart \\
      --bas 2026-12-11T14:10:00Z --bit 2026-12-11T14:16:00Z [--gonderilen 72000]

Tanımlar (raporda aynen kullanılır):
  ham mesaj          : satislar konusunda Kafka zaman damgası [bas, bit) aralığındaki mesajlar
  benzersiz olay     : farklı olay_id sayısı (üreticinin kasıtlı tekrarı aynı olay_id'yi taşır)
  geçersiz           : satis_akis.py filtresine takılan olay (eksik magaza/urun/adet/tur/siparis_id, …)
  sayıma girmeyen    : GEÇERLİ benzersiz olay olduğu hâlde satis_kararlari_v2 konusunda kararı olmayan olay
                       (watermark'tan geç kaldığı için dropDuplicatesWithinWatermark tarafından atılan)
  kayıp oranı        : sayıma girmeyen / geçerli benzersiz olay   (kart sınırı: %1)
  karar tekrarı      : aynı olay_id için birden fazla karar mesajı (yeniden başlatma/yeniden deneme etkisi)
  uyarı gecikmesi    : stok_uyarilari.uyari_gecikmesi_ms (Kafka kayıt zamanı → uyarının hazırlanması)
"""
import argparse
import csv
import json
import sys
import urllib.request
from pathlib import Path

from pyspark.sql import SparkSession, functions as F, types as T

sys.path.insert(0, "/kit/analiz")
from olcum_kayit import kaydet, olcum  # noqa: E402

ap = argparse.ArgumentParser()
ap.add_argument("--etiket", required=True)
ap.add_argument("--bas", required=True, help="UTC ISO, ör. 2026-12-11T14:10:00Z")
ap.add_argument("--bit", required=True)
ap.add_argument("--gonderilen", type=int, default=None, help="üreticinin yazdığı 'toplam N olay' (tekrarsız)")
ap.add_argument("--not", dest="not_", default="")
a = ap.parse_args()

ES = "http://elasticsearch:9200"
KAFKA = "kafka:29092"
CIKTI = Path("/kit/kanit/akis_deneyleri.csv")
KAYNAK = f"analiz/z8_akis_olcum.py --etiket {a.etiket} → kanit/akis_deneyleri.csv"

spark = SparkSession.builder.appName(f"z8-olcum-{a.etiket}").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
spark.conf.set("spark.sql.session.timeZone", "UTC")
bas = F.to_timestamp(F.lit(a.bas.replace("Z", "")))
bit = F.to_timestamp(F.lit(a.bit.replace("Z", "")))

SEMA = T.StructType([T.StructField(c, t) for c, t in [
    ("olay_id", T.StringType()), ("olay_zamani", T.StringType()), ("siparis_id", T.StringType()),
    ("magaza_id", T.IntegerType()), ("urun_id", T.IntegerType()), ("adet", T.IntegerType()),
    ("birim_fiyat", T.DoubleType()), ("tur", T.StringType())]])


def kafka_oku(konu):
    return (spark.read.format("kafka").option("kafka.bootstrap.servers", KAFKA).option("subscribe", konu)
            .option("startingOffsets", "earliest").option("endingOffsets", "latest").load())


ham = (kafka_oku("satislar").filter((F.col("timestamp") >= bas) & (F.col("timestamp") < bit))
       .select(F.from_json(F.col("value").cast("string"), SEMA).alias("o"), F.col("timestamp").alias("kafka_zamani"))
       .select("o.*", "kafka_zamani").withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
       .withColumn("gecikme_s", F.col("kafka_zamani").cast("double") - F.col("olay_zamani").cast("double"))
       .cache())
gecerli_kosul = (F.col("olay_id").isNotNull() & (F.length(F.trim("olay_id")) > 0) & F.col("olay_zamani").isNotNull()
                 & F.col("siparis_id").isNotNull() & F.col("magaza_id").isNotNull() & F.col("urun_id").isNotNull()
                 & F.col("adet").isNotNull() & (F.col("adet") >= 0) & F.col("tur").isin("satis", "iade", "stok_girisi"))
ham_mesaj = ham.count()
benzersiz = ham.select("olay_id").distinct().count()
tekil = ham.dropDuplicates(["olay_id"])
gecerli = tekil.filter(gecerli_kosul).cache()
gecerli_n = gecerli.count()
gecersiz_n = benzersiz - gecerli_n
gec_30s = gecerli.filter("gecikme_s > 30").count()
gec_11dk = gecerli.filter("gecikme_s > 660").count()
en_gec = gecerli.agg(F.max("gecikme_s")).first()[0] or 0.0

karar = (kafka_oku("satis_kararlari_v2")
         .select(F.get_json_object(F.col("value").cast("string"), "$.olay_id").alias("olay_id")))
karar_sayim = karar.groupBy("olay_id").count()
eslesen = gecerli.select("olay_id").join(karar_sayim, "olay_id", "left")
ozet = eslesen.agg(F.sum(F.when(F.col("count").isNull(), 1).otherwise(0)).alias("kararsiz"),
                   F.sum(F.when(F.col("count") > 1, 1).otherwise(0)).alias("tekrarli"),
                   F.sum(F.coalesce(F.col("count"), F.lit(0))).alias("karar_mesaji")).first()
kararsiz = int(ozet.kararsiz or 0)
kararsiz_gecikme = (gecerli.join(eslesen.filter(F.col("count").isNull()).select("olay_id"), "olay_id")
                    .agg(F.min("gecikme_s").alias("mn"), F.expr("percentile(gecikme_s, 0.5)").alias("md"),
                         F.max("gecikme_s").alias("mx")).first())
kayip_orani = kararsiz / gecerli_n if gecerli_n else 0.0


def es(yol, govde):
    r = urllib.request.Request(ES + yol, data=json.dumps(govde).encode(), method="POST",
                               headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(r, timeout=60) as yanit:
        return json.loads(yanit.read())


aralik = {"range": {"kafka_zamani": {"gte": a.bas, "lt": a.bit}}}
uy = es("/stok_uyarilari/_search", {"size": 0, "query": aralik, "aggs": {
    "p": {"percentiles": {"field": "uyari_gecikmesi_ms", "percents": [50, 95, 99]}},
    "mx": {"max": {"field": "uyari_gecikmesi_ms"}}, "ort": {"avg": {"field": "uyari_gecikmesi_ms"}}}})
uyari_n = uy["hits"]["total"]["value"]
pv = uy["aggregations"]["p"]["values"] if uyari_n else {}
p50, p95, p99 = (pv.get("50.0"), pv.get("95.0"), pv.get("99.0"))
uyari_max = uy["aggregations"]["mx"]["value"] if uyari_n else None
red = es("/satis_reddedilen/_count", {"query": {"range": {"olay_zamani": {"gte": a.bas, "lt": a.bit}}}})["count"]


def r(x, n=1):
    return "" if x is None else round(float(x), n)


satir = {
    "etiket": a.etiket, "bas_utc": a.bas, "bit_utc": a.bit, "sure_dk": "",
    "uretici_gonderilen_tekrarsiz": a.gonderilen if a.gonderilen is not None else "",
    "ham_mesaj": ham_mesaj, "benzersiz_olay": benzersiz, "kasitli_tekrar_mesaji": ham_mesaj - benzersiz,
    "gecersiz_olay": gecersiz_n, "gecerli_olay": gecerli_n,
    "gec_gelen_gt30s": gec_30s, "gec_gelen_gt11dk": gec_11dk, "en_buyuk_gecikme_s": r(en_gec),
    "sayima_girmeyen": kararsiz, "kayip_orani_yuzde": round(100 * kayip_orani, 4),
    "sayima_girmeyen_gecikme_min_s": r(kararsiz_gecikme.mn), "sayima_girmeyen_gecikme_medyan_s": r(kararsiz_gecikme.md),
    "karar_mesaji": int(ozet.karar_mesaji or 0), "birden_fazla_karari_olan_olay": int(ozet.tekrarli or 0),
    "uyari_sayisi": uyari_n, "uyari_gecikme_p50_ms": r(p50, 0), "uyari_gecikme_p95_ms": r(p95, 0),
    "uyari_gecikme_p99_ms": r(p99, 0), "uyari_gecikme_max_ms": r(uyari_max, 0),
    "reddedilen_satis": red, "not": a.not_,
}
from datetime import datetime  # noqa: E402
satir["sure_dk"] = round((datetime.fromisoformat(a.bit.replace("Z", "+00:00"))
                          - datetime.fromisoformat(a.bas.replace("Z", "+00:00"))).total_seconds() / 60, 1)
for k, v in satir.items():
    print(f"  {k:<34} {v}")

eski = []
if CIKTI.exists():
    with CIKTI.open(newline="", encoding="utf-8") as f:
        eski = [s for s in csv.DictReader(f) if s["etiket"] != a.etiket]
with CIKTI.open("w", newline="", encoding="utf-8") as f:
    w = csv.DictWriter(f, fieldnames=list(satir))
    w.writeheader()
    w.writerows(eski + [satir])
print(f"→ {CIKTI}")
e = a.etiket
kaydet([
    olcum(f"Z8-{e}-kayip", "Z8", f"{e}: sayima girmeyen olay orani (watermark)", satir["kayip_orani_yuzde"], "%", 1,
          f"{kararsiz}/{gecerli_n} gecerli benzersiz olay", KAYNAK),
    olcum(f"Z8-{e}-uyari-p99", "Z8", f"{e}: uyari gecikmesi p99", satir["uyari_gecikme_p99_ms"], "ms", uyari_n,
          f"stok_uyarilari, p50={satir['uyari_gecikme_p50_ms']} p95={satir['uyari_gecikme_p95_ms']} "
          f"max={satir['uyari_gecikme_max_ms']}", KAYNAK),
    olcum(f"Z8-{e}-karar-tekrari", "Z8", f"{e}: birden fazla karari olan olay", satir["birden_fazla_karari_olan_olay"],
          "olay", 1, "satis_kararlari_v2 olay_id sayimi", KAYNAK),
])
spark.stop()
