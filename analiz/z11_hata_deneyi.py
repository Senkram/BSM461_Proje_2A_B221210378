import csv
import json
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession, functions as F, types as T


KAFKA = "kafka:29092"
ES = "http://elasticsearch:9200"
MAGAZA_ID = 991
URUN_ID = 991
ILK_STOK = 20
KARAR_KONU = "satis_kararlari_v2"
# Deney indeksleri her çalıştırmada run_id ile ayrılır (önceki denemelerin belgeleri sayıma karışmasın).
ON_EK = "z11_"


def _ensure_topic(spark, topic):
    properties = spark._jvm.java.util.Properties()
    properties.put("bootstrap.servers", KAFKA)
    admin = spark._jvm.org.apache.kafka.clients.admin.AdminClient.create(properties)
    try:
        names = admin.listTopics().names().get()
        if names.contains(topic):
            raise RuntimeError(f"Z11 topic already exists: {topic}")
        topics = spark._jvm.java.util.ArrayList()
        topics.add(spark._jvm.org.apache.kafka.clients.admin.NewTopic(topic, 1, 1))
        admin.createTopics(topics).all().get()
    finally:
        admin.close()


def _publish_event(spark, topic, event):
    row = [(
        f"{MAGAZA_ID}:{URUN_ID}".encode("utf-8"),
        json.dumps(event, separators=(",", ":")).encode("utf-8"),
    )]
    (
        spark.createDataFrame(row, ["key", "value"])
        .select(
            F.col("key").cast("binary").alias("key"),
            F.col("value").cast("binary").alias("value"),
        )
        .write.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA)
        .option("topic", topic)
        .save()
    )


def _properties(spark):
    app = sys.modules["satis_akis"]
    app._ensure_index(ON_EK + "stok_guncel", {
        "magaza_id": {"type": "integer"},
        "urun_id": {"type": "integer"},
        "magaza_metrekare": {"type": "integer"},
        "urun_zincir_toplam_baslangic_stok": {"type": "integer"},
        "baslangic_stok": {"type": "integer"},
        "mevcut_stok": {"type": "integer"},
        "kritik_esik": {"type": "double"},
        "kritik": {"type": "boolean"},
        "son_olay_zamani": {"type": "date"},
        "guncelleme_zamani": {"type": "date"},
        "son_kafka_partition": {"type": "integer"},
        "son_kafka_offset": {"type": "long"},
    })
    app._ensure_index(ON_EK + "stok_uyarilari", {
        "magaza_id": {"type": "integer"},
        "urun_id": {"type": "integer"},
        "mevcut_stok": {"type": "integer"},
        "kritik_esik": {"type": "double"},
        "olay_zamani": {"type": "date"},
        "kafka_zamani": {"type": "date"},
        "algilama_zamani": {"type": "date"},
        "uyari_gecikmesi_ms": {"type": "long"},
        "olay_gecikmesi_ms": {"type": "long"},
        "batch_id": {"type": "long"},
    })
    app._ensure_index(ON_EK + "satis_reddedilen", {
        "olay_id": {"type": "keyword"},
        "siparis_id": {"type": "keyword"},
        "magaza_id": {"type": "integer"},
        "urun_id": {"type": "integer"},
        "istenen_adet": {"type": "integer"},
        "mevcut_stok": {"type": "integer"},
        "olay_zamani": {"type": "date"},
        "kafka_partition": {"type": "integer"},
        "kafka_offset": {"type": "long"},
    })


def _create_events(spark, topic, run_id):
    now = datetime.now(timezone.utc).isoformat()
    events = [
        {
            "olay_id": f"z11-{run_id}-accepted",
            "olay_zamani": now,
            "siparis_id": f"z11-{run_id}-order-1",
            "magaza_id": MAGAZA_ID,
            "urun_id": URUN_ID,
            "adet": 11,
            "birim_fiyat": 10.0,
            "tur": "satis",
        },
        {
            "olay_id": f"z11-{run_id}-rejected",
            "olay_zamani": now,
            "siparis_id": f"z11-{run_id}-order-2",
            "magaza_id": MAGAZA_ID,
            "urun_id": URUN_ID,
            "adet": 20,
            "birim_fiyat": 10.0,
            "tur": "satis",
        },
    ]
    for event in events:
        _publish_event(spark, topic, event)
    return events


def _read_decisions(spark, topic):
    records = (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .load()
        .select(F.col("value").cast("string").alias("value"))
        .collect()
    )
    return [json.loads(row.value) for row in records]


def run():
    sys.path.insert(0, "/kit/is")
    import satis_akis as app

    global ON_EK
    run_id = uuid.uuid4().hex[:10]
    ON_EK = f"z11_{run_id}_"
    input_topic = f"z11_hata_{run_id}_olaylar"
    decision_topic = f"z11_hata_{run_id}_kararlar"
    checkpoint = f"s3a://islenmis/_checkpoint/z11/hata_deneyi/{run_id}/stok"
    spark = app.SparkSession.builder.appName(f"z11-hata-deneyi-{run_id}").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    checkpoint_path = spark._jvm.org.apache.hadoop.fs.Path

    try:
        fs = spark._jvm.org.apache.hadoop.fs.FileSystem.get(
            spark._jvm.java.net.URI(checkpoint),
            spark._jsc.hadoopConfiguration(),
        )
        if fs.exists(checkpoint_path(checkpoint)):
            raise RuntimeError(f"Z11 checkpoint already exists: {checkpoint}")

        app.ES_ADRES = ES
        _ensure_topic(spark, input_topic)
        _ensure_topic(spark, decision_topic)
        _properties(spark)

        initial = {
            "magaza_id": MAGAZA_ID,
            "urun_id": URUN_ID,
            "magaza_metrekare": 100,
            "urun_zincir_toplam_baslangic_stok": 1000,
            "baslangic_stok": ILK_STOK,
            "mevcut_stok": ILK_STOK,
            "kritik_esik": 10.0,
            "kritik": False,
            "son_olay_zamani": None,
            "guncelleme_zamani": app._isoformat(datetime.now(timezone.utc)),
            "son_kafka_partition": None,
            "son_kafka_offset": -1,
        }
        app._bulk(
            ON_EK + "stok_guncel",
            [(f"{MAGAZA_ID}:{URUN_ID}", initial)],
        )
        app._es_json("POST", f"/{ON_EK}stok_guncel/_refresh")
        events = _create_events(spark, input_topic, run_id)

        raw_mget = app._mget
        raw_bulk = app._bulk
        raw_write_decisions = app._write_decisions
        injected = {"done": False}
        decision_batches = []

        def prefixed(index):
            if index not in ("stok_guncel", "stok_uyarilari", "satis_reddedilen"):
                raise RuntimeError(f"Unexpected Z11 index access: {index}")
            return f"{ON_EK}{index}"

        def isolated_mget(index, ids):
            return raw_mget(prefixed(index), ids)

        def isolated_bulk(index, records, operation="update", ignore_conflicts=False):
            if index == "satis_reddedilen" and not injected["done"]:
                injected["done"] = True
                raise RuntimeError(
                    "Z11 injected failure after decision-topic write"
                )
            return raw_bulk(
                prefixed(index),
                records,
                operation=operation,
                ignore_conflicts=ignore_conflicts,
            )

        def isolated_write_decisions(session, decisions):
            app.KARAR_KONU = decision_topic
            raw_write_decisions(session, decisions)
            decision_batches.append(len(decisions))

        app._mget = isolated_mget
        app._bulk = isolated_bulk
        app._write_decisions = isolated_write_decisions

        schema = T.StructType([
            T.StructField("olay_id", T.StringType()),
            T.StructField("olay_zamani", T.StringType()),
            T.StructField("siparis_id", T.StringType()),
            T.StructField("magaza_id", T.IntegerType()),
            T.StructField("urun_id", T.IntegerType()),
            T.StructField("adet", T.IntegerType()),
            T.StructField("birim_fiyat", T.DoubleType()),
            T.StructField("tur", T.StringType()),
        ])
        source = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA)
            .option("subscribe", input_topic)
            .option("startingOffsets", "earliest")
            .load()
        )
        parsed = (
            source.select(
                F.from_json(F.col("value").cast("string"), schema).alias("o"),
                F.col("timestamp").alias("kafka_zamani"),
                F.col("partition").alias("kafka_partition"),
                F.col("offset").alias("kafka_offset"),
            )
            .select("o.*", "kafka_zamani", "kafka_partition", "kafka_offset")
            .withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
            .withWatermark("olay_zamani", app.KONTROL_SURESI)
            .dropDuplicatesWithinWatermark(["olay_id"])
        )

        def start_query(inject_failure):
            def write_batch(batch, batch_id):
                app._write_stock_batch(batch, batch_id, spark, "es", {})

            if not inject_failure:
                # The injected error is one-shot and is disabled by the first attempt.
                pass

            return (
                parsed.writeStream
                .queryName(f"z11-hata-{run_id}")
                .outputMode("append")
                .foreachBatch(write_batch)
                .trigger(processingTime="2 seconds")
                .option("checkpointLocation", checkpoint)
                .start()
            )

        try:
            first_query = start_query(True)
            first_query.awaitTermination(120)
            raise RuntimeError("Expected the first Z11 attempt to fail")
        except Exception as error:
            if not injected["done"] or "Z11 injected failure" not in str(error):
                raise
        finally:
            if "first_query" in locals() and first_query.isActive:
                first_query.stop()

        first_attempt_decisions = sum(decision_batches)
        if first_attempt_decisions != 2:
            raise RuntimeError(
                f"Expected 2 decisions before injected failure, got "
                f"{first_attempt_decisions}"
            )

        second_query = start_query(False)
        deadline = time.monotonic() + 120
        final_stock = None
        while time.monotonic() < deadline:
            final_stock = app._mget(
                "stok_guncel", [f"{MAGAZA_ID}:{URUN_ID}"]
            ).get(f"{MAGAZA_ID}:{URUN_ID}")
            # lastProgress, veri gelmeyen tetiklemelerde numInputRows=0 ile güncellenir; bu yüzden
            # yeniden denemenin 2 satırı işlediği ilerleme kaydı recentProgress içinde aranır.
            processed = sum(
                int(p["numInputRows"]) for p in second_query.recentProgress
            )
            if (
                final_stock
                and int(final_stock["son_kafka_offset"]) >= 1
                and processed >= 2
            ):
                break
            time.sleep(2)
        else:
            second_query.stop()
            raise TimeoutError("Z11 retry did not finish within 120 seconds")
        second_query.stop()

        decisions = _read_decisions(spark, decision_topic)
        counts = {}
        for decision in decisions:
            event_id = decision["olay_id"]
            counts[event_id] = counts.get(event_id, 0) + 1

        unique_decisions = {
            decision["olay_id"]: decision for decision in decisions
        }
        unique_revenue = sum(
            float(decision["ciro_tutari"])
            for decision in unique_decisions.values()
        )
        raw_revenue = sum(float(decision["ciro_tutari"]) for decision in decisions)
        app._es_json("POST", f"/{ON_EK}stok_guncel/_refresh")
        app._es_json("POST", f"/{ON_EK}stok_uyarilari/_refresh")
        app._es_json("POST", f"/{ON_EK}satis_reddedilen/_refresh")
        alert_count = app._es_json("GET", f"/{ON_EK}stok_uyarilari/_count")["count"]
        rejected_count = app._es_json(
            "GET", f"/{ON_EK}satis_reddedilen/_count"
        )["count"]

        expected_ids = {event["olay_id"] for event in events}
        checks = (
            len(decisions) == 4
            and set(unique_decisions) == expected_ids
            and all(count == 2 for count in counts.values())
            and int(final_stock["mevcut_stok"]) == 9
            and alert_count == 1
            and rejected_count == 1
            and unique_revenue == 110.0
            and raw_revenue == 220.0
        )
        if not checks:
            raise AssertionError(
                "Z11 recovery checks failed: "
                f"decisions={len(decisions)}, counts={counts}, "
                f"stock={final_stock}, alerts={alert_count}, "
                f"rejected={rejected_count}, "
                f"unique_revenue={unique_revenue}, raw_revenue={raw_revenue}"
            )

        evidence = {
            "olcum_zamani_utc": datetime.now(timezone.utc).isoformat(),
            "run_id": run_id,
            "hata_noktasi": "karar konusu yazildi; ilk ES yazimindan once",
            "ilk_deneme_karar_adedi": first_attempt_decisions,
            "yeniden_deneme_karar_adedi": sum(decision_batches) - first_attempt_decisions,
            "karar_konusu_mesaj": len(decisions),
            "benzersiz_olay": len(unique_decisions),
            "tekrarli_olay": sum(count > 1 for count in counts.values()),
            "son_stok": int(final_stock["mevcut_stok"]),
            "uyari_belgesi": alert_count,
            "reddedilen_satis_belgesi": rejected_count,
            "ham_karar_cirosu": f"{raw_revenue:.2f}",
            "olay_id_ile_dedup_cirosu": f"{unique_revenue:.2f}",
            "checkpoint": checkpoint,
            "girdi_konusu": input_topic,
            "karar_konusu": decision_topic,
            "es_indeksleri": (
                f"{ON_EK}stok_guncel|{ON_EK}stok_uyarilari|{ON_EK}satis_reddedilen"
            ),
            "sonuc": "PASS",
        }
        target = Path("/kit/kanit/z11_hata_deneyi.csv")
        with target.open("w", newline="", encoding="utf-8") as file:
            writer = csv.DictWriter(file, fieldnames=list(evidence))
            writer.writeheader()
            writer.writerow(evidence)
        print(json.dumps(evidence, ensure_ascii=False, indent=2))
        print(f"Kanıt: {target}")
    finally:
        for query in spark.streams.active:
            query.stop()
        spark.stop()


if __name__ == "__main__":
    run()
