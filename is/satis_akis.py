import argparse
import json
import os
import sys
import urllib.request
from datetime import datetime, timezone
from urllib.error import HTTPError

from pyspark.sql import SparkSession, functions as F, types as T

sys.path.insert(0, "/kit/araclar")
from stok import uygula_stok_olayi


KONU = "satislar"
KARAR_KONU = "satis_kararlari_v2"
ES_ADRES = os.environ.get("ES_ADRES", "http://elasticsearch:9200")
KONTROL_SURESI = "11 minutes"
PENCERE_SURESI = "1 hour"
TETIKLEME_SURESI = "10 seconds"


def _es_json(method, path, payload=None, accepted_status=()):
    body = None if payload is None else json.dumps(payload).encode("utf-8")
    request = urllib.request.Request(
        ES_ADRES + path,
        data=body,
        method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            raw = response.read()
    except HTTPError as error:
        if error.code in accepted_status:
            return None
        detail = error.read().decode("utf-8", errors="replace")
        raise RuntimeError(
            f"Elasticsearch {method} {path} failed with HTTP {error.code}: {detail}"
        ) from error
    return json.loads(raw) if raw else {}


def _ensure_index(index, properties):
    exists = _es_json("HEAD", f"/{index}", accepted_status=(404,))
    if exists is None:
        _es_json(
            "PUT",
            f"/{index}",
            {
                "settings": {"number_of_shards": 1, "number_of_replicas": 0},
                "mappings": {"properties": properties},
            },
        )


def _bulk(index, records, operation="update", ignore_conflicts=False):
    if not records:
        return
    lines = []
    for document_id, document in records:
        lines.append(json.dumps({operation: {"_index": index, "_id": document_id}}))
        if operation == "update":
            lines.append(json.dumps({"doc": document, "doc_as_upsert": True}))
        else:
            lines.append(json.dumps(document))
    payload = ("\n".join(lines) + "\n").encode("utf-8")
    request = urllib.request.Request(
        ES_ADRES + "/_bulk",
        data=payload,
        method="POST",
        headers={"Content-Type": "application/x-ndjson"},
    )
    try:
        with urllib.request.urlopen(request, timeout=60) as response:
            result = json.loads(response.read())
    except HTTPError as error:
        detail = error.read().decode("utf-8", errors="replace")
        raise RuntimeError(
            f"Elasticsearch bulk write to {index} failed with HTTP {error.code}: {detail}"
        ) from error

    failures = []
    for item in result.get("items", []):
        outcome = next(iter(item.values()))
        status = outcome.get("status", 500)
        if status >= 300 and not (ignore_conflicts and status == 409):
            failures.append(outcome)
    if failures:
        raise RuntimeError(f"Elasticsearch bulk write to {index} failed: {failures[:5]}")


def _mget(index, document_ids):
    found = {}
    for start in range(0, len(document_ids), 500):
        batch_ids = document_ids[start:start + 500]
        result = _es_json("POST", f"/{index}/_mget", {"ids": batch_ids})
        for document in result.get("docs", []):
            if document.get("found"):
                found[document["_id"]] = document["_source"]
    return found


def _isoformat(value):
    if value is None:
        return None
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _prepare_elasticsearch(opening_stock):
    _es_json("GET", "/")
    _ensure_index("stok_guncel", {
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
    _ensure_index("stok_uyarilari", {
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
    _ensure_index("satis_reddedilen", {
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
    ciro_alanlari = {
        "magaza_id": {"type": "integer"},
        "pencere_baslangic": {"type": "date"},
        "pencere_bitis": {"type": "date"},
        "net_ciro": {"type": "double"},
        "satis_adedi": {"type": "long"},
        "iade_adedi": {"type": "long"},
        "sonuc_durumu": {"type": "keyword"},
        "guncelleme_zamani": {"type": "date"},
    }
    _ensure_index("ciro_saatlik_gecici", ciro_alanlari)
    _ensure_index("ciro_saatlik_kesin", ciro_alanlari)

    now = _isoformat(datetime.now(timezone.utc))
    seed_records = []
    for row in opening_stock.toLocalIterator():
        opening = int(row.baslangic_stok)
        threshold = opening * 0.10
        seed_records.append((
            f"{row.magaza_id}:{row.urun_id}",
            {
                "magaza_id": int(row.magaza_id),
                "urun_id": int(row.urun_id),
                "magaza_metrekare": int(row.magaza_metrekare),
                "urun_zincir_toplam_baslangic_stok": int(
                    row.urun_zincir_toplam_baslangic_stok
                ),
                "baslangic_stok": opening,
                "mevcut_stok": opening,
                "kritik_esik": threshold,
                "kritik": opening <= threshold,
                "son_olay_zamani": None,
                "guncelleme_zamani": now,
            },
        ))

    for start in range(0, len(seed_records), 500):
        _bulk(
            "stok_guncel",
            seed_records[start:start + 500],
            operation="create",
            ignore_conflicts=True,
        )
    print(f"Elasticsearch baslangic stogu hazir: {len(seed_records)} magaza-urun")


def _ensure_kafka_topic(spark, topic):
    properties = spark._jvm.java.util.Properties()
    properties.put("bootstrap.servers", "kafka:29092")
    admin = spark._jvm.org.apache.kafka.clients.admin.AdminClient.create(properties)
    try:
        names = admin.listTopics().names().get()
        if not names.contains(topic):
            topics = spark._jvm.java.util.ArrayList()
            topics.add(
                spark._jvm.org.apache.kafka.clients.admin.NewTopic(topic, 3, 1)
            )
            admin.createTopics(topics).all().get()
    finally:
        admin.close()


def _empty_stock_doc(row):
    opening = int(row.baslangic_stok)
    return {
        "magaza_id": int(row.magaza_id),
        "urun_id": int(row.urun_id),
        "magaza_metrekare": int(row.magaza_metrekare),
        "urun_zincir_toplam_baslangic_stok": int(
            row.urun_zincir_toplam_baslangic_stok
        ),
        "baslangic_stok": opening,
        "mevcut_stok": opening,
        "kritik_esik": opening * 0.10,
        "kritik": opening <= opening * 0.10,
        "son_olay_zamani": None,
        "son_kafka_partition": None,
        "son_kafka_offset": -1,
    }


def _write_decisions(spark, decisions):
    if not decisions:
        return
    schema = T.StructType([
        T.StructField("key", T.StringType(), False),
        T.StructField("value", T.StringType(), False),
    ])
    rows = [
        (
            f"{decision['magaza_id']}:{decision['urun_id']}",
            json.dumps(decision, ensure_ascii=False),
        )
        for decision in decisions
    ]
    (
        spark.createDataFrame(rows, schema)
        .write.format("kafka")
        .option("kafka.bootstrap.servers", "kafka:29092")
        .option("topic", KARAR_KONU)
        .save()
    )


def _write_stock_batch(batch_df, batch_id, spark, cikti, console_state):
    rows = sorted(
        (row.asDict(recursive=True) for row in batch_df.toLocalIterator()),
        key=lambda row: (int(row["kafka_partition"]), int(row["kafka_offset"])),
    )
    if not rows:
        return

    document_ids = sorted({
        f"{int(row['magaza_id'])}:{int(row['urun_id'])}"
        for row in rows
    })
    if cikti == "es":
        old_documents = _mget("stok_guncel", document_ids)
    else:
        old_documents = {
            document_id: console_state.get(document_id)
            for document_id in document_ids
            if document_id in console_state
        }

    working = {}
    initially_critical = {}
    decisions = []
    rejected = []
    changed = set()
    alert_triggers = {}
    now = _isoformat(datetime.now(timezone.utc))

    for row in rows:
        document_id = f"{int(row['magaza_id'])}:{int(row['urun_id'])}"
        document = working.get(document_id)
        if document is None:
            previous = old_documents.get(document_id)
            document = dict(previous) if previous else _empty_stock_doc(row)
            working[document_id] = document
            initially_critical[document_id] = bool(document["kritik"])

        partition = int(row["kafka_partition"])
        offset = int(row["kafka_offset"])
        previous_partition = document.get("son_kafka_partition")
        last_offset = int(document.get("son_kafka_offset", -1))
        if previous_partition is not None and int(previous_partition) != partition:
            raise RuntimeError(
                f"Kafka partition changed for {document_id}; "
                "rebuild the stock projection before continuing"
            )
        if offset <= last_offset:
            continue

        current = int(document["mevcut_stok"])
        was_critical = bool(document["kritik"])
        quantity = int(row["adet"])
        next_stock, accepted = uygula_stok_olayi(
            current, row["tur"], quantity
        )
        document["mevcut_stok"] = next_stock
        document["kritik"] = next_stock <= float(document["kritik_esik"])
        if not was_critical and document["kritik"]:
            alert_triggers[document_id] = (
                row["kafka_zamani"],
                row["olay_zamani"],
            )
        document["son_olay_zamani"] = _isoformat(row["olay_zamani"])
        document["son_kafka_partition"] = partition
        document["son_kafka_offset"] = offset
        changed.add(document_id)

        if row["tur"] == "satis":
            net_revenue = quantity * float(row["birim_fiyat"] or 0) if accepted else 0.0
        elif row["tur"] == "iade":
            net_revenue = -quantity * float(row["birim_fiyat"] or 0)
        else:
            net_revenue = 0.0

        decision = {
            "olay_id": row["olay_id"],
            "siparis_id": row["siparis_id"],
            "olay_zamani": _isoformat(row["olay_zamani"]),
            "magaza_id": int(row["magaza_id"]),
            "urun_id": int(row["urun_id"]),
            "adet": quantity,
            "birim_fiyat": float(row["birim_fiyat"] or 0),
            "tur": row["tur"],
            "karar": "kabul" if accepted else "reddedildi",
            "stok_once": current,
            "stok_sonra": next_stock,
            "ciro_tutari": net_revenue,
            "kafka_partition": partition,
            "kafka_offset": offset,
        }
        decisions.append(decision)
        if row["tur"] == "satis" and not accepted:
            rejected.append((row["olay_id"], {
                "olay_id": row["olay_id"],
                "siparis_id": row["siparis_id"],
                "magaza_id": int(row["magaza_id"]),
                "urun_id": int(row["urun_id"]),
                "istenen_adet": quantity,
                "mevcut_stok": current,
                "olay_zamani": _isoformat(row["olay_zamani"]),
                "kafka_partition": partition,
                "kafka_offset": offset,
            }))

    _write_decisions(spark, decisions)

    alerts = []
    stock_updates = []
    alert_time = datetime.now(timezone.utc)
    alert_time_iso = _isoformat(alert_time)
    for document_id in changed:
        document = working[document_id]
        document["guncelleme_zamani"] = now
        if (
            not initially_critical[document_id]
            and document["kritik"]
        ):
            kafka_time, event_time = alert_triggers[document_id]
            if kafka_time is None:
                raise RuntimeError(
                    f"Kafka timestamp missing for stock alert {document_id}"
                )
            if kafka_time.tzinfo is None:
                kafka_time = kafka_time.replace(tzinfo=timezone.utc)
            if event_time.tzinfo is None:
                event_time = event_time.replace(tzinfo=timezone.utc)
            alerts.append((f"{batch_id}:{document_id}", {
                "magaza_id": document["magaza_id"],
                "urun_id": document["urun_id"],
                "mevcut_stok": document["mevcut_stok"],
                "kritik_esik": document["kritik_esik"],
                "olay_zamani": document["son_olay_zamani"],
                "kafka_zamani": _isoformat(kafka_time),
                "algilama_zamani": alert_time_iso,
                "uyari_gecikmesi_ms": round(
                    (alert_time - kafka_time).total_seconds() * 1000
                ),
                "olay_gecikmesi_ms": round(
                    (kafka_time - event_time).total_seconds() * 1000
                ),
                "batch_id": int(batch_id),
            }))
        stock_updates.append((document_id, document))
        if cikti == "konsol":
            console_state[document_id] = document

    if cikti == "es":
        for start in range(0, len(rejected), 500):
            _bulk(
                "satis_reddedilen",
                rejected[start:start + 500],
                operation="create",
                ignore_conflicts=True,
            )
        for start in range(0, len(alerts), 500):
            _bulk(
                "stok_uyarilari",
                alerts[start:start + 500],
                operation="create",
                ignore_conflicts=True,
            )
        for start in range(0, len(stock_updates), 500):
            _bulk("stok_guncel", stock_updates[start:start + 500])
    else:
        for document_id, document in stock_updates:
            print(
                f"Stok {document_id}: {document['mevcut_stok']} "
                f"(kritik={document['kritik']})"
            )
        for decision in decisions:
            if decision["karar"] == "reddedildi":
                print(
                    f"SATIS REDDEDILDI olay_id={decision['olay_id']} "
                    f"stok={decision['stok_once']} istenen={decision['adet']}"
                )


def _write_revenue_batch(index, final):
    def write(batch_df, _batch_id):
        now = _isoformat(datetime.now(timezone.utc))
        records = []
        for row in batch_df.toLocalIterator():
            window_start = row.pencere.start
            window_end = row.pencere.end
            document_id = f"{int(row.magaza_id)}:{_isoformat(window_start)}"
            records.append((document_id, {
                "magaza_id": int(row.magaza_id),
                "pencere_baslangic": _isoformat(window_start),
                "pencere_bitis": _isoformat(window_end),
                "net_ciro": float(row.net_ciro or 0.0),
                "satis_adedi": int(row.satis_adedi or 0),
                "iade_adedi": int(row.iade_adedi or 0),
                "sonuc_durumu": "kesin" if final else "gecici",
                "guncelleme_zamani": now,
            }))
        for start in range(0, len(records), 500):
            _bulk(index, records[start:start + 500])

    return write


def _console_sink(query, name, output_mode):
    return (
        query.writeStream
        .queryName(name)
        .outputMode(output_mode)
        .format("console")
        .option("truncate", False)
        .option("numRows", 30)
        .trigger(processingTime=TETIKLEME_SURESI)
        .start()
    )


def run(cikti):
    spark = SparkSession.builder.appName("satis-akis-hatti").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.session.timeZone", "UTC")

    event_schema = T.StructType([
        T.StructField("olay_id", T.StringType()),
        T.StructField("olay_zamani", T.StringType()),
        T.StructField("siparis_id", T.StringType()),
        T.StructField("magaza_id", T.IntegerType()),
        T.StructField("urun_id", T.IntegerType()),
        T.StructField("adet", T.IntegerType()),
        T.StructField("birim_fiyat", T.DoubleType()),
        T.StructField("tur", T.StringType()),
    ])
    kafka = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", "kafka:29092")
        .option("subscribe", KONU)
        .option("startingOffsets", "latest")
        .load()
    )

    raw = kafka.select(
        F.col("value").cast("string").alias("payload"),
        F.col("timestamp").alias("kafka_zamani"),
        "topic",
        "partition",
        "offset",
    )
    archive = (
        raw.writeStream
        .queryName("satis-kafka-ham-arsiv")
        .format("delta")
        .outputMode("append")
        .option("path", "s3a://tablolar/akis/satis/kafka_ham")
        .option("checkpointLocation", "s3a://islenmis/_checkpoint/akis/satis/kafka_ham")
        .trigger(processingTime=TETIKLEME_SURESI)
        .start()
    )

    parsed = (
        kafka.select(
            F.from_json(F.col("value").cast("string"), event_schema).alias("o"),
            F.col("timestamp").alias("kafka_zamani"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
        )
        .select("o.*", "kafka_zamani", "kafka_partition", "kafka_offset")
        .withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
        .filter(
            F.col("olay_id").isNotNull()
            & (F.length(F.trim("olay_id")) > 0)
            & F.col("olay_zamani").isNotNull()
            & F.col("siparis_id").isNotNull()
            & F.col("magaza_id").isNotNull()
            & F.col("urun_id").isNotNull()
            & F.col("adet").isNotNull()
            & (F.col("adet") >= 0)
            & F.col("tur").isin("satis", "iade", "stok_girisi")
        )
        .withWatermark("olay_zamani", KONTROL_SURESI)
        .dropDuplicatesWithinWatermark(["olay_id"])
    )

    opening_schema = T.StructType([
        T.StructField("magaza_id", T.IntegerType(), False),
        T.StructField("urun_id", T.IntegerType(), False),
        T.StructField("baslangic_stok", T.IntegerType(), False),
        T.StructField("magaza_metrekare", T.IntegerType(), False),
        T.StructField("urun_zincir_toplam_baslangic_stok", T.IntegerType(), False),
    ])
    opening_stock = (
        spark.read
        .schema(opening_schema)
        .option("header", True)
        .csv("/kit/kanit/stok_baslangic_magaza.csv")
    )
    _ensure_kafka_topic(spark, KARAR_KONU)
    if cikti == "es":
        _prepare_elasticsearch(opening_stock)
    console_state = {}
    if cikti == "konsol":
        console_state = {
            f"{row.magaza_id}:{row.urun_id}": _empty_stock_doc(row)
            for row in opening_stock.toLocalIterator()
        }

    decision_schema = T.StructType([
        T.StructField("olay_id", T.StringType()),
        T.StructField("karar", T.StringType()),
        T.StructField("olay_zamani", T.StringType()),
        T.StructField("magaza_id", T.IntegerType()),
        T.StructField("urun_id", T.IntegerType()),
        T.StructField("adet", T.IntegerType()),
        T.StructField("birim_fiyat", T.DoubleType()),
        T.StructField("tur", T.StringType()),
        T.StructField("ciro_tutari", T.DoubleType()),
    ])
    decision_kafka = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", "kafka:29092")
        .option("subscribe", KARAR_KONU)
        .option("startingOffsets", "earliest")
        .load()
    )
    accepted_events = (
        decision_kafka.select(
            F.from_json(F.col("value").cast("string"), decision_schema).alias("o")
        )
        .select("o.*")
        .withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
        .filter(
            (F.col("karar") == "kabul")
            & F.col("tur").isin("satis", "iade")
            & F.col("olay_zamani").isNotNull()
        )
        .withWatermark("olay_zamani", KONTROL_SURESI)
        .dropDuplicatesWithinWatermark(["olay_id"])
    )
    hourly_revenue = (
        accepted_events
        .groupBy(
            F.window("olay_zamani", PENCERE_SURESI).alias("pencere"),
            "magaza_id",
        )
        .agg(
            F.sum("ciro_tutari").alias("net_ciro"),
            F.sum(F.when(F.col("tur") == "satis", F.col("adet")).otherwise(0))
            .alias("satis_adedi"),
            F.sum(F.when(F.col("tur") == "iade", F.col("adet")).otherwise(0))
            .alias("iade_adedi"),
        )
    )

    if cikti == "es":
        revenue_live = (
            hourly_revenue.writeStream
            .queryName("satis-saatlik-ciro-gecici")
            .outputMode("update")
            .foreachBatch(_write_revenue_batch("ciro_saatlik_gecici", False))
            .trigger(processingTime=TETIKLEME_SURESI)
            .option(
                "checkpointLocation",
                "s3a://islenmis/_checkpoint/akis/satis/ciro_gecici_v3",
            )
            .start()
        )
        revenue_final = (
            hourly_revenue.writeStream
            .queryName("satis-saatlik-ciro-kesin")
            .outputMode("append")
            .foreachBatch(_write_revenue_batch("ciro_saatlik_kesin", True))
            .trigger(processingTime=TETIKLEME_SURESI)
            .option(
                "checkpointLocation",
                "s3a://islenmis/_checkpoint/akis/satis/ciro_kesin_v3",
            )
            .start()
        )
    else:
        revenue_live = _console_sink(
            hourly_revenue, "satis-saatlik-ciro-gecici", "update"
        )
        revenue_final = _console_sink(
            hourly_revenue, "satis-saatlik-ciro-kesin", "append"
        )

    stock_query = (
        parsed.writeStream
        .queryName("satis-hizli-stok")
        .outputMode("append")
        .foreachBatch(
            lambda batch, batch_id: _write_stock_batch(
                batch, batch_id, spark, cikti, console_state
            )
        )
        .trigger(processingTime=TETIKLEME_SURESI)
        .option("checkpointLocation", "s3a://islenmis/_checkpoint/akis/satis/stok_v2")
        .start()
    )

    print(
        "Satış akışı başladı: satış stoktan büyükse tamamı reddedilir; "
        "10 sn tetikleme · 11 dk deduplikasyon/watermark · 1 saat ciro penceresi"
    )
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Satış stok/ciro Structured Streaming hattı")
    parser.add_argument(
        "--cikti",
        choices=["es", "konsol"],
        default="es",
        help="es: Elasticsearch'e yaz; konsol: geliştirme çıktısı",
    )
    run(parser.parse_args().cikti)

