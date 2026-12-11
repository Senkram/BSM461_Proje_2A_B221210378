import argparse
import csv
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

from pyspark.sql import SparkSession

sys.path.insert(0, "/kit/araclar")
sys.path.insert(0, str(Path(__file__).resolve().parent))

from satis_akis import (
    KARAR_KONU,
    _bulk,
    _ensure_kafka_topic,
    _es_json,
    _isoformat,
    _prepare_elasticsearch,
    _write_decisions,
)
from stok import uygula_stok_olayi


KAYNAK_KONU = "satislar"
PROJEKSIYONLAR = [
    "stok_guncel",
    "stok_uyarilari",
    "satis_reddedilen",
    "ciro_saatlik_gecici",
    "ciro_saatlik_kesin",
]


def _olay_zamani(value):
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except (TypeError, ValueError):
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _oku_baslangic_stogu(path):
    stock = {}
    with open(path, newline="", encoding="utf-8") as source:
        for row in csv.DictReader(source):
            opening = int(row["baslangic_stok"])
            key = f"{int(row['magaza_id'])}:{int(row['urun_id'])}"
            stock[key] = {
                "magaza_id": int(row["magaza_id"]),
                "urun_id": int(row["urun_id"]),
                "magaza_metrekare": int(row["magaza_metrekare"]),
                "urun_zincir_toplam_baslangic_stok": int(
                    row["urun_zincir_toplam_baslangic_stok"]
                ),
                "baslangic_stok": opening,
                "mevcut_stok": opening,
                "kritik_esik": opening * 0.10,
                "kritik": opening <= opening * 0.10,
                "son_olay_zamani": None,
                "son_kafka_partition": None,
                "son_kafka_offset": -1,
            }
    return stock


def _gecerli_olaylar(kafka_rows):
    events = []
    for row in kafka_rows:
        try:
            event = json.loads(row.value)
        except (TypeError, json.JSONDecodeError):
            continue
        if not isinstance(event, dict):
            continue
        event_time = _olay_zamani(event.get("olay_zamani"))
        required = (
            event.get("olay_id"),
            event.get("siparis_id"),
            event.get("magaza_id"),
            event.get("urun_id"),
            event.get("adet"),
            event.get("tur"),
        )
        if (
            not all(value is not None for value in required)
            or not str(event["olay_id"]).strip()
            or event_time is None
            or event["tur"] not in ("satis", "iade", "stok_girisi")
        ):
            continue
        try:
            event["magaza_id"] = int(event["magaza_id"])
            event["urun_id"] = int(event["urun_id"])
            event["adet"] = int(event["adet"])
            event["birim_fiyat"] = (
                float(event["birim_fiyat"])
                if event.get("birim_fiyat") is not None
                else 0.0
            )
        except (TypeError, ValueError, OverflowError):
            continue
        if event["adet"] < 0:
            continue
        events.append({
            "event": event,
            "event_time": event_time,
            "kafka_time": row.timestamp or event_time,
            "partition": int(row.partition),
            "offset": int(row.offset),
        })

    events.sort(key=lambda item: (item["partition"], item["offset"]))
    unique = []
    seen = set()
    for item in events:
        event_id = item["event"]["olay_id"]
        if event_id not in seen:
            seen.add(event_id)
            unique.append(item)
    return unique, len(events)


def _replay(events, stock):
    rejected = []
    revenue = {}
    alerts = []
    alert_windows = {}
    decisions = []
    max_revenue_event_time = None

    for item in events:
        event = item["event"]
        key = f"{event['magaza_id']}:{event['urun_id']}"
        document = stock.get(key)
        if document is None:
            continue

        kafka_time = item["kafka_time"]
        if kafka_time.tzinfo is None:
            kafka_time = kafka_time.replace(tzinfo=timezone.utc)
        bucket = int(kafka_time.timestamp() // 10)
        alert_state = alert_windows.get(key)
        if alert_state is None or alert_state["bucket"] != bucket:
            if (
                alert_state is not None
                and not alert_state["start_critical"]
                and document["kritik"]
            ):
                alerts.append((f"replay-{alert_state['bucket']}:{key}", {
                    "magaza_id": document["magaza_id"],
                    "urun_id": document["urun_id"],
                    "mevcut_stok": document["mevcut_stok"],
                    "kritik_esik": document["kritik_esik"],
                    "olay_zamani": document["son_olay_zamani"],
                    "algilama_zamani": _isoformat(kafka_time),
                    "batch_id": alert_state["bucket"],
                }))
            alert_windows[key] = {
                "bucket": bucket,
                "start_critical": bool(document["kritik"]),
            }

        before = int(document["mevcut_stok"])
        after, accepted = uygula_stok_olayi(
            before, event["tur"], event["adet"]
        )
        document["mevcut_stok"] = after
        document["kritik"] = after <= float(document["kritik_esik"])
        document["son_olay_zamani"] = _isoformat(item["event_time"])
        document["son_kafka_partition"] = item["partition"]
        document["son_kafka_offset"] = item["offset"]
        if event["tur"] == "satis":
            revenue_amount = (
                event["adet"] * event["birim_fiyat"] if accepted else 0.0
            )
        elif event["tur"] == "iade":
            revenue_amount = -event["adet"] * event["birim_fiyat"]
        else:
            revenue_amount = 0.0
        decisions.append({
            "olay_id": event["olay_id"],
            "siparis_id": event["siparis_id"],
            "olay_zamani": _isoformat(item["event_time"]),
            "magaza_id": event["magaza_id"],
            "urun_id": event["urun_id"],
            "adet": event["adet"],
            "birim_fiyat": event["birim_fiyat"],
            "tur": event["tur"],
            "karar": "kabul" if accepted else "reddedildi",
            "stok_once": before,
            "stok_sonra": after,
            "ciro_tutari": revenue_amount,
            "kafka_partition": item["partition"],
            "kafka_offset": item["offset"],
        })

        if event["tur"] == "satis" and not accepted:
            rejected.append((event["olay_id"], {
                "olay_id": event["olay_id"],
                "siparis_id": event["siparis_id"],
                "magaza_id": event["magaza_id"],
                "urun_id": event["urun_id"],
                "istenen_adet": event["adet"],
                "mevcut_stok": before,
                "olay_zamani": _isoformat(item["event_time"]),
                "kafka_partition": item["partition"],
                "kafka_offset": item["offset"],
            }))

        if accepted and event["tur"] in ("satis", "iade"):
            if max_revenue_event_time is None or item["event_time"] > max_revenue_event_time:
                max_revenue_event_time = item["event_time"]
            window_start = item["event_time"].replace(
                minute=0, second=0, microsecond=0
            )
            window_id = (event["magaza_id"], window_start)
            aggregate = revenue.setdefault(window_id, {
                "net_ciro": 0.0,
                "satis_adedi": 0,
                "iade_adedi": 0,
            })
            if event["tur"] == "satis":
                aggregate["net_ciro"] += event["adet"] * event["birim_fiyat"]
                aggregate["satis_adedi"] += event["adet"]
            else:
                aggregate["net_ciro"] -= event["adet"] * event["birim_fiyat"]
                aggregate["iade_adedi"] += event["adet"]

    for key, alert_state in alert_windows.items():
        document = stock[key]
        if not alert_state["start_critical"] and document["kritik"]:
            alerts.append((f"replay-{alert_state['bucket']}:{key}", {
                "magaza_id": document["magaza_id"],
                "urun_id": document["urun_id"],
                "mevcut_stok": document["mevcut_stok"],
                "kritik_esik": document["kritik_esik"],
                "olay_zamani": document["son_olay_zamani"],
                "algilama_zamani": _isoformat(datetime.now(timezone.utc)),
                "batch_id": alert_state["bucket"],
            }))

    if any(document["mevcut_stok"] < 0 for document in stock.values()):
        raise RuntimeError("Replay produced negative stock; refusing to replace projections")

    temporary_revenue = []
    final_revenue = []
    watermark = (
        max_revenue_event_time - timedelta(minutes=10)
        if max_revenue_event_time is not None
        else None
    )
    updated = _isoformat(datetime.now(timezone.utc))
    for (store_id, window_start), aggregate in sorted(
        revenue.items(), key=lambda item: (item[0][0], item[0][1])
    ):
        window_end = window_start + timedelta(hours=1)
        document_id = f"{store_id}:{_isoformat(window_start)}"
        document = {
            "magaza_id": store_id,
            "pencere_baslangic": _isoformat(window_start),
            "pencere_bitis": _isoformat(window_end),
            "net_ciro": aggregate["net_ciro"],
            "satis_adedi": aggregate["satis_adedi"],
            "iade_adedi": aggregate["iade_adedi"],
            "guncelleme_zamani": updated,
        }
        temporary_revenue.append((document_id, {
            **document,
            "sonuc_durumu": "gecici",
        }))
        if watermark is not None and window_end <= watermark:
            final_revenue.append((document_id, {
                **document,
                "sonuc_durumu": "kesin",
            }))
    return rejected, alerts, temporary_revenue, final_revenue, decisions


def _write_chunks(index, records, operation="update", ignore_conflicts=False):
    for start in range(0, len(records), 500):
        _bulk(
            index,
            records[start:start + 500],
            operation=operation,
            ignore_conflicts=ignore_conflicts,
        )


def rebuild(execute):
    spark = SparkSession.builder.appName("satis-projeksiyon-yenile").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.session.timeZone", "UTC")

    kafka_events = (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", "kafka:29092")
        .option("subscribe", KAYNAK_KONU)
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .load()
        .select("value", "timestamp", "partition", "offset")
        .collect()
    )
    if not kafka_events:
        raise RuntimeError(f"Kafka topic {KAYNAK_KONU} has no events; projections left unchanged")

    root = Path(__file__).resolve().parents[1]
    stock = _oku_baslangic_stogu(root / "kanit" / "stok_baslangic_magaza.csv")
    events, valid_event_count = _gecerli_olaylar(kafka_events)
    rejected, alerts, temporary_revenue, final_revenue, decisions = _replay(
        events, stock
    )
    if not events:
        raise RuntimeError("No valid identified sales events found; projections left unchanged")

    print(f"Kafka messages read: {len(kafka_events)}")
    print(f"Valid events before deduplication: {valid_event_count}")
    print(f"Unique events replayed: {len(events)}")
    print(f"Accepted/rejected decisions: {len(decisions)}")
    print(f"Rejected sales: {len(rejected)}")
    print(f"Stock alerts rebuilt: {len(alerts)}")
    print(f"Temporary revenue windows: {len(temporary_revenue)}")
    print(f"Final revenue windows: {len(final_revenue)}")
    print(f"Negative stock pairs after replay: 0 / {len(stock)}")

    if not execute:
        print("Dry run only. Existing Elasticsearch indices were not changed.")
        spark.stop()
        return

    _ensure_kafka_topic(spark, KARAR_KONU)
    for index in PROJEKSIYONLAR:
        _es_json("DELETE", f"/{index}", accepted_status=(404,))

    stock_schema = spark.read.schema("""
        magaza_id INT, urun_id INT, baslangic_stok INT,
        magaza_metrekare INT, urun_zincir_toplam_baslangic_stok INT
    """).option("header", True).csv(
        str(root / "kanit" / "stok_baslangic_magaza.csv")
    )
    _prepare_elasticsearch(stock_schema)
    _write_chunks("stok_guncel", list(
        (key, {
            **document,
            "guncelleme_zamani": _isoformat(datetime.now(timezone.utc)),
        })
        for key, document in stock.items()
    ))
    _write_chunks(
        "satis_reddedilen",
        rejected,
        operation="create",
        ignore_conflicts=True,
    )
    _write_chunks(
        "stok_uyarilari",
        alerts,
        operation="create",
        ignore_conflicts=True,
    )
    _write_chunks("ciro_saatlik_gecici", temporary_revenue)
    _write_chunks("ciro_saatlik_kesin", final_revenue)
    _write_decisions(spark, decisions)

    negative_count = _es_json(
        "POST",
        "/stok_guncel/_count",
        {"query": {"range": {"mevcut_stok": {"lt": 0}}}},
    )["count"]
    if negative_count:
        raise RuntimeError(
            f"Rebuilt stock index still contains {negative_count} negative documents"
        )
    print("Elasticsearch projections rebuilt successfully; raw Kafka and S3 were untouched.")
    spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Rebuild only the derived sales Elasticsearch indices from Kafka"
    )
    parser.add_argument(
        "--execute",
        action="store_true",
        help="replace the five derived Elasticsearch indices (default is a dry run)",
    )
    rebuild(parser.parse_args().execute)
