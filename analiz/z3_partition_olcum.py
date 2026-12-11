import csv
import os
import time
import uuid
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Consumer, TopicPartition


TOPIC = "satislar"
BOOTSTRAP_SERVERS = os.environ.get("KAFKA", "kafka:29092")
TAMAMLANMA_SURESI_S = 300


def main():
    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "group.id": f"z3-readonly-audit-{uuid.uuid4()}",
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
    })
    try:
        metadata = consumer.list_topics(TOPIC, timeout=10)
        topic = metadata.topics.get(TOPIC)
        if topic is None:
            raise RuntimeError(f"Kafka topic bulunamadi: {TOPIC}")

        offsets = {
            partition: consumer.get_watermark_offsets(
                TopicPartition(TOPIC, partition), timeout=10
            )
            for partition in sorted(topic.partitions)
        }
        hedef_kayit = sum(high - low for low, high in offsets.values())
        consumer.assign([
            TopicPartition(TOPIC, partition, low)
            for partition, (low, _) in offsets.items()
        ])

        kayit_sayilari = Counter()
        anahtarlar = defaultdict(set)
        anahtarsiz_sayilari = Counter()
        okunan = 0
        son_tarih = time.monotonic() + TAMAMLANMA_SURESI_S

        while okunan < hedef_kayit and time.monotonic() < son_tarih:
            for mesaj in consumer.consume(num_messages=1000, timeout=1):
                if mesaj is None:
                    continue
                if mesaj.error():
                    raise RuntimeError(f"Kafka okuma hatasi: {mesaj.error()}")

                partition = mesaj.partition()
                kayit_sayilari[partition] += 1
                anahtar = mesaj.key()
                if anahtar is None:
                    anahtarsiz_sayilari[partition] += 1
                else:
                    anahtarlar[partition].add(anahtar.decode("utf-8"))
                okunan += 1

        if okunan != hedef_kayit:
            raise RuntimeError(
                f"Beklenen {hedef_kayit} kaydin {okunan} tanesi okundu"
            )
    finally:
        consumer.close()

    toplam = sum(kayit_sayilari.values())
    ortalama = toplam / len(offsets) if offsets else 0
    en_kucuk = min(kayit_sayilari.values(), default=0)
    en_buyuk = max(kayit_sayilari.values(), default=0)
    oran = en_buyuk / en_kucuk if en_kucuk else 0
    tum_anahtarlar = set().union(*anahtarlar.values()) if anahtarlar else set()
    anahtarsiz_toplam = sum(anahtarsiz_sayilari.values())
    olcum_zamani = datetime.now(timezone.utc).isoformat()

    hedef = Path(__file__).resolve().parents[1] / "kanit" / "z3_partition.csv"
    alanlar = [
        "olcum_zamani_utc",
        "konu",
        "partition",
        "baslangic_ofseti",
        "bitis_ofseti_haric",
        "okunan_kayit",
        "konu_yuzdesi",
        "benzersiz_anahtar",
        "anahtarsiz_kayit",
        "toplam_kayit",
        "partition_ortalamasi",
        "ortalamaya_gore_yuzde",
        "en_yuksek_en_dusuk_orani",
        "toplam_benzersiz_anahtar",
        "toplam_anahtarsiz_kayit",
    ]
    hedef.parent.mkdir(parents=True, exist_ok=True)
    with hedef.open("w", newline="", encoding="utf-8") as dosya:
        yazici = csv.DictWriter(dosya, fieldnames=alanlar)
        yazici.writeheader()
        for partition, (low, high) in offsets.items():
            kayit = kayit_sayilari[partition]
            yazici.writerow({
                "olcum_zamani_utc": olcum_zamani,
                "konu": TOPIC,
                "partition": partition,
                "baslangic_ofseti": low,
                "bitis_ofseti_haric": high,
                "okunan_kayit": kayit,
                "konu_yuzdesi": f"{kayit / toplam * 100:.2f}" if toplam else "0",
                "benzersiz_anahtar": len(anahtarlar[partition]),
                "anahtarsiz_kayit": anahtarsiz_sayilari[partition],
                "toplam_kayit": toplam,
                "partition_ortalamasi": f"{ortalama:.2f}",
                "ortalamaya_gore_yuzde": (
                    f"{kayit / ortalama * 100:.2f}" if ortalama else "0"
                ),
                "en_yuksek_en_dusuk_orani": f"{oran:.3f}",
                "toplam_benzersiz_anahtar": len(tum_anahtarlar),
                "toplam_anahtarsiz_kayit": anahtarsiz_toplam,
            })

    print(f"{TOPIC}: {toplam} kayit, {len(offsets)} partition")
    for partition in sorted(offsets):
        kayit = kayit_sayilari[partition]
        yuzde = kayit / toplam * 100 if toplam else 0
        print(
            f"partition {partition}: {kayit} kayit ({yuzde:.2f}%), "
            f"{len(anahtarlar[partition])} benzersiz anahtar"
        )
    print(
        f"toplam benzersiz anahtar: {len(tum_anahtarlar)}; "
        f"anahtarsiz kayit: {anahtarsiz_toplam}; "
        f"en yuksek/en dusuk: {oran:.3f}"
    )
    print(f"Kanıt: {hedef}")


if __name__ == "__main__":
    main()
