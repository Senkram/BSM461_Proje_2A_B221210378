# -*- coding: utf-8 -*-
"""Z8 — üretici teslim ayarlarının bedeli: acks=all+idempotent ↔ acks=all ↔ acks=1 ↔ acks=0.

Ayrı bir deneme konusuna (z8_acks_deneme, 3 bölüm) satış olayı büyüklüğünde (~200 B) mesajlar gönderilir.
Her ayar için TEKRAR kez iki ölçüm:
  1) verim: N mesaj olabildiğince hızlı → N / (ilk produce → flush). DİKKAT: tek Python iş parçacığı ~50 bin msg/s'de
     kendisi darboğaz olur; bu sayı broker kapasitesi değil istemci sınırıdır (ilk çalıştırmada dört ayar da ~48,8 bin).
  2) teslim gecikmesi: HIZ msg/s sabit hızda (kuyruk birikmez) produce() → teslim geri çağrısı (broker onayı), p50/p99
  • teslim hatası sayısı
Tek düğümlü Kafka'da (RF=1) acks=all ile acks=1 aynı kopyayı bekler; fark üretimde (RF=3) büyür.
  docker compose exec araclar python analiz/z8_acks_olcum.py
"""
import csv
import json
import statistics
import sys
import time
import uuid
from pathlib import Path

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

sys.path.insert(0, str(Path(__file__).resolve().parent))
from olcum_kayit import kaydet, olcum  # noqa: E402

KAFKA = "kafka:29092"
KONU = "z8_acks_deneme"
N = 50_000
TEKRAR = 3
HIZ = 1_000          # gecikme ölçümünde msg/s
GECIKME_N = 5_000
KOK = Path(__file__).resolve().parents[1]

adm = AdminClient({"bootstrap.servers": KAFKA})
if KONU not in adm.list_topics(timeout=10).topics:
    adm.create_topics([NewTopic(KONU, 3, 1)])[KONU].result()

ornek = json.dumps({"olay_zamani": "2026-12-11T14:00:00.000Z", "siparis_id": "S000000001", "magaza_id": 7,
                    "urun_id": 123, "adet": 2, "birim_fiyat": 1234.56, "tur": "satis",
                    "olay_id": uuid.uuid4().hex}).encode()
AYARLAR = [("acks=all+idempotent", {"acks": "all", "enable.idempotence": True}),
           ("acks=all", {"acks": "all", "enable.idempotence": False}),
           ("acks=1", {"acks": "1", "enable.idempotence": False}),
           ("acks=0", {"acks": "0", "enable.idempotence": False})]

satirlar, olcumler = [], []


def gonder(p, adet, hiz=None):
    """adet mesaj gönderir; hiz verilirse 10 ms'lik dilimlerle sabit hızda. (süre, gecikmeler_ms, hata) döner."""
    gecikmeler, hata = [], [0]
    t_bas = time.perf_counter()
    for i in range(adet):
        if hiz and i % max(1, hiz // 100) == 0:
            hedef = t_bas + i / hiz
            while time.perf_counter() < hedef:
                p.poll(0.001)
        t0 = time.perf_counter()

        def cb(err, msg, t0=t0):
            if err is not None:
                hata[0] += 1
            else:
                gecikmeler.append((time.perf_counter() - t0) * 1000)
        while True:
            try:
                p.produce(KONU, key=str(i % 1000).encode(), value=ornek, on_delivery=cb)
                break
            except BufferError:
                p.poll(0.01)
        if i % 500 == 0:
            p.poll(0)
    p.flush(60)
    gecikmeler.sort()
    return time.perf_counter() - t_bas, gecikmeler, hata[0]


for ad, ayar in AYARLAR:
    verimler, p50ler, p99lar, hatalar = [], [], [], 0
    for _ in range(TEKRAR):
        p = Producer({"bootstrap.servers": KAFKA, "linger.ms": 20, "compression.type": "lz4", **ayar})
        sure, _, h1 = gonder(p, N)
        verimler.append(N / sure)
        p = Producer({"bootstrap.servers": KAFKA, "linger.ms": 5, "compression.type": "lz4", **ayar})
        _, g, h2 = gonder(p, GECIKME_N, HIZ)
        p50ler.append(g[len(g) // 2])
        p99lar.append(g[int(len(g) * 0.99) - 1])
        hatalar += h1 + h2
    satir = {"ayar": ad, "verim_mesaj": N, "tekrar": TEKRAR,
             "verim_ort_mesaj_s_istemci_sinirli": round(statistics.mean(verimler)),
             "verimler": "|".join(f"{v:.0f}" for v in verimler),
             "gecikme_olcum_hizi_msg_s": HIZ, "gecikme_mesaj": GECIKME_N,
             "teslim_p50_ms_ort": round(statistics.mean(p50ler), 2), "teslim_p99_ms_ort": round(statistics.mean(p99lar), 2),
             "p99ler": "|".join(f"{v:.2f}" for v in p99lar), "teslim_hatasi": hatalar}
    satirlar.append(satir)
    print(f"{ad:<22} verim(istemci)={satir['verim_ort_mesaj_s_istemci_sinirli']:>7} msg/s  @{HIZ} msg/s: "
          f"p50={satir['teslim_p50_ms_ort']:>6} ms  p99={satir['teslim_p99_ms_ort']:>6} ms  hata={hatalar}")
    kisa = ad.replace("=", "").replace("+", "-")
    olcumler += [olcum(f"Z8-{kisa}-verim", "Z8", f"uretici {ad} verim (Python istemci sinirli)",
                       satir["verim_ort_mesaj_s_istemci_sinirli"], "mesaj/s", TEKRAR,
                       f"{N} mesaj, linger 20 ms, lz4; {satir['verimler']}", "analiz/z8_acks_olcum.py"),
                 olcum(f"Z8-{kisa}-p99", "Z8", f"uretici {ad} teslim gecikmesi p99 @{HIZ} msg/s", satir["teslim_p99_ms_ort"],
                       "ms", TEKRAR, f"linger 5 ms; p50={satir['teslim_p50_ms_ort']}; {satir['p99ler']}",
                       "analiz/z8_acks_olcum.py")]
with (KOK / "kanit" / "z8_acks.csv").open("w", newline="", encoding="utf-8") as f:
    w = csv.DictWriter(f, fieldnames=list(satirlar[0]))
    w.writeheader()
    w.writerows(satirlar)
kaydet(olcumler)
