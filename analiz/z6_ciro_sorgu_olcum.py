# -*- coding: utf-8 -*-
"""Z6 — servis deposu (Elasticsearch) erişim desenlerinin gecikmesi: pano/uyarı sorguları.

z6_sorgu_olcum.py yalnızca stok nokta sorgusunu (GET) ölçer. Bu betik öteki erişim desenlerini ölçer:
  (a) stok nokta sorgusu       GET  stok_guncel/_doc/{magaza:urun}   — akış ES'e yazarken (eşzamanlı yazma yükü)
  (b) mağaza saatlik ciro      POST ciro_saatlik_gecici/_search: magaza_id terimi + son 24 saat, sıralı
  (c) zincir ciro toplamı      POST ciro_saatlik_gecici/_search: son 24 saat, mağaza başına terms+sum toplaması
  (d) uyarı listesi            POST stok_uyarilari/_search: son 50 uyarı (algilama_zamani azalan)
Her desen: 100 ısınma + 1000 ölçüm, sıralı, kalıcı HTTP bağlantısı, araclar kapsayıcısından.

  docker compose exec araclar python analiz/z6_ciro_sorgu_olcum.py
Çıktı: kanit/z6_ciro_sorgu.csv (+ kanit/olcumler.csv)
"""
import csv
import http.client
import json
import math
import os
import random
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from olcum_kayit import kaydet, olcum  # noqa: E402

ES = os.environ.get("ES_HOST", "elasticsearch")
ISINMA, OLCUM, ESIK = 100, 1000, 200
KOK = Path(__file__).resolve().parents[1]
r = random.Random(461)
b = http.client.HTTPConnection(ES, 9200, timeout=10)


def istek(yontem, yol, govde=None):
    veri = None if govde is None else json.dumps(govde).encode()
    b.request(yontem, yol, body=veri, headers={"Content-Type": "application/json", "Connection": "keep-alive"})
    y = b.getresponse()
    icerik = y.read()
    if y.status != 200:
        raise RuntimeError(f"{yontem} {yol} HTTP {y.status}: {icerik[:200]!r}")
    return json.loads(icerik)


with (KOK / "kanit" / "stok_baslangic_magaza.csv").open(newline="", encoding="utf-8") as f:
    anahtarlar = [f"{s['magaza_id']}:{s['urun_id']}" for s in csv.DictReader(f)]

DESENLER = {
    "a_stok_nokta_GET": lambda: istek("GET", f"/stok_guncel/_doc/{r.choice(anahtarlar)}"),
    "b_magaza_saatlik_ciro": lambda: istek("POST", "/ciro_saatlik_gecici/_search", {
        "size": 24, "sort": [{"pencere_baslangic": "desc"}],
        "query": {"bool": {"filter": [{"term": {"magaza_id": r.randint(1, 20)}},
                                      {"range": {"pencere_baslangic": {"gte": "now-24h"}}}]}}}),
    "c_zincir_ciro_toplami": lambda: istek("POST", "/ciro_saatlik_gecici/_search", {
        "size": 0, "query": {"range": {"pencere_baslangic": {"gte": "now-24h"}}},
        "aggs": {"m": {"terms": {"field": "magaza_id", "size": 20}, "aggs": {"c": {"sum": {"field": "net_ciro"}}}}}}),
    "d_son_uyarilar": lambda: istek("POST", "/stok_uyarilari/_search", {
        "size": 50, "sort": [{"algilama_zamani": "desc"}], "query": {"match_all": {}}}),
}

belge = {i: istek("GET", f"/{i}/_count")["count"] for i in ["stok_guncel", "ciro_saatlik_gecici", "stok_uyarilari"]}
print("indeks belge sayıları:", belge)
satirlar, olcumler = [], []
for ad, fonk in DESENLER.items():
    for _ in range(ISINMA):
        fonk()
    sureler = []
    for _ in range(OLCUM):
        t = time.perf_counter_ns()
        fonk()
        sureler.append((time.perf_counter_ns() - t) / 1e6)
    s = sorted(sureler)

    def yuzdelik(p):
        return s[max(0, math.ceil(p * len(s)) - 1)]

    satir = {"olcum_zamani_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"), "desen": ad,
             "isinma": ISINMA, "olcum": OLCUM, "p50_ms": round(yuzdelik(.5), 3), "p95_ms": round(yuzdelik(.95), 3),
             "p99_ms": round(yuzdelik(.99), 3), "ortalama_ms": round(sum(s) / len(s), 3), "maksimum_ms": round(s[-1], 3),
             "p99_esik_ms": ESIK, "esigi_karsiliyor": yuzdelik(.99) <= ESIK,
             "indeks_belge": json.dumps(belge),
             "not": "sirali tek istemci; satis_akis.py ES'e yazarken; tek dugum, replika 0; eszamanli okuma yuku degil"}
    satirlar.append(satir)
    print(f"{ad:<24} p50={satir['p50_ms']:>7} ms  p95={satir['p95_ms']:>7} ms  p99={satir['p99_ms']:>7} ms  "
          f"max={satir['maksimum_ms']:>8} ms")
    olcumler.append(olcum(f"Z6-{ad}-p99", "Z6", f"ES {ad} p99 gecikme", satir["p99_ms"], "ms", OLCUM,
                          f"100 isinma; p50={satir['p50_ms']} p95={satir['p95_ms']} max={satir['maksimum_ms']}",
                          "analiz/z6_ciro_sorgu_olcum.py → kanit/z6_ciro_sorgu.csv"))
b.close()
with (KOK / "kanit" / "z6_ciro_sorgu.csv").open("w", newline="", encoding="utf-8") as f:
    w = csv.DictWriter(f, fieldnames=list(satirlar[0]))
    w.writeheader()
    w.writerows(satirlar)
kaydet(olcumler)
