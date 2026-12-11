import csv
import http.client
import json
import math
import os
import random
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote, urlsplit


ES_ADRES = os.environ.get("ES_ADRES", "http://elasticsearch:9200")
ISIM = "stok_guncel"
ISINMA_SORGU_ADEDI = 100
OLCUM_SORGU_ADEDI = 1000
ESIK_MS = 200
TOHUM = 461


def main():
    kok = Path(__file__).resolve().parents[1]
    with (kok / "kanit" / "stok_baslangic_magaza.csv").open(
        newline="", encoding="utf-8"
    ) as dosya:
        kaynak = list(csv.DictReader(dosya))
    anahtarlar = sorted({
        f"{satir['magaza_id']}:{satir['urun_id']}" for satir in kaynak
    })
    if not anahtarlar:
        raise RuntimeError("Stok sorgusu icin anahtar bulunamadi")

    adres = urlsplit(ES_ADRES)
    if adres.scheme != "http" or not adres.hostname:
        raise ValueError(f"Desteklenmeyen Elasticsearch adresi: {ES_ADRES}")
    baglanti = http.client.HTTPConnection(
        adres.hostname, adres.port or 80, timeout=10
    )
    yol_oneki = adres.path.rstrip("/")

    def sorgula(anahtar):
        yol = f"{yol_oneki}/{ISIM}/_doc/{quote(anahtar, safe=':')}"
        baglanti.request("GET", yol, headers={"Connection": "keep-alive"})
        yanit = baglanti.getresponse()
        govde = yanit.read()
        if yanit.status != 200:
            raise RuntimeError(
                f"Stok sorgusu HTTP {yanit.status}: {govde[:200]!r}"
            )
        if not json.loads(govde).get("found"):
            raise RuntimeError(f"Stok belgesi bulunamadi: {anahtar}")

    try:
        rastgele = random.Random(TOHUM)
        for _ in range(ISINMA_SORGU_ADEDI):
            sorgula(rastgele.choice(anahtarlar))

        sureler_ms = []
        sorgulanan_anahtarlar = set()
        for _ in range(OLCUM_SORGU_ADEDI):
            anahtar = rastgele.choice(anahtarlar)
            baslangic = time.perf_counter_ns()
            sorgula(anahtar)
            sureler_ms.append(
                (time.perf_counter_ns() - baslangic) / 1_000_000
            )
            sorgulanan_anahtarlar.add(anahtar)
    finally:
        baglanti.close()

    sirali = sorted(sureler_ms)

    def yuzdelik(p):
        return sirali[max(0, math.ceil(p * len(sirali)) - 1)]

    ortalama = sum(sureler_ms) / len(sureler_ms)
    p99 = yuzdelik(0.99)
    olcum = {
        "olcum_zamani_utc": datetime.now(timezone.utc).isoformat(),
        "elasticsearch_adresi": ES_ADRES,
        "indeks": ISIM,
        "sorgu_tipi": "GET /stok_guncel/_doc/{magaza_id:urun_id}",
        "istemci_konumu": "araclar container",
        "isinma_sorgusu": ISINMA_SORGU_ADEDI,
        "olculen_sorgu": len(sureler_ms),
        "anahtar_alani": len(anahtarlar),
        "sorgulanan_farkli_anahtar": len(sorgulanan_anahtarlar),
        "p50_ms": f"{yuzdelik(0.50):.3f}",
        "p95_ms": f"{yuzdelik(0.95):.3f}",
        "p99_ms": f"{p99:.3f}",
        "ortalama_ms": f"{ortalama:.3f}",
        "maksimum_ms": f"{max(sureler_ms):.3f}",
        "p99_esik_ms": ESIK_MS,
        "p99_esigi_karsiliyor": p99 <= ESIK_MS,
        "yontem_notu": (
            "Sirali, rastgele stok-belgesi GET sorgulari; kalici HTTP baglantisi; "
            "100 isinma + 1000 olcum. Tek dugumlu yerel Elasticsearch; "
            "eszamanli yuk testi degildir."
        ),
    }

    hedef = kok / "kanit" / "z6_sorgu.csv"
    alanlar = list(olcum)
    with hedef.open("w", newline="", encoding="utf-8") as dosya:
        yazici = csv.DictWriter(dosya, fieldnames=alanlar)
        yazici.writeheader()
        yazici.writerow(olcum)

    print(
        f"stok GET: {len(sureler_ms)} olcum · "
        f"p50 {olcum['p50_ms']} ms · p95 {olcum['p95_ms']} ms · "
        f"p99 {olcum['p99_ms']} ms · maksimum {olcum['maksimum_ms']} ms"
    )
    print(
        f"p99 <= {ESIK_MS} ms: "
        f"{'EVET' if olcum['p99_esigi_karsiliyor'] else 'HAYIR'}"
    )
    print(f"Kanıt: {hedef}")


if __name__ == "__main__":
    main()
