import csv
import json
import random
import statistics
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path


GRUP_KODU = "B221210378"
SABLON = "satis"
ORNEK_ADET = 100_000
KIRLI_ORANI = 0.002
TEKRAR_ORANI = 0.002
GIB = 1024 ** 3
TIB = 1024 ** 4


def olay_boyutunu_olc():
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "araclar"))
    from grup import senaryo, tohum
    from uretici import kirlet, uretec, zaman_damgasi

    kosullar = senaryo(GRUP_KODU, SABLON)
    rastgele = random.Random(tohum(GRUP_KODU))
    olay_uret = uretec(SABLON, rastgele, GRUP_KODU)
    baslangic = datetime(2026, 1, 1, tzinfo=timezone.utc)
    boyutlar_toplu = []
    boyutlar_akis = []

    for i in range(ORNEK_ADET):
        olay_zamani = baslangic + timedelta(seconds=i / kosullar["hiz"])
        olay = olay_uret(olay_zamani)
        olay = {
            "olay_zamani": zaman_damgasi(olay_zamani),
            **kirlet(olay, rastgele, KIRLI_ORANI),
        }
        boyutlar_toplu.append(len(json.dumps(olay, ensure_ascii=False).encode("utf-8")))
        akis_olayi = {**olay, "olay_id": "0" * 32}
        boyutlar_akis.append(len(json.dumps(akis_olayi, ensure_ascii=False).encode("utf-8")))

    return kosullar, {
        "ornek_adet": len(boyutlar_toplu),
        "toplu_ortalama_bayt": statistics.mean(boyutlar_toplu),
        "toplu_ortanca_bayt": statistics.median(boyutlar_toplu),
        "akis_ortalama_bayt": statistics.mean(boyutlar_akis),
        "akis_ortanca_bayt": statistics.median(boyutlar_akis),
        "akis_en_kucuk_bayt": min(boyutlar_akis),
        "akis_en_buyuk_bayt": max(boyutlar_akis),
    }


def hesapla(carpan, kosullar, olay_bayti):
    senaryo_hizi = kosullar["hiz"] * carpan
    ortalama_hiz = senaryo_hizi * (1 + TEKRAR_ORANI)
    tepe_hiz = senaryo_hizi * kosullar["tepe_carpan"] * (1 + TEKRAR_ORANI)
    gunluk_olay = ortalama_hiz * 86400
    gunluk_bayt = gunluk_olay * olay_bayti
    ham_bayt = gunluk_bayt * kosullar["saklama_gun"]
    return {
        "senaryo": f"{carpan}x",
        "senaryo_olay_s": senaryo_hizi,
        "ortalama_gelen_olay_s": ortalama_hiz,
        "tepe_olay_s": tepe_hiz,
        "gunluk_olay": gunluk_olay,
        "ortalama_olay_bayti": olay_bayti,
        "gunluk_gib": gunluk_bayt / GIB,
        "saklama_gun": kosullar["saklama_gun"],
        "saklama_gib": ham_bayt / GIB,
        "saklama_tib": ham_bayt / TIB,
    }


def main():
    kosullar, olcum = olay_boyutunu_olc()
    satirlar = [
        hesapla(carpan, kosullar, olcum["akis_ortalama_bayt"])
        for carpan in (1, 10, 100)
    ]
    hedef = Path(__file__).resolve().parents[1] / "kanit" / "z1_olcek.csv"
    hedef.parent.mkdir(parents=True, exist_ok=True)

    alanlar = [
        "senaryo",
        "grup_kodu",
        "sablon",
        "senaryo_olay_s",
        "ortalama_gelen_olay_s",
        "tepe_olay_s",
        "gunluk_olay",
        "ortalama_olay_bayti",
        "gunluk_gib",
        "saklama_gun",
        "saklama_gib",
        "saklama_tib",
        "varsayilan_tekrar_orani",
        "boyut_ornek_adedi",
        "toplu_ortalama_olay_bayti",
        "toplu_ortanca_olay_bayti",
        "akis_ortanca_olay_bayti",
        "akis_en_kucuk_olay_bayti",
        "akis_en_buyuk_olay_bayti",
    ]
    with hedef.open("w", newline="", encoding="utf-8") as dosya:
        yazici = csv.DictWriter(dosya, fieldnames=alanlar)
        yazici.writeheader()
        for satir in satirlar:
            yazici.writerow({
                **satir,
                "grup_kodu": GRUP_KODU,
                "sablon": SABLON,
                "varsayilan_tekrar_orani": TEKRAR_ORANI,
                "boyut_ornek_adedi": olcum["ornek_adet"],
                "toplu_ortalama_olay_bayti": olcum["toplu_ortalama_bayt"],
                "toplu_ortanca_olay_bayti": olcum["toplu_ortanca_bayt"],
                "akis_ortanca_olay_bayti": olcum["akis_ortanca_bayt"],
                "akis_en_kucuk_olay_bayti": olcum["akis_en_kucuk_bayt"],
                "akis_en_buyuk_olay_bayti": olcum["akis_en_buyuk_bayt"],
            })

    print(
        f"Orneklenen kayit: {olcum['ornek_adet']:,} · "
        f"toplu ortalama {olcum['toplu_ortalama_bayt']:.2f} bayt · "
        f"akis ortalama {olcum['akis_ortalama_bayt']:.2f} bayt · "
        f"akis aralik {olcum['akis_en_kucuk_bayt']}-{olcum['akis_en_buyuk_bayt']} bayt"
    )
    for satir in satirlar:
        print(
            f"{satir['senaryo']}: senaryo {satir['senaryo_olay_s']:,} olay/s, "
            f"tekrar dahil ortalama {satir['ortalama_gelen_olay_s']:.2f} olay/s, "
            f"tepe {satir['tepe_olay_s']:,} olay/s, "
            f"gunluk {satir['gunluk_gib']:.2f} GiB, "
            f"{satir['saklama_gun']} gun {satir['saklama_gib']:.2f} GiB "
            f"({satir['saklama_tib']:.2f} TiB)"
        )
    print(f"CSV: {hedef}")


if __name__ == "__main__":
    main()
