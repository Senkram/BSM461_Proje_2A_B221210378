# -*- coding: utf-8 -*-
"""Ölçüm kayıt yardımcısı: bütün ölçüm betikleri sonuçlarını kanit/olcumler.csv dosyasına yazar.

Her satırın bir `id`si vardır. Aynı ölçüm yeniden çalıştırılırsa aynı id'li eski satır değiştirilir,
öteki satırlar korunur. Yalnızca standart kütüphane kullanır (spark ve araclar kapsayıcılarında çalışır).
"""
import csv
import os
from datetime import datetime, timezone
from pathlib import Path

KOK = Path(__file__).resolve().parents[1]
YOL = KOK / "kanit" / "olcumler.csv"
ALANLAR = ["id", "bilesen", "ne_olculdu", "deger", "birim", "kac_kez", "nasil",
           "kaynak_dosya", "tarih_saat_utc"]


def simdi():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def olcum(id, bilesen, ne_olculdu, deger, birim, kac_kez=1, nasil="", kaynak_dosya=""):
    return {"id": id, "bilesen": bilesen, "ne_olculdu": ne_olculdu, "deger": deger,
            "birim": birim, "kac_kez": kac_kez, "nasil": nasil, "kaynak_dosya": kaynak_dosya}


def kaydet(satirlar):
    """satirlar: olcum(...) sözlüklerinin listesi. Aynı id'li eski satırları değiştirir."""
    YOL.parent.mkdir(parents=True, exist_ok=True)
    mevcut = []
    if YOL.exists():
        with YOL.open(newline="", encoding="utf-8") as f:
            mevcut = list(csv.DictReader(f))
    yeni_idler = {s["id"] for s in satirlar}
    zaman = simdi()
    sonuc = [m for m in mevcut if m.get("id") not in yeni_idler]
    for s in satirlar:
        s = dict(s)
        s.setdefault("tarih_saat_utc", zaman)
        sonuc.append(s)
    gecici = YOL.with_suffix(".tmp")
    with gecici.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=ALANLAR, extrasaction="ignore")
        w.writeheader()
        w.writerows(sonuc)
    os.replace(gecici, YOL)
    print(f"→ {len(satirlar)} ölçüm satırı yazıldı: {YOL}")


def csv_yaz(ad, basliklar, satirlar):
    """Küçük sonuç tablolarını kanit/<ad> olarak yazar (grafikler bunlardan çizilir)."""
    hedef = KOK / "kanit" / ad
    with hedef.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(basliklar)
        w.writerows(satirlar)
    print(f"→ {hedef} ({len(satirlar)} satır)")
    return hedef
