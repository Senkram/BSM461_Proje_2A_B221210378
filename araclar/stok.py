import argparse
import csv
import io
import random
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from grup import normalle, tohum
from uretici import baslangic_stok, uretec


def dagit_stok(urun_toplamlari, magaza_agirlari):
    if not magaza_agirlari:
        raise ValueError("En az bir magaza gereklidir")
    if any(magaza_id <= 0 or alan <= 0 for magaza_id, alan in magaza_agirlari):
        raise ValueError("Magaza numarasi ve metrekare pozitif olmali")
    if len({magaza_id for magaza_id, _ in magaza_agirlari}) != len(magaza_agirlari):
        raise ValueError("Magaza numaralari benzersiz olmali")
    if any(urun_id <= 0 or adet < 0 for urun_id, adet in urun_toplamlari.items()):
        raise ValueError("Urun numarasi pozitif, stok sifir veya daha buyuk olmali")

    toplam_alan = sum(alan for _, alan in magaza_agirlari)
    dagilim = {}
    sirali_magazalar = sorted(magaza_agirlari)

    for urun_id, toplam_adet in sorted(urun_toplamlari.items()):
        paylar = []
        dagitilan = 0
        for magaza_id, alan in sirali_magazalar:
            taban, kalan = divmod(toplam_adet * alan, toplam_alan)
            paylar.append((magaza_id, taban, kalan))
            dagitilan += taban

        kalan_adet = toplam_adet - dagitilan
        kalan_onceligi = sorted(paylar, key=lambda satir: (-satir[2], satir[0]))
        kalan_magazalar = {satir[0] for satir in kalan_onceligi[:kalan_adet]}

        for magaza_id, taban, _ in paylar:
            dagilim[(magaza_id, urun_id)] = taban + (magaza_id in kalan_magazalar)

    return dagilim


def uygula_stok_olayi(mevcut_stok, tur, adet):
    if adet < 0:
        raise ValueError("Olay adedi negatif olamaz")
    if tur == "satis":
        if adet > mevcut_stok:
            return mevcut_stok, False
        return mevcut_stok - adet, True
    if tur == "stok_girisi":
        return mevcut_stok + adet, True
    if tur == "iade":
        return mevcut_stok, True
    raise ValueError(f"Desteklenmeyen olay turu: {tur}")


def magaza_urun_stoklari(grup_kodu):
    grup_kodu = normalle(grup_kodu)
    rastgele = random.Random(tohum(grup_kodu))
    olay = uretec("satis", rastgele, grup_kodu)
    magazalar = csv.DictReader(io.StringIO("\n".join(olay.boyutlar["magazalar.csv"])))
    alanlar = [(int(m["magaza_id"]), int(m["metrekare"])) for m in magazalar]
    urun_toplamlari = baslangic_stok(grup_kodu)
    dagilim = dagit_stok(urun_toplamlari, alanlar)
    magaza_alanlari = dict(alanlar)

    satirlar = [
        {
            "magaza_id": magaza_id,
            "urun_id": urun_id,
            "baslangic_stok": dagilim[(magaza_id, urun_id)],
            "magaza_metrekare": magaza_alanlari[magaza_id],
            "urun_zincir_toplam_baslangic_stok": urun_toplamlari[urun_id],
        }
        for urun_id in sorted(urun_toplamlari)
        for magaza_id, _ in sorted(alanlar)
    ]
    return satirlar


def main():
    parser = argparse.ArgumentParser(description="Urun stoklarini magaza alanina gore dagit")
    parser.add_argument("--grup", required=True, help="grup kodu")
    parser.add_argument(
        "--cikti",
        default="kanit/stok_baslangic_magaza.csv",
        help="uretilecek CSV dosyasinin yolu",
    )
    args = parser.parse_args()

    satirlar = magaza_urun_stoklari(args.grup)
    hedef = Path(args.cikti)
    hedef.parent.mkdir(parents=True, exist_ok=True)
    alanlar = [
        "magaza_id",
        "urun_id",
        "baslangic_stok",
        "magaza_metrekare",
        "urun_zincir_toplam_baslangic_stok",
    ]
    with hedef.open("w", newline="", encoding="utf-8") as dosya:
        yazici = csv.DictWriter(dosya, fieldnames=alanlar)
        yazici.writeheader()
        yazici.writerows(satirlar)

    print(f"Grup: {normalle(args.grup)}")
    print(f"Magaza-urun baslangic kaydi: {len(satirlar):,}")
    print(f"Toplam dagitilan stok: {sum(s['baslangic_stok'] for s in satirlar):,}")
    print(f"Sifir stoklu magaza-urun cifti: {sum(s['baslangic_stok'] == 0 for s in satirlar):,}")
    print(f"CSV: {hedef}")


if __name__ == "__main__":
    main()
