import unittest

from uretici import kafka_mesaj_anahtari


class KafkaMesajAnahtariTest(unittest.TestCase):
    def test_satis_anahtari_magaza_ve_urunu_birlikte_kullanir(self):
        anahtar = kafka_mesaj_anahtari(
            "satis",
            {"magaza_id": 12, "urun_id": 45},
            "urun_id",
        )

        self.assertEqual(anahtar, b"12:45")

    def test_kirli_satis_olayinda_anahtar_olusturmaz(self):
        self.assertIsNone(
            kafka_mesaj_anahtari("satis", {"magaza_id": 12}, "urun_id")
        )

    def test_diger_sablonlarda_onceki_anahtar_davranisi_korunur(self):
        self.assertEqual(
            kafka_mesaj_anahtari("iot", {"sensor_id": "sensor-007"}, "sensor_id"),
            b"sensor-007",
        )


if __name__ == "__main__":
    unittest.main()
