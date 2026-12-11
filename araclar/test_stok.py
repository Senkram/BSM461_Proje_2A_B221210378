import unittest

from stok import dagit_stok, uygula_stok_olayi


class DagitStokTest(unittest.TestCase):
    def test_toplami_korur_ve_tamsayi_stok_uretir(self):
        dagilim = dagit_stok(
            {1: 7, 2: 10},
            [(1, 50), (2, 30), (3, 20)],
        )

        self.assertEqual(sum(dagilim[(magaza, 1)] for magaza in (1, 2, 3)), 7)
        self.assertEqual(sum(dagilim[(magaza, 2)] for magaza in (1, 2, 3)), 10)
        self.assertTrue(all(isinstance(adet, int) and adet >= 0 for adet in dagilim.values()))

    def test_esit_kalanlarda_magaza_numarasina_gore_tie_break(self):
        dagilim = dagit_stok({1: 2}, [(3, 1), (1, 1), (2, 1)])

        self.assertEqual(
            {magaza: dagilim[(magaza, 1)] for magaza in (1, 2, 3)},
            {1: 1, 2: 1, 3: 0},
        )

    def test_gecersiz_magaza_alani_reddedilir(self):
        with self.assertRaises(ValueError):
            dagit_stok({1: 5}, [(1, 0)])


class UygulaStokOlayiTest(unittest.TestCase):
    def test_satis_stok_yetmiyorsa_tamamini_reddeder(self):
        stok, kabul = uygula_stok_olayi(3, "satis", 5)

        self.assertEqual(stok, 3)
        self.assertFalse(kabul)

    def test_stok_yetiyorsa_satisi_kabul_eder(self):
        self.assertEqual(uygula_stok_olayi(3, "satis", 3), (0, True))

    def test_stok_girisi_ekler_iade_stogu_degistirmez(self):
        self.assertEqual(uygula_stok_olayi(3, "stok_girisi", 5), (8, True))
        self.assertEqual(uygula_stok_olayi(3, "iade", 2), (3, True))


if __name__ == "__main__":
    unittest.main()
