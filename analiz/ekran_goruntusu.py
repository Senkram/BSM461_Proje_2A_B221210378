"""Ekransız (headless) Chromium ile bir web sayfasının ekran görüntüsünü alır.

Playwright imajında, kitin ağına bağlı çalıştırılır (servis adları: kibana, spark):
  docker run --rm --network bsm461_default -v "$PWD:/kit" -w /kit \
    mcr.microsoft.com/playwright/python:v1.49.0-noble \
    python analiz/ekran_goruntusu.py --url URL --cikti kanit/x.png [--bekle-secici CSS] [--tam-sayfa]
Kibana panosu için: --kibana (tüm paneller çizilene kadar bekler).
"""
import argparse
import time

from playwright.sync_api import sync_playwright


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--url", required=True)
    ap.add_argument("--cikti", required=True)
    ap.add_argument("--genislik", type=int, default=1600)
    ap.add_argument("--yukseklik", type=int, default=1000)
    ap.add_argument("--bekle-secici", default=None)
    ap.add_argument("--kibana", action="store_true")
    ap.add_argument("--tam-sayfa", action="store_true")
    ap.add_argument("--ek-bekleme", type=float, default=2.0)
    a = ap.parse_args()

    with sync_playwright() as p:
        tarayici = p.chromium.launch()
        sayfa = tarayici.new_page(viewport={"width": a.genislik, "height": a.yukseklik})
        sayfa.goto(a.url, wait_until="networkidle", timeout=120_000)
        if a.bekle_secici:
            sayfa.wait_for_selector(a.bekle_secici, timeout=120_000)
        if a.kibana:
            sayfa.wait_for_selector("[data-test-subj='dashboardPanel']", timeout=120_000)
            bas = time.time()
            while time.time() - bas < 90:
                paneller = sayfa.locator("[data-test-subj='dashboardPanel']").count()
                bitmis = sayfa.locator("[data-render-complete='true']").count()
                if paneller and bitmis >= paneller:
                    break
                time.sleep(1)
            print(f"paneller: {paneller}, çizimi biten: {bitmis}")
            # Kibana'nın bilgi kutularını (telemetri bandı, güvenlik/yapılandırma uyarıları) kapat
            for secici in ["button:has-text('Dismiss')", "button[aria-label='Dismiss toast']",
                           "[data-test-subj='toastCloseButton']"]:
                for d in sayfa.locator(secici).all():
                    try:
                        d.click(timeout=2000)
                    except Exception:
                        pass
        time.sleep(a.ek_bekleme)
        sayfa.screenshot(path=a.cikti, full_page=a.tam_sayfa)
        print(f"kaydedildi: {a.cikti}  ({sayfa.title()})")
        tarayici.close()


if __name__ == "__main__":
    main()
