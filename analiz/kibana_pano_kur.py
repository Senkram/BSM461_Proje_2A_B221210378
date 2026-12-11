"""Z9 — Kibana veri görünümlerini ve "Satış/Stok Takibi" panosunu API ile kurar (elle tıklamaya gerek yok).

Çalıştırma:  docker compose exec araclar python analiz/kibana_pano_kur.py [--bas ISO --bit ISO]
Tekrar çalıştırmak güvenlidir: sabit kimlikler kullanılır, nesneler üzerine yazılır.
Pano: http://localhost:5601/app/dashboards#/view/bsm461-satis-pano
"""
import argparse
import json
import os
import urllib.request

KIBANA = os.environ.get("KIBANA_ADRES", "http://kibana:5601")

VERI_GORUNUMLERI = {
    # id: (indeks deseni, zaman alanı, görünen ad)
    "dv-stok-guncel": ("stok_guncel", "guncelleme_zamani", "Stok (güncel)"),
    "dv-stok-uyarilari": ("stok_uyarilari", "algilama_zamani", "Stok uyarıları"),
    "dv-satis-reddedilen": ("satis_reddedilen", "olay_zamani", "Reddedilen satışlar"),
    "dv-ciro-gecici": ("ciro_saatlik_gecici", "pencere_baslangic", "Saatlik ciro (geçici)"),
    "dv-ciro-kesin": ("ciro_saatlik_kesin", "pencere_baslangic", "Saatlik ciro (kesin)"),
}


def istek(yontem, yol, govde=None):
    veri = None if govde is None else json.dumps(govde).encode()
    r = urllib.request.Request(KIBANA + yol, data=veri, method=yontem,
                               headers={"kbn-xsrf": "true", "Content-Type": "application/json"})
    with urllib.request.urlopen(r, timeout=60) as yanit:
        return json.loads(yanit.read() or b"{}")


# ── Lens kolon yardımcıları ──────────────────────────────────────────────────
def say(etiket):
    return {"label": etiket, "customLabel": True, "dataType": "number", "operationType": "count",
            "isBucketed": False, "scale": "ratio", "sourceField": "___records___",
            "params": {"emptyAsNull": True}}


def topla(alan, etiket):
    return {"label": etiket, "customLabel": True, "dataType": "number", "operationType": "sum",
            "isBucketed": False, "scale": "ratio", "sourceField": alan, "params": {"emptyAsNull": True}}


def yuzdelik(alan, p, etiket):
    return {"label": etiket, "customLabel": True, "dataType": "number", "operationType": "percentile",
            "isBucketed": False, "scale": "ratio", "sourceField": alan,
            "params": {"percentile": p, "format": {"id": "number", "params": {"decimals": 0}}}}


def zaman(alan, etiket):
    return {"label": etiket, "customLabel": True, "dataType": "date", "operationType": "date_histogram",
            "isBucketed": True, "scale": "interval", "sourceField": alan, "params": {"interval": "auto"}}


def terimler(alan, etiket, sirala, boyut=10):
    return {"label": etiket, "customLabel": True, "dataType": "number", "operationType": "terms",
            "isBucketed": True, "scale": "ordinal", "sourceField": alan,
            "params": {"size": boyut, "orderBy": {"type": "column", "columnId": sirala},
                       "orderDirection": "desc", "otherBucket": False, "missingBucket": False}}


def lens(kimlik, baslik, dv, kolonlar, gorsel_tipi, gorsel, sorgu=""):
    katman = "k1"
    return {
        "type": "lens", "id": kimlik,
        "attributes": {
            "title": baslik, "description": "", "visualizationType": gorsel_tipi,
            "state": {
                "datasourceStates": {"formBased": {"layers": {katman: {
                    "columns": kolonlar, "columnOrder": list(kolonlar), "incompleteColumns": {}}}}},
                "visualization": gorsel(katman),
                "query": {"query": sorgu, "language": "kuery"},
                "filters": [], "internalReferences": [], "adHocDataViews": {},
            },
        },
        "references": [{"type": "index-pattern", "id": dv,
                        "name": f"indexpattern-datasource-layer-{katman}"}],
    }


def metrik(kolon):
    return lambda k: {"layerId": k, "layerType": "data", "metricAccessor": kolon}


def cubuk(x, y, tip="bar_stacked"):
    return lambda k: {"legend": {"isVisible": False, "position": "right"}, "preferredSeriesType": tip,
                      "valueLabels": "hide", "fittingFunction": "None",
                      "layers": [{"layerId": k, "layerType": "data", "seriesType": tip,
                                  "xAccessor": x, "accessors": [y], "position": "top",
                                  "showGridlines": False}]}


def tablo(kolonlar):
    return lambda k: {"layerId": k, "layerType": "data",
                      "columns": [{"columnId": c} for c in kolonlar]}


def nesneler():
    return [
        lens("lens-kritik-stok", "Kritik stoktaki mağaza·ürün", "dv-stok-guncel",
             {"m": say("Kritik çift sayısı")}, "lnsMetric", metrik("m"), sorgu="kritik : true"),
        lens("lens-uyari-sayisi", "Stok uyarısı", "dv-stok-uyarilari",
             {"m": say("Uyarı sayısı")}, "lnsMetric", metrik("m")),
        lens("lens-uyari-p99", "Uyarı gecikmesi p99 — E1–E6 tüm deneyler birlikte (ms; sınır 120.000)", "dv-stok-uyarilari",
             {"m": yuzdelik("uyari_gecikmesi_ms", 99, "p99 (ms)")}, "lnsMetric", metrik("m")),
        lens("lens-red-sayisi", "Reddedilen satış (yetersiz stok)", "dv-satis-reddedilen",
             {"m": say("Red sayısı")}, "lnsMetric", metrik("m")),
        lens("lens-uyari-zaman", "Stok uyarıları — zaman içinde", "dv-stok-uyarilari",
             {"x": zaman("algilama_zamani", "Algılama zamanı"), "y": say("Uyarı")},
             "lnsXY", cubuk("x", "y")),
        lens("lens-red-zaman", "Reddedilen satışlar — zaman içinde", "dv-satis-reddedilen",
             {"x": zaman("olay_zamani", "Olay zamanı"), "y": say("Red")},
             "lnsXY", cubuk("x", "y")),
        lens("lens-ciro-magaza", "Net ciro — en yüksek 10 mağaza (TL, saatlik pencereler)", "dv-ciro-gecici",
             {"x": terimler("magaza_id", "Mağaza", "y"), "y": topla("net_ciro", "Net ciro (TL)")},
             "lnsXY", cubuk("x", "y", "bar")),
        lens("lens-red-urun", "En çok reddedilen ürünler", "dv-satis-reddedilen",
             {"u": terimler("urun_id", "Ürün", "n"), "n": say("Red sayısı")},
             "lnsDatatable", tablo(["u", "n"])),
    ]


YERLESIM = [  # (lens kimliği, x, y, genişlik, yükseklik) — 48 sütunlu ızgara
    ("lens-kritik-stok", 0, 0, 12, 7), ("lens-uyari-sayisi", 12, 0, 12, 7),
    ("lens-uyari-p99", 24, 0, 12, 7), ("lens-red-sayisi", 36, 0, 12, 7),
    ("lens-uyari-zaman", 0, 7, 24, 13), ("lens-red-zaman", 24, 7, 24, 13),
    ("lens-ciro-magaza", 0, 20, 30, 14), ("lens-red-urun", 30, 20, 18, 14),
]


def pano(bas, bit):
    paneller, referanslar = [], []
    for i, (kimlik, x, y, w, h) in enumerate(YERLESIM, 1):
        p = f"p{i}"
        paneller.append({"type": "lens", "panelIndex": p, "gridData": {"x": x, "y": y, "w": w, "h": h, "i": p},
                         "embeddableConfig": {"enhancements": {}}, "panelRefName": f"panel_{p}"})
        referanslar.append({"type": "lens", "id": kimlik, "name": f"{p}:panel_{p}"})
    return {
        "type": "dashboard", "id": "bsm461-satis-pano",
        "attributes": {
            "title": "BSM 461 — Satış/Stok Takibi (Şablon 2)",
            "description": "Akış hattının Elasticsearch projeksiyonları (is/satis_akis.py, 10 s'de bir yazar)",
            "panelsJSON": json.dumps(paneller),
            "optionsJSON": json.dumps({"useMargins": True, "syncColors": False, "syncCursor": True,
                                       "syncTooltips": False, "hidePanelTitles": False}),
            "timeRestore": True, "timeFrom": bas, "timeTo": bit, "refreshInterval": {"pause": True, "value": 0},
            "version": 1,
            "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps(
                {"query": {"query": "", "language": "kuery"}, "filter": []})},
        },
        "references": referanslar,
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bas", default="now-24h", help="pano zaman aralığı başı (ISO ya da now-24h)")
    ap.add_argument("--bit", default="now")
    a = ap.parse_args()

    for kimlik, (desen, zaman_alani, ad) in VERI_GORUNUMLERI.items():
        istek("POST", "/api/data_views/data_view", {"override": True, "data_view": {
            "id": kimlik, "title": desen, "timeFieldName": zaman_alani, "name": ad}})
        print(f"veri görünümü: {desen} (zaman: {zaman_alani})")

    sonuc = istek("POST", "/api/saved_objects/_bulk_create?overwrite=true", nesneler() + [pano(a.bas, a.bit)])
    hatalar = [o for o in sonuc["saved_objects"] if "error" in o]
    for o in sonuc["saved_objects"]:
        print(f"{o['type']:9s} {o['id']}" + (f"  HATA: {o['error']}" if "error" in o else ""))
    if hatalar:
        raise SystemExit(1)
    print(f"Pano: http://localhost:5601/app/dashboards#/view/bsm461-satis-pano")


if __name__ == "__main__":
    main()
