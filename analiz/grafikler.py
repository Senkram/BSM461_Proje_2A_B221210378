# -*- coding: utf-8 -*-
"""Z10 — toplu soruların grafikleri ve bulgu cümleleri (kanit/*.csv → kanit/grafik*.png).

Önce is/toplu_is.py çalışmış olmalı. araclar kapsayıcısında:
  docker compose exec araclar python analiz/grafikler.py
Çıktılar: kanit/grafik1_kategori_ciro_iade.png, grafik2_urun_carpiklik.png,
          kanit/grafik3_gun_saat_isi.png, grafik4_magaza_ciro.png, kanit/grafik_bulgulari.txt
Her bulgu cümlesindeki sayılar aynı CSV'den hesaplanır (elle yazılmaz).
"""
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402

K = Path(__file__).resolve().parents[1] / "kanit"
bulgular = []


def tr(x, d=0):
    """Türkçe sayı biçimi: binlik ayırıcı nokta, ondalık virgül."""
    return f"{x:,.{d}f}".replace(",", "_").replace(".", ",").replace("_", ".")


plt.rcParams.update({"figure.dpi": 130, "font.size": 10, "axes.spines.top": False, "axes.spines.right": False})
TL_MILYON = 1e6

# ── Grafik 1 — Soru 1: kategori net cirosu ve iade oranı ──────────────────────
kat = pd.read_csv(K / "toplu_soru1_kategori.csv").sort_values("net_ciro")
fig, ax = plt.subplots(figsize=(8, 4.2))
cubuk = ax.barh(kat["kategori"], kat["net_ciro"] / TL_MILYON, color="#3b6ea5")
for c, oran in zip(cubuk, kat["iade_orani"]):
    ax.text(c.get_width(), c.get_y() + c.get_height() / 2, f"  iade %{100 * oran:.2f}", va="center", fontsize=9)
ax.set_xlabel("Net ciro (milyon TL, 14 gün)")
ax.set_ylabel("Kategori")
ax.set_title("Şekil 1 — Kategori bazında net ciro ve iade oranı")
ax.set_xlim(0, kat["net_ciro"].max() / TL_MILYON * 1.25)
fig.tight_layout()
fig.savefig(K / "grafik1_kategori_ciro_iade.png")
plt.close(fig)
ust = kat.iloc[-1]
pay = ust["net_ciro"] / kat["net_ciro"].sum()
bulgular.append(f"Şekil 1: {ust['kategori']} kategorisi net cironun %{tr(100 * pay, 1)}'ini tek başına üretiyor; "
                f"iade oranları kategoriler arasında dar bir bantta (%{tr(100 * kat['iade_orani'].min(), 2)}–"
                f"%{tr(100 * kat['iade_orani'].max(), 2)}), yani iade kategoriye göre değil satışla orantılı.")

# ── Grafik 2 — Soru 1: ürün satış çarpıklığı (sıra–adet, log-log) ─────────────
urun = pd.read_csv(K / "toplu_soru1_urun.csv").sort_values("satilan_adet", ascending=False).reset_index(drop=True)
urun["sira"] = urun.index + 1
fig, ax = plt.subplots(figsize=(7, 4.2))
ax.loglog(urun["sira"], urun["satilan_adet"], marker=".", linestyle="none", color="#c0504d")
ax.set_xlabel("Ürün sırası (en çok satandan, log ölçek)")
ax.set_ylabel("Satılan adet (14 gün, log ölçek)")
ax.set_title("Şekil 2 — Ürün satışlarında çarpıklık (500 ürün)")
fig.tight_layout()
fig.savefig(K / "grafik2_urun_carpiklik.png")
plt.close(fig)
toplam = urun["satilan_adet"].sum()
ilk1 = urun["satilan_adet"].iloc[0] / toplam
ilk10 = urun["satilan_adet"].iloc[:10].sum() / toplam
bulgular.append(f"Şekil 2: 500 üründen en çok satan tek ürün satılan adedin %{tr(100 * ilk1, 1)}'ini, ilk 10 ürün "
                f"%{tr(100 * ilk10, 1)}'ini oluşturuyor (Zipf benzeri dağılım) — urun_id tek başına bölümleme anahtarı "
                f"olursa sıcak nokta üretir (Z3).")

# ── Grafik 3 — Soru 2: gün × saat ısı haritası (Türkiye saati) ───────────────
gs = pd.read_csv(K / "toplu_soru2_gun_saat.csv")
gunler = pd.read_csv(K / "toplu_soru2_gun.csv").set_index("gun_no")
gs = gs.merge(gunler[["gun_adedi"]], left_on="gun_no", right_index=True)
gs["gunluk_ort"] = gs["satis_olayi"] / gs["gun_adedi"]
tablo = gs.pivot_table(index="gun_no", columns="saat_tr", values="gunluk_ort", fill_value=0)
TR = {1: "Paz", 2: "Pzt", 3: "Sal", 4: "Çar", 5: "Per", 6: "Cum", 7: "Cmt"}
sira = [2, 3, 4, 5, 6, 7, 1]
tablo = tablo.reindex(sira)
fig, ax = plt.subplots(figsize=(9, 3.8))
im = ax.imshow(tablo.values, aspect="auto", cmap="YlOrRd")
ax.set_yticks(range(len(sira)), [TR[g] for g in sira])
ax.set_xticks(range(len(tablo.columns)), [str(c) for c in tablo.columns])
ax.set_xlabel("Saat (Türkiye saati, UTC+3)")
ax.set_ylabel("Gün")
ax.set_title("Şekil 3 — Gün ve saate göre ortalama satış olayı (olay/saat)")
fig.colorbar(im, ax=ax, label="olay/saat (günlük ortalama)")
fig.tight_layout()
fig.savefig(K / "grafik3_gun_saat_isi.png")
plt.close(fig)
g = gunler["gunluk_ortalama"]
saat = gs.groupby("saat_tr")["gunluk_ort"].mean()
bulgular.append(f"Şekil 3: Cumartesi günlük ortalama {tr(g[7])} satış olayıyla Pazartesi'nin ({tr(g[2])}) "
                f"{tr(g[7] / g[2], 2)} katı; Pazar {tr(g[1] / g[2], 2)}, Cuma {tr(g[6] / g[2], 2)} kat. Gün içinde en yoğun saat "
                f"{int(saat.idxmax())}.00 (TR); mağazalar {int(saat.index.min())}.00–{int(saat.index.max())}.59 arası satış yapıyor.")

# ── Grafik 4 — Soru 2: mağaza cirosu ve m² ────────────────────────────────────
m = pd.read_csv(K / "toplu_soru2_magaza.csv").sort_values("ciro", ascending=False)
fig, ax = plt.subplots(figsize=(8, 4.2))
ax.scatter(m["metrekare"], m["ciro"] / TL_MILYON, color="#3b6ea5")
for _, s in m.iterrows():
    ax.annotate(str(int(s["magaza_id"])), (s["metrekare"], s["ciro"] / TL_MILYON), fontsize=8,
                xytext=(3, 3), textcoords="offset points")
ax.set_xlabel("Mağaza alanı (m²)")
ax.set_ylabel("Satış cirosu (milyon TL, 14 gün)")
ax.set_title("Şekil 4 — Mağaza cirosu ve alanı (etiket: magaza_id)")
fig.tight_layout()
fig.savefig(K / "grafik4_magaza_ciro.png")
plt.close(fig)
kademe = (m["ciro"] / m["ciro"].min()).round(0).value_counts().sort_index()
bulgular.append(f"Şekil 4: mağaza cirosu üç kademede toplanıyor ({', '.join(f'{int(k)}× düzeyde {v} mağaza' for k, v in kademe.items())}); "
                f"en büyük iki mağaza ({', '.join(str(int(x)) for x in m['magaza_id'].head(2))}) en küçüklerin "
                f"~{tr(m['ciro'].iloc[0] / m['ciro'].iloc[-1], 1)} katı ciro yapıyor; kademe içinde m² ile ciro arasında belirgin "
                f"ilişki yok (m² başına ciro {tr(m['m2_basina_ciro'].min())}–{tr(m['m2_basina_ciro'].max())} TL).")

(K / "grafik_bulgulari.txt").write_text("\n".join(bulgular) + "\n", encoding="utf-8")
print("\n".join(bulgular))
