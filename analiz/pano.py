# -*- coding: utf-8 -*-
"""Z9 PANO — MongoDB'deki servis verisini (Z6) 30 saniyede bir okur ve dört grafiği yeniler.

Bilgisayardaki Python ile çalışır (kapsayıcıda değil, pencere açtığı için):
  python3 -m pip install -r analiz/requirements.txt
  python3 analiz/pano.py                       # canlı pencere, 30 s'de bir yenilenir
  python3 analiz/pano.py --bir-kez             # bir kez çiz, kanit/pano.png'ye kaydet, çık

Veri yolu: akis_is.py (Spark) → S3 → servis_yukle.py (--surekli 30) → MongoDB → bu pano.
Panonun gösterdiği veri en fazla (akış tetiği + yükleme aralığı + pano aralığı) kadar eskidir; başlıkta
en son verinin zamanı ve panonun ne zaman yenilendiği yazılır.

Grafikler:
  1  A2 · sensör durumu: aktif / sustu / bilinmiyor sayısı ve susan sensörlerin adları
  2  A1 · son 10 dakikada anomali gösteren sensörler (son10dk.anomali, en yüksek 10)
  3  Son 1 saatte bölge başına anomali (anomaliler koleksiyonu)
  4  Son 1 saatte dakika başına anomali
"""
import argparse, datetime, os
from collections import Counter
from pathlib import Path

import matplotlib
from pymongo import MongoClient

ap = argparse.ArgumentParser()
ap.add_argument("--mongo", default=os.environ.get("PANO_MONGO", "mongodb://localhost:27017"))
ap.add_argument("--aralik", type=int, default=30, help="yenileme aralığı, saniye")
ap.add_argument("--bir-kez", action="store_true", help="bir kez çiz, kaydet ve çık (pencere açmaz)")
ap.add_argument("--png", default=str(Path(__file__).resolve().parents[1] / "kanit" / "pano.png"))
ap.add_argument("--zaman", default="duvar", choices=["duvar", "veri"],
                help="'son 1 saat' neye göre: duvar saati (canlı) ya da en son anomalinin zamanı (eski veriyle deneme)")
a = ap.parse_args()
if a.bir_kez:
    matplotlib.use("Agg")
import matplotlib.dates                                             # noqa: E402
import matplotlib.ticker                                            # noqa: E402
import matplotlib.pyplot as plt                                     # noqa: E402

db = MongoClient(a.mongo, serverSelectionTimeoutMS=5000)["iot"]
RENK = {"aktif": "#3a7d44", "sustu": "#c0392b", "bilinmiyor": "#9aa5ab"}


def veri_oku():
    simdi = datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None)
    durumlar = list(db.sensor_durum.find({}, {"durum": 1, "son10dk": 1, "kontrol_zamani": 1}))
    son_anomali = db.anomaliler.find_one(sort=[("olay_zamani", -1)])
    ref = simdi if a.zaman == "duvar" or not son_anomali else son_anomali["olay_zamani"]
    son_saat = list(db.anomaliler.find({"olay_zamani": {"$gte": ref - datetime.timedelta(hours=1), "$lte": ref}},
                                       {"bolge": 1, "olay_zamani": 1}))
    kontrol = max((d["kontrol_zamani"] for d in durumlar if d.get("kontrol_zamani")), default=None)
    return simdi, ref, durumlar, son_saat, kontrol, son_anomali


def ciz(fig, eksenler):
    simdi, ref, durumlar, son_saat, kontrol, son_anomali = veri_oku()
    for ax in eksenler.flat:
        ax.clear()
    (a1, a2), (a3, a4) = eksenler

    # 1 · A2 sensör durumu
    say = Counter(d.get("durum", "bilinmiyor") for d in durumlar)
    adlar = ["aktif", "sustu", "bilinmiyor"]
    a1.bar(adlar, [say.get(x, 0) for x in adlar], color=[RENK[x] for x in adlar])
    for i, x in enumerate(adlar):
        a1.text(i, say.get(x, 0), str(say.get(x, 0)), ha="center", va="bottom")
    susan = sorted(d["_id"] for d in durumlar if d.get("durum") == "sustu")
    a1.set_title(f"A2 · sensör durumu ({len(durumlar)} sensör)")
    a1.set_ylabel("sensör")
    if susan:
        a1.text(0.98, 0.95, "susan: " + ", ".join(susan[:8]) + (" …" if len(susan) > 8 else ""),
                transform=a1.transAxes, ha="right", va="top", fontsize=8, color=RENK["sustu"])

    # 2 · A1 son 10 dk
    anormal = sorted(((d["_id"], d["son10dk"]["anomali"]) for d in durumlar
                      if d.get("son10dk", {}).get("anomali", 0) > 0), key=lambda x: -x[1])[:10]
    if anormal:
        a2.barh([x[0] for x in anormal][::-1], [x[1] for x in anormal][::-1], color="#d35400")
    else:
        a2.text(0.5, 0.5, "son 10 dk'da anomali yok", ha="center", va="center", transform=a2.transAxes)
    a2.set_title("A1 · son 10 dk'da normal dışı sensörler (titreşim > 1,0)")
    a2.set_xlabel("anomali sayısı (son 10 dk penceresi)")
    a2.xaxis.set_major_locator(matplotlib.ticker.MaxNLocator(integer=True))

    # 3 · bölge başına anomali, son 1 saat
    bolge = Counter(d["bolge"] for d in son_saat)
    if bolge:
        b = sorted(bolge.items(), key=lambda x: -x[1])
        a3.bar([x[0] for x in b], [x[1] for x in b], color="#2c6e91")
        a3.tick_params(axis="x", rotation=30, labelsize=8)
    else:
        a3.text(0.5, 0.5, "son 1 saatte anomali yok", ha="center", va="center", transform=a3.transAxes)
    a3.set_title("Son 1 saatte bölge başına anomali")
    a3.set_ylabel("anomali")

    # 4 · dakika başına anomali, son 1 saat
    dakika = Counter(d["olay_zamani"].replace(second=0, microsecond=0) for d in son_saat)
    eksen = [ref.replace(second=0, microsecond=0) - datetime.timedelta(minutes=i) for i in range(59, -1, -1)]
    a4.plot(eksen, [dakika.get(t, 0) for t in eksen], color="#2c6e91")
    a4.set_title("Son 1 saatte dakika başına anomali (UTC)")
    a4.set_ylabel("anomali / dk")
    a4.xaxis.set_major_formatter(matplotlib.dates.DateFormatter("%H:%M"))

    fig.suptitle(f"IoT sensör panosu · G221210019 · yenilendi {simdi:%H:%M:%S} UTC · "
                 f"A2 son kontrol {kontrol:%H:%M:%S} · son anomali "
                 f"{son_anomali['olay_zamani']:%Y-%m-%d %H:%M:%S}" if kontrol and son_anomali else
                 f"IoT sensör panosu · G221210019 · yenilendi {simdi:%H:%M:%S} UTC · veri yok",
                 fontsize=11)
    alt_yazi.set_text(f"Kaynak: MongoDB iot.sensor_durum ve iot.anomaliler · {a.aralik} s'de bir yenilenir"
             + (" · 'son 1 saat' en son anomaliye göre" if a.zaman == "veri" else ""))
    fig.tight_layout(rect=(0, 0.02, 1, 0.95))
    fig.savefig(a.png, dpi=130, facecolor="white")


fig, eksenler = plt.subplots(2, 2, figsize=(14, 8))
alt_yazi = fig.text(0.01, 0.005, "", fontsize=8, color="#555")
if a.bir_kez:
    ciz(fig, eksenler)
    print(f"→ {a.png}")
else:
    plt.ion()
    plt.show()
    while plt.fignum_exists(fig.number):
        ciz(fig, eksenler)
        print(f"[{datetime.datetime.now():%H:%M:%S}] pano yenilendi → {a.png}", flush=True)
        plt.pause(a.aralik)
