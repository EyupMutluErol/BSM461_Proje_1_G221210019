"""K3/Z10. Araç kapsayıcısında Matplotlib ile çalışır:
PYTHONPATH=/tmp/k3-z10-plot python analiz/grafikler.py
"""
import io
import sys
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pyarrow as pa
import pyarrow.parquet as pq

KOK = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(KOK / "araclar"))
from ortak import s3


def sonuc_oku(ad):
    istemci = s3()
    onek = f"sonuc/{ad}/"
    sayfalar = istemci.get_paginator("list_objects_v2").paginate(Bucket="islenmis", Prefix=onek)
    parcalar = []
    for sayfa in sayfalar:
        for nesne in sayfa.get("Contents", []):
            if nesne["Key"].endswith(".parquet"):
                with io.BytesIO() as dosya:
                    istemci.download_fileobj("islenmis", nesne["Key"], dosya)
                    parcalar.append(pq.read_table(dosya))
    tablo = pa.concat_tables(parcalar)
    print(f"s3a://islenmis/{onek} · {len(parcalar)} Parquet · {tablo.num_rows} satır")
    print(tablo.schema.remove_metadata())
    return tablo.to_pandas()


def kaydet(fig, ad, bulgu):
    fig.text(0.035, 0.04, bulgu, fontsize=10, color="#203b46")
    fig.savefig(KOK / "kanit" / ad, dpi=160, facecolor="white")
    plt.close(fig)
    print(bulgu)


def t1_ciz(t1):
    print(t1.sort_values(["bolge", "saat_tr"]).head(3).to_string(index=False))
    sicaklik = t1.pivot(index="bolge", columns="saat_tr", values="ort_sicaklik")
    if list(sicaklik.columns) != list(range(24)) or sicaklik.isna().any().any():
        raise ValueError("T1 bölge × saat hücreleri eksik.")
    fig, ax = plt.subplots(figsize=(10, 4.8))
    fig.subplots_adjust(left=0.15, right=0.84, top=0.83, bottom=0.23)
    ax.set_title("Bölgelere göre gün içinde sıcaklık", loc="left", fontsize=17, pad=17)
    im = ax.imshow(sicaklik, aspect="auto", cmap="cividis", interpolation="nearest")
    ax.set_yticks(range(len(sicaklik)), sicaklik.index)
    ax.set_xticks(range(0, 24, 2), [f"{s:02d}" for s in range(0, 24, 2)])
    ax.set_xlabel("Türkiye saati (UTC+3)")
    cax = fig.add_axes([0.87, 0.23, 0.014, 0.60])
    fig.colorbar(im, cax=cax, label="Ortalama sıcaklık (°C)")
    bolge, saat = sicaklik.stack().idxmax()
    deger = f"{sicaklik.loc[bolge, saat]:.2f}".replace(".", ",")
    bulgu = f"En yüksek bölge-saat ortalaması {bolge} bölgesinde saat {saat:02d}.00'te {deger} °C olarak ölçüldü."
    kaydet(fig, "grafik-1.png", bulgu)


def t2_ciz(t2):
    print(t2.nlargest(3, "anomali_orani").to_string(index=False))
    fig, ax = plt.subplots(figsize=(10, 5.3))
    fig.subplots_adjust(left=0.11, right=0.96, top=0.84, bottom=0.25)
    ax.set_title(f"Sensör başına anomali ve tahmini kayıp  ·  {len(t2)} sensör",
                 loc="left", fontsize=16, pad=16)
    ax.scatter(t2.kayip_orani * 100, t2.anomali_orani * 100,
               s=33, alpha=0.5, color="#287885", edgecolors="none")
    ax.set_xlabel("Ortancaya göre tahmini kayıp (%)")
    ax.set_ylabel("Anomali sıklığı (% olay)")
    ax.grid(alpha=0.2)
    ax.set_axisbelow(True)
    anomali = t2.loc[t2.anomali_orani.idxmax()]
    kayip = t2.loc[t2.kayip_orani.idxmax()]
    for satir, dx, dy in [(anomali, 9, -2), (kayip, -10, 12)]:
        xy = (satir.kayip_orani * 100, satir.anomali_orani * 100)
        ax.scatter(*xy, color="#ad4e21", s=40)
        ax.annotate(satir.sensor_id, xy, xytext=(dx, dy), textcoords="offset points",
                    ha="left" if dx > 0 else "right", fontsize=10)
    a = f"{anomali.anomali_orani*100:.3f}".replace(".", ",")
    k = f"{kayip.kayip_orani*100:.2f}".replace(".", ",")
    bulgu = (f"En yüksek anomali sıklığı {anomali.sensor_id} (%{a}), en yüksek ortancaya göre tahmini kayıp "
             f"{kayip.sensor_id} (%{k}).")
    kaydet(fig, "grafik-2.png", bulgu)


if __name__ == "__main__":
    t1 = sonuc_oku("t1")
    t2 = sonuc_oku("t2")
    if t1.olay.sum() != t2.olay.sum() or t1.anomali.sum() != t2.anomali.sum():
        raise ValueError("T1 ve T2 toplamları uyuşmuyor.")
    print(f"İki çıktıda da {t1.olay.sum()} temiz olay ve {t1.anomali.sum()} anomali.")
    t1_ciz(t1)
    t2_ciz(t2)
