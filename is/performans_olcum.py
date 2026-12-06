# -*- coding: utf-8 -*-
"""Z5 PERFORMANS KARARI ÖLÇÜMÜ — toplu_is.py'yi iki ayarla, her birini --tekrar kez çalıştırır.

Kararlar:
  onbellek  önce: --onbellek-kapali       sonra: varsayılan (temiz veri önbellekte)
  yayin     önce: --yayin-kapali (sort-merge join)   sonra: varsayılan (broadcast join)

Çalıştırmalar sırayla değil dönüşümlü yapılır (önce, sonra, önce, sonra...): makine zamanla ısınır ya da
yavaşlarsa bu iki tarafı eşit etkiler. Her çalıştırma ayrı bir spark-submit, yani ayrı bir JVM'dir.

Çalıştırma (spark konteynerinde; önce toplu veri üretilmiş olmalı):
  docker compose exec spark python3 is/performans_olcum.py --karar onbellek --makine "16 GB RAM, ..." --kaydet
  docker compose exec spark python3 is/performans_olcum.py --karar yayin    --makine "16 GB RAM, ..." --kaydet

--karar yayin, T2 planlarını kanit/explain-1.txt (broadcast) ve kanit/explain-2.txt (sort-merge) olarak yazar.
"""
import argparse, csv, datetime, os, re, statistics, subprocess, sys, time

ap = argparse.ArgumentParser()
ap.add_argument("--karar", required=True, choices=["onbellek", "yayin"])
ap.add_argument("--tekrar", type=int, default=3, help="her ayar kaç kez çalıştırılsın (varsayılan 3)")
ap.add_argument("--makine", default="belirtilmedi", help="ölçümün alındığı makine, olcumler.csv'ye yazılır")
ap.add_argument("--kaydet", action="store_true", help="sonuçları kanit/olcumler.csv'ye ekle")
ap.add_argument("--kanit-dizin", default="/kit/kanit", help="explain dosyaları ve olcumler.csv'nin klasörü")
a = ap.parse_args()

AYARLAR = {
    "onbellek": {"önce": (["--onbellek-kapali"], "önbellek kapalı"), "sonra": ([], "önbellek açık")},
    "yayin": {"önce": (["--yayin-kapali"], "sort-merge join"), "sonra": ([], "broadcast join")},
}[a.karar]
EXPLAIN = {"önce": "explain-2.txt", "sonra": "explain-1.txt"} if a.karar == "yayin" else {}
SATIR = re.compile(r"^\s*(\d [^\[\]]+?|TOPLAM)\s{2,}(\d+\.\d) s$")      # "  3 Parquet yazma (zstd)   18.5 s"
OLCUM_DOSYASI = os.path.join(a.kanit_dizin, "olcumler.csv")


def calistir(taraf):
    bayraklar, _ = AYARLAR[taraf]
    explain = os.path.join(a.kanit_dizin if taraf in EXPLAIN else "/tmp", EXPLAIN.get(taraf, f"explain-{taraf}.txt"))
    komut = ["spark-submit", os.path.join(os.path.dirname(os.path.abspath(__file__)), "toplu_is.py"),
             *bayraklar, "--explain-dosya", explain]
    t0 = time.perf_counter()
    p = subprocess.run(komut, capture_output=True, text=True)
    duvar = time.perf_counter() - t0
    if p.returncode != 0:
        sys.exit(f"toplu_is.py hata verdi ({taraf}):\n{p.stdout[-3000:]}\n{p.stderr[-3000:]}")
    adimlar = {}
    for satir in p.stdout.splitlines():
        m = SATIR.match(satir)
        if m:
            adimlar[m.group(1).strip()] = float(m.group(2))
    return duvar, adimlar


sonuc = {"önce": [], "sonra": []}
print(f"\n== Performans kararı: {a.karar} · {a.tekrar} tekrar, dönüşümlü ==")
for i in range(a.tekrar):
    for taraf in ["önce", "sonra"]:
        duvar, adimlar = calistir(taraf)
        sonuc[taraf].append((duvar, adimlar))
        print(f"  {i + 1}. {AYARLAR[taraf][1]:16s} toplam adım {adimlar.get('TOPLAM', 0):6.1f} s · "
              f"spark-submit duvar saati {duvar:6.1f} s", flush=True)

ortalama = {}
for taraf, kosular in sonuc.items():
    adlar = kosular[0][1].keys()
    ortalama[taraf] = {ad: statistics.mean(k[1].get(ad, 0.0) for k in kosular) for ad in adlar}
    ortalama[taraf]["duvar"] = statistics.mean(k[0] for k in kosular)

print(f"\n| Adım | {AYARLAR['önce'][1]} (önce, s) | {AYARLAR['sonra'][1]} (sonra, s) | Fark |")
print("| --- | --- | --- | --- |")
for ad in list(ortalama["önce"].keys()):
    o, s = ortalama["önce"][ad], ortalama["sonra"].get(ad, 0.0)
    fark = f"%{100 * (s - o) / o:+.0f}" if o else "-"
    print(f"| {ad} | {o:.1f} | {s:.1f} | {fark} |")

if a.kaydet:
    bugun = datetime.date.today().isoformat()
    kosul = f"toplu_is.py, aynı ham veri; {a.tekrar} tekrar, dönüşümlü"
    satirlar = []
    for taraf in ["önce", "sonra"]:
        tek = " / ".join(f"{k[1].get('TOPLAM', 0):.1f}" for k in sonuc[taraf])
        satirlar.append([bugun, "K1", "Z5", f"toplu iş toplam süre · {AYARLAR[taraf][1]}", kosul, a.tekrar,
                         round(ortalama[taraf]["TOPLAM"], 1), "s", f"{a.makine}; tek tek: {tek}"])
    yeni = not os.path.exists(OLCUM_DOSYASI) or os.path.getsize(OLCUM_DOSYASI) == 0
    with open(OLCUM_DOSYASI, "a", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        if yeni:
            w.writerow(["tarih", "kim", "bilesen", "olcum", "kosul", "tekrar", "deger", "birim", "not"])
        w.writerows(satirlar)
    print(f"\n{len(satirlar)} ölçüm {OLCUM_DOSYASI} dosyasına eklendi.")
else:
    print("\n(olcumler.csv'ye yazılmadı; yazmak için --kaydet ekleyin)")
