"""G221210019 · IoT · Z1. Varsayılan kaynak kitin ham kovasıdır.

docker compose exec -T araclar python analiz/olcek.py --kaydet
python3 analiz/olcek.py --ham /yol/ham --kaydet  # aynı kova düzenindeki yerel kopya
"""
import argparse
import csv
import fcntl
import io
import random
import sys
from datetime import date, timedelta
from pathlib import Path

KOK = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(KOK / "araclar"))
from grup import senaryo, tohum
from uretici import uretec

GRUP = "G221210019"
CSV = KOK / "kanit/olcumler.csv"
HEDEF = 3_000_000
GUN = 14


def nesneler(ham):
    boyut = "boyut/iot/sensorler.csv"
    if ham:
        anahtarlar = [p.relative_to(ham).as_posix() for p in (ham / "iot").rglob("*.jsonl")]
        oku = lambda k: (ham / k).read_bytes()
    else:
        from ortak import s3
        istemci = s3()
        sayfalar = istemci.get_paginator("list_objects_v2").paginate(Bucket="ham", Prefix="iot/")
        anahtarlar = [o["Key"] for s in sayfalar for o in s.get("Contents", [])
                      if o["Key"].endswith(".jsonl")]

        def oku(k):
            govde = istemci.get_object(Bucket="ham", Key=k)["Body"]
            try:
                return govde.read()
            finally:
                govde.close()

    sensorler = uretec("iot", random.Random(tohum(GRUP)), GRUP).boyutlar["sensorler.csv"]
    if oku(boyut) != ("\n".join(sensorler) + "\n").encode("utf-8"):
        raise ValueError("Sensör boyut tablosu G221210019 üreticisiyle uyuşmuyor.")
    return sorted(anahtarlar), oku


def ham_olc(ham):
    anahtarlar, oku = nesneler(ham)
    gunler = {}
    bayt = 0
    for k in anahtarlar:
        yol = Path(k)
        if not yol.match("iot/tarih=*/parca-*.jsonl"):
            raise ValueError(f"Beklenmeyen JSONL yolu: {k}")
        gun = date.fromisoformat(yol.parent.name.split("=")[1])
        veri = oku(k)
        veri.decode("utf-8", errors="strict")
        if not veri.endswith(b"\n") or b"\r" in veri or b"\n\n" in veri or veri.startswith(b"\n"):
            raise ValueError(f"Kitin LF ile biten JSONL düzeniyle uyuşmuyor: {k}")
        gunler[gun] = gunler.get(gun, 0) + veri.count(b"\n")
        bayt += len(veri)
    if len(anahtarlar) != GUN or len(gunler) != GUN or max(gunler) - min(gunler) != timedelta(days=GUN-1):
        raise ValueError("14 ardışık gün ve her gün için bir ham dosya bekleniyor.")
    for i, gun in enumerate(sorted(gunler)):
        hedef = HEDEF // GUN + (HEDEF % GUN if i == GUN - 1 else 0)
        if gunler[gun] not in (hedef, hedef + 1):
            raise ValueError(f"{gun}: {gunler[gun]} satır günlük üretici kotasıyla uyuşmuyor.")
    return sum(gunler.values()), bayt, min(gunler), max(gunler)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--ham", type=Path, help="iot/ ve boyut/ içeren yerel ham dizini")
    ap.add_argument("--kaydet", action="store_true")
    a = ap.parse_args()
    adet, bayt, ilk, son = ham_olc(a.ham)
    ort = bayt / adet
    kaynak = "yerel ham" if a.ham else "s3://ham"
    kosul = f"{GRUP} iot, {ilk}..{son} UTC, 3000000 girdi, 14 dosyanın tamamı"
    print(f"{kosul} · {kaynak}")
    kart = senaryo(GRUP, "iot")
    hiz, tepe, saklama = kart["hiz"], kart["hiz"] * kart["tepe_carpan"], kart["saklama_gun"]
    with CSV.open(encoding="utf-8", newline="") as f:
        k1 = {r["olcum"]: float(r["deger"]) for r in csv.DictReader(f)
              if (r["kim"], r["bilesen"], r["kosul"], r["birim"]) ==
              ("K1", "Z2", "3.000.000 satır, 14 gün", "MB")}
    pq, ham = k1["Parquet zstd toplam boyut"], k1["ham JSON toplam boyut"]
    oran = pq / ham
    kaynak_k1 = f"K1/Z2, 3000000 satır, 14 gün, tarih bölümlü zstd, {pq}/{ham} MB"
    kayitlar = []

    def kayit(ad, deger, birim, not_, kapsam=kosul):
        kayitlar.append([date.today().isoformat(), "K3", "Z1", ad, kapsam, "1",
                         str(round(deger, 9)), birim, f"{kaynak}: {not_}"])

    kayit("ham JSON satır sayısı", adet, "satır", "Tüm fiziksel satırlar, tekrar ve kirli satırlar dahil")
    kayit("ham JSON toplam boyut", bayt, "B", "UTF-8, her satırın sonundaki 1 B LF dahil")
    kayit("ham JSON ortalama satır boyutu", ort, "B/satır", "Toplam UTF-8 baytı / fiziksel satır, LF dahil")
    print(f"{adet} satır · {bayt} B · {ort:.9f} B/satır (LF dahil)")
    print(f"zstd/JSON = {oran:.9f} ({kaynak_k1})")
    print("Ölçek | olay/gün | JSON GB/gün | JSON TB | zstd GB/gün | zstd TB | tepe MB/s")
    for katsayi in (1, 10, 100):
        olay = katsayi * hiz * 86400
        gb = olay * ort / 1e9
        tb = gb * saklama / 1000
        mb_s = katsayi * tepe * ort / 1e6
        print(f"{katsayi}× | {olay} | {gb:.6f} | {tb:.6f} | {gb*oran:.6f} | {tb*oran:.6f} | {mb_s:.6f}")
        kapsam = f"{kosul}, {katsayi}×"
        for ad, deger, birim, not_ in (
            ("günlük olay", olay, "olay/gün", f"{katsayi*hiz} olay/s × 86400 s"),
            ("günlük ham hacim", gb, "GB/gün", "JSONL, 10^9 B/GB"),
            ("ham saklama hacmi", tb, "TB", f"{saklama} gün, tek kopya, 10^12 B/TB"),
            ("günlük Parquet tahmini", gb*oran, "GB/gün", kaynak_k1),
            ("Parquet saklama tahmini", tb*oran, "TB", f"{saklama} gün, tek kopya, {kaynak_k1}"),
            ("tepe veri aktarımı", mb_s, "MB/s", f"{katsayi*tepe} olay/s, LF dahil, protokol ek yükü hariç"),
        ):
            kayit(ad, deger, birim, not_, kapsam)
    if a.kaydet:
        with CSV.open("a+", encoding="utf-8", newline="") as f:
            fcntl.flock(f, fcntl.LOCK_EX)
            f.seek(0)
            mevcut = {tuple(r[1:8]) for r in csv.reader(f)}
            yeni = [r for r in kayitlar if tuple(r[1:8]) not in mevcut]
            tampon = io.StringIO()
            csv.writer(tampon, lineterminator="\n").writerows(yeni)
            f.seek(0, 2)
            f.write(tampon.getvalue())
            f.flush()
        print(f"CSV: {len(yeni)} yeni satır")


if __name__ == "__main__":
    main()
