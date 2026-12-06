# -*- coding: utf-8 -*-
"""Z2 + Z4 ÖLÇÜMÜ — ham JSON ile Parquet'i (snappy, zstd, gzip) karşılaştırır.

Ne ölçer:
  1. Her biçimin S3'teki toplam boyutu, dosya sayısı ve ortalama dosya boyutu (Z2, Z4)
  2. Her kodekle Parquet yazma süresi
  3. Aynı analiz sorgusunun her biçimdeki süresi (--tekrar kez, ortalamasıyla)

Çalıştırma (önce toplu veri üretilmiş olmalı):
  docker compose exec spark spark-submit is/bicim_olcum.py --makine "16 GB RAM, Docker 5 GB" --kaydet

--kaydet verilirse sonuçlar kanit/olcumler.csv dosyasının sonuna eklenir.
Kodek kopyaları s3a://islenmis/iot_<kodek>/ altına yazılır; asıl Parquet (s3a://islenmis/iot/) toplu_is.py'nindir.
"""
import argparse, csv, datetime, os, statistics, time
from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--sablon", default="iot", choices=["iot"])
ap.add_argument("--tekrar", type=int, default=3, help="her sorgu kaç kez çalıştırılsın (varsayılan 3)")
ap.add_argument("--makine", default="belirtilmedi", help="ölçümün alındığı makine, olcumler.csv'ye yazılır")
ap.add_argument("--kaydet", action="store_true", help="sonuçları kanit/olcumler.csv'ye ekle")
a = ap.parse_args()

HAM = f"s3a://ham/{a.sablon}/"
KODEKLER = ["snappy", "zstd", "gzip"]
SEMA = "olay_zamani STRING, sensor_id STRING, bolge STRING, sicaklik DOUBLE, nem DOUBLE, titresim DOUBLE"
OLCUM_DOSYASI = "/kit/kanit/olcumler.csv"

spark = SparkSession.builder.appName("bicim-olcum").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
jvm, hconf = spark._jvm, spark._jsc.hadoopConfiguration()


def dosya_ozeti(yol, uzanti):
    """Klasördeki veri dosyalarının toplam boyutu (bayt) ve sayısı. _SUCCESS gibi işaret dosyaları sayılmaz."""
    p = jvm.org.apache.hadoop.fs.Path(yol)
    fs = p.getFileSystem(hconf)
    it = fs.listFiles(p, True)
    toplam = adet = 0
    while it.hasNext():
        f = it.next()
        if f.getPath().getName().endswith(uzanti):
            toplam += f.getLen()
            adet += 1
    return toplam, adet


def sure_olc(fonk):
    t0 = time.perf_counter()
    fonk()
    return time.perf_counter() - t0


def analiz_sorgusu(df, son_tarih):
    """Örnek analiz: son 7 günde bölge başına ortalama sıcaklık ve en yüksek titreşim."""
    return (df.filter(F.col("tarih") >= F.date_sub(F.lit(son_tarih), 6))
              .groupBy("bolge")
              .agg(F.avg("sicaklik").alias("ort_sicaklik"), F.max("titresim").alias("max_titresim")))


satirlar = []          # olcumler.csv'ye gidecek ölçümler
bugun = datetime.date.today().isoformat()


def kaydet(olcum, kosul, tekrar, deger, birim, not_=""):
    satirlar.append([bugun, "K1", "Z2", olcum, kosul, tekrar, deger, birim, f"{a.makine}; {not_}".strip("; ")])


# ── 1. Ham JSON ────────────────────────────────────────────────────────────
json_bayt, json_dosya = dosya_ozeti(HAM, ".jsonl")
ham = spark.read.schema(SEMA).json(HAM)          # tarih sütunu klasör adından (tarih=...) gelir
satir_sayisi = ham.count()
son_tarih = ham.agg(F.max("tarih")).first()[0]
kosul = f"{satir_sayisi:,}".replace(",", ".") + f" satır, {ham.select('tarih').distinct().count()} gün"
print(f"\nham JSON: {json_bayt/1e6:.1f} MB, {json_dosya} dosya, {kosul}")
kaydet("ham JSON toplam boyut", kosul, 1, round(json_bayt / 1e6, 1), "MB")
kaydet("ham JSON dosya sayısı", kosul, 1, json_dosya, "adet", f"ortalama {json_bayt/json_dosya/1e6:.1f} MB/dosya")

# ── 2. Her kodekle Parquet yaz ─────────────────────────────────────────────
sonuc = {"json": {"bayt": json_bayt, "dosya": json_dosya}}
for kodek in KODEKLER:
    hedef = f"s3a://islenmis/{a.sablon}_{kodek}/"
    yaz = lambda: (ham.write.mode("overwrite").option("compression", kodek)
                   .partitionBy("tarih").parquet(hedef))
    yazma_s = sure_olc(yaz)
    bayt, dosya = dosya_ozeti(hedef, ".parquet")
    sonuc[kodek] = {"bayt": bayt, "dosya": dosya, "yol": hedef, "yazma_s": yazma_s}
    print(f"Parquet {kodek:6s}: {bayt/1e6:7.1f} MB, {dosya} dosya, yazma {yazma_s:.1f} s")
    kaydet(f"Parquet {kodek} toplam boyut", kosul, 1, round(bayt / 1e6, 1), "MB",
           f"JSON'un %{100*bayt/json_bayt:.1f}'i")
    kaydet(f"Parquet {kodek} yazma süresi", kosul, 1, round(yazma_s, 1), "s",
           "ilk yazma JVM ısınmasını da içerir" if kodek == KODEKLER[0] else "")
    kaydet(f"Parquet {kodek} dosya sayısı", kosul, 1, dosya, "adet", f"ortalama {bayt/dosya/1e6:.2f} MB/dosya")

# ── 3. Aynı sorgu, her biçimde ─────────────────────────────────────────────
okuyucular = {"json": lambda: spark.read.schema(SEMA).json(HAM)}
for kodek in KODEKLER:
    okuyucular[kodek] = (lambda yol: (lambda: spark.read.parquet(yol)))(sonuc[kodek]["yol"])

sorgu_kosulu = f"son 7 gün, bölge başına ort. sıcaklık ve max titreşim; {kosul}"
print(f"\nSorgu: {sorgu_kosulu}  ({a.tekrar} tekrar)")
for ad, oku in okuyucular.items():
    analiz_sorgusu(oku(), son_tarih).collect()        # ısınma: ilk çalıştırma ölçüme girmez
    sureler = [sure_olc(lambda: analiz_sorgusu(oku(), son_tarih).collect()) for _ in range(a.tekrar)]
    ort = statistics.mean(sureler)
    sonuc[ad]["sorgu_s"] = ort
    print(f"  {ad:6s}: ortalama {ort:.2f} s   ({', '.join(f'{s:.2f}' for s in sureler)})")
    etiket = "JSON" if ad == "json" else f"Parquet {ad}"
    kaydet(f"{etiket} sorgu süresi", sorgu_kosulu, a.tekrar, round(ort, 2), "s",
           "tek tek: " + " / ".join(f"{s:.2f}" for s in sureler) + "; ilk ısınma çalıştırması hariç")

# ── 4. Özet tablo ──────────────────────────────────────────────────────────
print("\n| Biçim | Boyut (MB) | JSON'a oran | Dosya | Ort. dosya (MB) | Sorgu (s, ort.) |")
print("| --- | --- | --- | --- | --- | --- |")
for ad in ["json"] + KODEKLER:
    s = sonuc[ad]
    print(f"| {ad} | {s['bayt']/1e6:.1f} | %{100*s['bayt']/json_bayt:.1f} | {s['dosya']} | "
          f"{s['bayt']/s['dosya']/1e6:.2f} | {s['sorgu_s']:.2f} |")

if a.kaydet:
    yeni = not os.path.exists(OLCUM_DOSYASI) or os.path.getsize(OLCUM_DOSYASI) == 0
    with open(OLCUM_DOSYASI, "a", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        if yeni:
            w.writerow(["tarih", "kim", "bilesen", "olcum", "kosul", "tekrar", "deger", "birim", "not"])
        w.writerows(satirlar)
    print(f"\n{len(satirlar)} ölçüm {OLCUM_DOSYASI} dosyasına eklendi.")
else:
    print("\n(olcumler.csv'ye yazılmadı; yazmak için --kaydet ekleyin)")

spark.stop()
