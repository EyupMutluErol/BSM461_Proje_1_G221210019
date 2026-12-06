# -*- coding: utf-8 -*-
"""Z7 DELTA DENEYİ — iki sürüm, zaman yolculuğu ve yarıda kesilen yazma (Delta ↔ çıplak Parquet).

Önce toplu_is.py çalışmış olmalı (temiz veri s3a://tablolar/iot tablosundan okunur).
Deney ana tablolara dokunmaz; kendi kopyalarında çalışır:
  Delta:   s3a://tablolar/iot_deney
  Parquet: s3a://islenmis/iot_deney_parquet/

Dört aşama, sırayla:
  1) hazirla  sürüm 0 = ilk 13 gün (overwrite), sürüm 1 = 14. gün eklenir (append) → DESCRIBE HISTORY,
              versionAsOf 0 ile eski sürüm okunur. Aynı 14 gün çıplak Parquet klasörüne de yazılır.
  2) yaz --bicim delta     bütün veriyi ham JSON'dan yeniden işleyip tablonun üstüne yazar. Yazarken Ctrl+C!
  3) yaz --bicim parquet   aynısı çıplak Parquet klasörüne.                               Yazarken Ctrl+C!
  4) kontrol  iki hedefi okur: kaç satır var, okunabiliyor mu, klasörde ne kaldı.

  docker compose exec spark spark-submit is/delta_deney.py hazirla
  docker compose exec spark spark-submit is/delta_deney.py yaz --bicim delta      # "YAZMA BAŞLADI" görünce Ctrl+C
  docker compose exec spark spark-submit is/delta_deney.py yaz --bicim parquet    # "YAZMA BAŞLADI" görünce Ctrl+C
  docker compose exec spark spark-submit is/delta_deney.py kontrol

Ctrl+C'yi elle basmak yerine --kes-sn 8 verilirse iş, yazma başladıktan 8 saniye sonra kendi süreç grubuna
SIGINT gönderir (terminalde Ctrl+C'nin yaptığının aynısı).
Her aşama çıktısını kanit/kirilma-deneyi-delta.txt dosyasına da ekler (hazirla dosyayı baştan açar).
"""
import argparse, datetime, os, signal, threading, time
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.utils import AnalysisException

ap = argparse.ArgumentParser()
ap.add_argument("asama", choices=["hazirla", "yaz", "kontrol"])
ap.add_argument("--bicim", choices=["delta", "parquet"], help="yaz aşamasında hedef")
ap.add_argument("--kes-sn", type=float, default=0, help="yazma başladıktan kaç saniye sonra kendini kessin (0 = elle Ctrl+C)")
ap.add_argument("--gunluk", default="/kit/kanit/kirilma-deneyi-delta.txt", help="deney günlüğünün yazılacağı dosya")
a = ap.parse_args()
if a.asama == "yaz" and not a.bicim:
    ap.error("yaz aşaması için --bicim delta ya da --bicim parquet verin")

KAYNAK = "s3a://tablolar/iot"
HAM = "s3a://ham/iot/"
DELTA = "s3a://tablolar/iot_deney"
PARQUET = "s3a://islenmis/iot_deney_parquet/"
SEMA = "olay_zamani STRING, sensor_id STRING, bolge STRING, sicaklik DOUBLE, nem DOUBLE, titresim DOUBLE"
ALANLAR = ["olay_zamani", "sensor_id", "bolge", "sicaklik", "nem", "titresim"]

spark = SparkSession.builder.appName(f"delta-deney-{a.asama}").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
spark.conf.set("spark.sql.session.timeZone", "UTC")
jvm, hconf = spark._jvm, spark._jsc.hadoopConfiguration()

if a.asama == "hazirla":
    os.makedirs(os.path.dirname(a.gunluk), exist_ok=True)
    open(a.gunluk, "w", encoding="utf-8").close()


def yaz_gunluk(metin=""):
    """Hem ekrana hem deney günlüğüne yazar."""
    print(metin, flush=True)
    with open(a.gunluk, "a", encoding="utf-8") as f:
        f.write(metin + "\n")


def saat():
    return datetime.datetime.now().strftime("%H:%M:%S")


def tablo_metni(df, n=20):
    return df._jdf.showString(n, 0, False)


def dosyalar(yol):
    """Klasördeki .parquet dosyaları (Delta günlüğü hariç) ve _temporary var mı."""
    p = jvm.org.apache.hadoop.fs.Path(yol)
    fs = p.getFileSystem(hconf)
    if not fs.exists(p):
        return None, False
    it = fs.listFiles(p, True)
    adet, gecici = 0, False
    while it.hasNext():
        yol_s = it.next().getPath().toString()
        gecici = gecici or "/_temporary/" in yol_s
        if yol_s.endswith(".parquet") and "/_delta_log/" not in yol_s:
            adet += 1
    return adet, gecici


def temiz_ham():
    """toplu_is.py'deki temizlemenin aynısı: boş alanlı kayıtlar ve tekrarlar dışarıda."""
    ham = spark.read.schema(SEMA).json(HAM)
    kosul = None
    for alan in ALANLAR:
        k = F.col(alan).isNull()
        kosul = k if kosul is None else (kosul | k)
    return (ham.filter(~kosul).dropDuplicates(ALANLAR)
               .withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
               .withColumn("saat_tr", F.hour(F.from_utc_timestamp("olay_zamani", "Europe/Istanbul"))))


# ── 1. hazırla: iki sürüm, zaman yolculuğu ─────────────────────────────────
if a.asama == "hazirla":
    yaz_gunluk(f"# Z7 Delta deneyi · {datetime.date.today().isoformat()}")
    kaynak = spark.read.format("delta").load(KAYNAK)
    gunler = [r[0] for r in kaynak.select("tarih").distinct().orderBy("tarih").collect()]
    son_gun = gunler[-1]
    ilk, yeni = kaynak.filter(F.col("tarih") < F.lit(son_gun)), kaynak.filter(F.col("tarih") == F.lit(son_gun))

    yaz_gunluk(f"\n## 1. hazırla ({saat()})")
    ilk.write.format("delta").mode("overwrite").option("overwriteSchema", "true").partitionBy("tarih").save(DELTA)
    yaz_gunluk(f"sürüm 0: ilk {len(gunler) - 1} gün yazıldı (overwrite), {gunler[0]} … {gunler[-2]}")
    yeni.write.format("delta").mode("append").save(DELTA)
    yaz_gunluk(f"sürüm 1: yeni gün {son_gun} eklendi (append)")

    yaz_gunluk("\nDESCRIBE HISTORY:")
    yaz_gunluk(tablo_metni(spark.sql(f"DESCRIBE HISTORY delta.`{DELTA}`")
                           .select("version", "timestamp", "operation",
                                   F.col("operationMetrics.numOutputRows").alias("yazilan_satir"))
                           .orderBy("version")))

    s0 = spark.read.format("delta").option("versionAsOf", 0).load(DELTA)
    s1 = spark.read.format("delta").load(DELTA)
    n0, n1 = s0.count(), s1.count()
    yaz_gunluk("Zaman yolculuğu:")
    yaz_gunluk(f"  versionAsOf 0 → {n0:,} satır, {s0.select('tarih').distinct().count()} gün")
    yaz_gunluk(f"  güncel (sürüm 1) → {n1:,} satır, {s1.select('tarih').distinct().count()} gün")
    yaz_gunluk(f"  fark = {n1 - n0:,} satır = eklenen günün satırı ({yeni.count():,})")

    s1.write.mode("overwrite").partitionBy("tarih").parquet(PARQUET)
    adet, _ = dosyalar(PARQUET)
    yaz_gunluk(f"\nÇıplak Parquet kopyası: {PARQUET} · {spark.read.parquet(PARQUET).count():,} satır, {adet} dosya")
    yaz_gunluk("Şimdi yazmaları yarıda kesin: yaz --bicim delta, sonra yaz --bicim parquet.")

# ── 2. yaz: yarıda kesilecek büyük yazma ───────────────────────────────────
elif a.asama == "yaz":
    hedef = DELTA if a.bicim == "delta" else PARQUET
    once = None
    if a.bicim == "delta":
        once = spark.sql(f"DESCRIBE HISTORY delta.`{DELTA}`").agg(F.max("version")).first()[0]
    yaz_gunluk(f"\n## 2. yaz · {a.bicim} ({saat()})")
    yaz_gunluk(f"hedef {hedef} · yazmadan önce: "
               + (f"son sürüm {once}" if once is not None else f"{dosyalar(PARQUET)[0]} parquet dosyası"))
    df = temiz_ham()
    if a.kes_sn:
        def kes():
            yaz_gunluk(f"{saat()} → SIGINT (Ctrl+C) gönderildi, yazma başladıktan {a.kes_sn:g} s sonra")
            os.killpg(os.getpgid(0), signal.SIGINT)
        threading.Timer(a.kes_sn, kes).start()
    yaz_gunluk(f"{saat()} YAZMA BAŞLADI (overwrite, ham JSON'dan yeniden işleniyor)"
               + ("" if a.kes_sn else " → şimdi Ctrl+C'ye basın"))
    t0 = time.perf_counter()
    try:
        if a.bicim == "delta":
            df.write.format("delta").mode("overwrite").partitionBy("tarih").save(DELTA)
        else:
            df.write.mode("overwrite").partitionBy("tarih").parquet(PARQUET)
        yaz_gunluk(f"{saat()} yazma KESİLMEDEN bitti ({time.perf_counter() - t0:.1f} s). Deney için daha erken kesin.")
    except BaseException as h:
        yaz_gunluk(f"{saat()} yazma kesildi ({time.perf_counter() - t0:.1f} s sonra): {type(h).__name__}")
        raise

# ── 3. kontrol: iki hedef ne durumda? ──────────────────────────────────────
else:
    yaz_gunluk(f"\n## 3. kontrol ({saat()})")
    yaz_gunluk("Delta tablosu:")
    yaz_gunluk(tablo_metni(spark.sql(f"DESCRIBE HISTORY delta.`{DELTA}`")
                           .select("version", "timestamp", "operation").orderBy("version")))
    d = spark.read.format("delta").load(DELTA)
    klasor, _ = dosyalar(DELTA)
    tablodaki = len(d.inputFiles())
    yaz_gunluk(f"  okunabildi: {d.count():,} satır, {d.select('tarih').distinct().count()} gün")
    artik = klasor - tablodaki
    yaz_gunluk(f"  klasörde {klasor} parquet dosyası; tablonun güncel sürümü bunların {tablodaki} tanesini kullanıyor")
    yaz_gunluk(f"  → {artik} dosya yarım kalan yazmadan artakaldı; _delta_log'da kayıtları olmadığı için okunmuyor"
               if artik else "  → yarım kalan yazma klasöre dosya bırakmamış (kesildiğinde henüz dosya yazılmamıştı)")

    yaz_gunluk("\nÇıplak Parquet klasörü:")
    adet, gecici = dosyalar(PARQUET)
    if adet is None:
        yaz_gunluk("  klasör YOK: overwrite eski veriyi yazmadan önce sildi, yeni veri de tamamlanmadı")
    else:
        yaz_gunluk(f"  klasörde {adet} parquet dosyası" + (", _temporary klasörü duruyor" if gecici else ""))
    try:
        p = spark.read.parquet(PARQUET)
        yaz_gunluk(f"  okunabildi: {p.count():,} satır, {p.select('tarih').distinct().count()} gün")
    except AnalysisException as h:
        yaz_gunluk(f"  OKUNAMADI: {str(h).splitlines()[0][:200]}")
    yaz_gunluk(f"\nGünlük: {a.gunluk}")

spark.stop()
