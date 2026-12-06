# -*- coding: utf-8 -*-
"""TOPLU HAT — ham JSON (S3) → temizleme → Parquet + Delta → sensorler.csv ile join → T1, T2.

Çalıştırma (önce toplu veri üretilmiş olmalı, bkz. README):
  docker compose exec spark spark-submit is/toplu_is.py
  docker compose exec spark spark-submit is/toplu_is.py --ui-bekle 120     # Spark UI ekran görüntüsü için
  docker compose exec spark python3 is/performans_olcum.py --karar onbellek   # performans kararı ölçümü

Sorular:
  T1  Bölge ve saate (Türkiye saati) göre günlük desen: ortalama sıcaklık, nem, titreşim, anomali sayısı
  T2  Sensör başına veri kaybı oranı ve anomali sıklığı; model ve kurulum yılıyla (sensorler.csv join)

Kararlar (gerekçeleri raporun 5. ve 7. bölümünde):
  - Şema elle verilir: çıkarım bütün JSON'u bir kez fazladan okur.
  - Kirli kayıt (eksik alan / boş değer) atılmaz, s3a://islenmis/iot_karantina/ altına ayrılır.
  - Birebir aynı olay (üreticinin tekrar gönderdiği) bir kez sayılır.
  - Anomali: titresim > ANOMALI_TITRESIM. Normal ölçümler 0,2 ± 0,05 civarında (bkz. --dagilim).
  - Performans kararı: temiz veri önbelleğe alınır. Sayım, Parquet ve Delta yazması aynı veriyi kullanır;
    önbellek yoksa ham JSON okuması ve tekrar ayıklama (shuffle) her biri için baştan yapılır.
"""
import argparse, time
from pyspark import StorageLevel
from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--sablon", default="iot", choices=["iot"])
ap.add_argument("--kodek", default="zstd", choices=["snappy", "zstd", "gzip"],
                help="Parquet sıkıştırması (Z2 ölçümüne göre seçildi)")
ap.add_argument("--yayin-kapali", action="store_true",
                help="broadcast join'i kapat (sort-merge join'e zorlar; performans kararı için)")
ap.add_argument("--onbellek-kapali", action="store_true",
                help="temiz veriyi önbelleğe alma (performans kararının 'önce' durumu)")
ap.add_argument("--explain-dosya", default="/kit/kanit/explain-1.txt", help="T2 planının yazılacağı dosya")
ap.add_argument("--dagilim", action="store_true", help="titreşim dağılımını yazdır (eşik seçimi için)")
ap.add_argument("--ui-bekle", type=int, default=0, help="iş bitince Spark UI açık kalsın diye kaç saniye beklensin")
a = ap.parse_args()

spark = SparkSession.builder.appName("toplu-iot").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.session.timeZone", "UTC")
if a.yayin_kapali:
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")

HAM = "s3a://ham/iot/"
BOYUT = "s3a://ham/boyut/iot/sensorler.csv"
PARQUET = "s3a://islenmis/iot/"
KARANTINA = "s3a://islenmis/iot_karantina/"
TABLO = "s3a://tablolar/iot"
T1_TABLO, T1_KUCUK = "s3a://tablolar/iot_bolge_saat", "s3a://islenmis/sonuc/t1/"
T2_TABLO, T2_KUCUK = "s3a://tablolar/iot_sensor_saglik", "s3a://islenmis/sonuc/t2/"

SEMA = "olay_zamani STRING, sensor_id STRING, bolge STRING, sicaklik DOUBLE, nem DOUBLE, titresim DOUBLE"
ALANLAR = ["olay_zamani", "sensor_id", "bolge", "sicaklik", "nem", "titresim"]
ANOMALI_TITRESIM = 1.0
sureler = {}


def adim(ad):
    """Her aşamanın süresini ölçmek için: with adim('...'):"""
    class _A:
        def __enter__(self):
            self.t0 = time.perf_counter()
        def __exit__(self, *_):
            sureler[ad] = time.perf_counter() - self.t0
            print(f"  [{sureler[ad]:6.1f} s] {ad}")
    return _A()


print(f"\n== TOPLU HAT · iot ==  (önbellek {'KAPALI' if a.onbellek_kapali else 'açık'}, "
      f"broadcast {'KAPALI' if a.yayin_kapali else 'açık'})")

# ── 1. Ham veriyi oku ──────────────────────────────────────────────────────
with adim("1 ham JSON okuma"):
    ham = spark.read.schema(SEMA).json(HAM)            # tarih sütunu klasör adından (tarih=YYYY-MM-DD)
    ham_sayi = ham.count()
print(f"  ham satır: {ham_sayi:,}")

# ── 2. Temizle: kirli kayıtları ayır, tekrarları ayıkla ────────────────────
with adim("2 temizleme"):
    kirli_kosul = None
    for alan in ALANLAR:
        k = F.col(alan).isNull()
        kirli_kosul = k if kirli_kosul is None else (kirli_kosul | k)
    ham = ham.withColumn("kirli", kirli_kosul)
    kirli = ham.filter("kirli").drop("kirli")
    saglam = ham.filter(~F.col("kirli")).drop("kirli")

    kirli.write.mode("overwrite").parquet(KARANTINA)
    kirli_sayi = spark.read.parquet(KARANTINA).count()
    alan_bazinda = kirli.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in ALANLAR]).first()

    temiz = (saglam.dropDuplicates(ALANLAR)
                   .withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
                   .withColumn("saat_tr", F.hour(F.from_utc_timestamp("olay_zamani", "Europe/Istanbul"))))
    if not a.onbellek_kapali:
        temiz = temiz.persist(StorageLevel.MEMORY_AND_DISK)   # sayım bu önbelleği doldurur
    temiz_sayi = temiz.count()
tekrar_sayi = ham_sayi - kirli_sayi - temiz_sayi
print(f"  kirli (karantinaya): {kirli_sayi:,}   alan başına boş/eksik: {alan_bazinda.asDict()}")
print(f"  tekrar (ayıklandı):  {tekrar_sayi:,}")
print(f"  temiz satır:         {temiz_sayi:,}")

if a.dagilim:
    print("  titreşim yüzdelikleri (p50, p99, p99.9, max):",
          temiz.approxQuantile("titresim", [0.5, 0.99, 0.999, 1.0], 0.0001))

# ── 3. Parquet ve Delta olarak yaz ─────────────────────────────────────────
with adim(f"3 Parquet yazma ({a.kodek})"):
    temiz.write.mode("overwrite").option("compression", a.kodek).partitionBy("tarih").parquet(PARQUET)
with adim("4 Delta yazma"):
    temiz.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
         .partitionBy("tarih").save(TABLO)
temiz.unpersist()

olaylar = spark.read.format("delta").load(TABLO)
sensorler = spark.read.option("header", True).option("inferSchema", True).csv(BOYUT)

# ── 4. T1: bölge × saat deseni ─────────────────────────────────────────────
t1 = (olaylar.withColumn("anomali", (F.col("titresim") > ANOMALI_TITRESIM).cast("int"))
             .groupBy("bolge", "saat_tr")
             .agg(F.count("*").alias("olay"),
                  F.round(F.avg("sicaklik"), 2).alias("ort_sicaklik"),
                  F.round(F.avg("nem"), 2).alias("ort_nem"),
                  F.round(F.avg("titresim"), 4).alias("ort_titresim"),
                  F.sum("anomali").alias("anomali"))
             .orderBy("bolge", "saat_tr"))
with adim("5 T1 hesap + yazma"):
    t1.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(T1_TABLO)
    spark.read.format("delta").load(T1_TABLO).coalesce(1).write.mode("overwrite").parquet(T1_KUCUK)

# ── 5. T2: sensör sağlığı (boyut tablosuyla join) ──────────────────────────
gun_sayisi = olaylar.select("tarih").distinct().count()
sensor_ozet = (olaylar.withColumn("anomali", (F.col("titresim") > ANOMALI_TITRESIM).cast("int"))
                      .groupBy("sensor_id")
                      .agg(F.count("*").alias("olay"), F.sum("anomali").alias("anomali")))
t2 = (sensor_ozet.join(sensorler, "sensor_id")
                 .withColumn("anomali_orani", F.round(F.col("anomali") / F.col("olay"), 5))
                 .select("sensor_id", "bolge", "model", "kurulum_yili", "olay", "anomali", "anomali_orani"))
# veri kaybı: sensör seçimi düzgün dağılımlı, yani kayıpsız bir sensör ortanca kadar olay üretir
ortanca = t2.approxQuantile("olay", [0.5], 0.0)[0]
t2 = t2.withColumn("kayip_orani", F.round(F.greatest(F.lit(0.0), 1 - F.col("olay") / F.lit(ortanca)), 4))

t2_plan = t2._jdf.queryExecution().explainString(
    spark._jvm.org.apache.spark.sql.execution.ExplainMode.fromString("formatted"))
with open(a.explain_dosya, "w", encoding="utf-8") as f:
    f.write(f"# T2 planı · broadcast {'KAPALI' if a.yayin_kapali else 'açık (varsayılan)'}\n")
    f.write(t2_plan)
print(f"  T2 planı → {a.explain_dosya}  (join stratejisi: "
      f"{'BroadcastHashJoin' if 'BroadcastHashJoin' in t2_plan else 'SortMergeJoin' if 'SortMergeJoin' in t2_plan else '?'})")

with adim("6 T2 hesap + yazma (join)"):
    t2.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(T2_TABLO)
    spark.read.format("delta").load(T2_TABLO).coalesce(1).write.mode("overwrite").parquet(T2_KUCUK)

# ── 6. Özet ────────────────────────────────────────────────────────────────
t2_son = spark.read.format("delta").load(T2_TABLO)
print(f"\n  {gun_sayisi} gün · ortanca sensör {ortanca:,.0f} olay")
print("  en çok veri kaybeden sensörler:")
t2_son.orderBy(F.desc("kayip_orani")).show(5, truncate=False)
print("  anomali oranı en yüksek sensörler:")
t2_son.orderBy(F.desc("anomali_orani")).show(5, truncate=False)
print("  modele göre:")
t2_son.groupBy("model").agg(F.count("*").alias("sensor"), F.sum("anomali").alias("anomali"),
                            F.round(F.avg("kayip_orani"), 4).alias("ort_kayip")).orderBy("model").show()

print("Delta sürümleri (olaylar):")
spark.sql(f"DESCRIBE HISTORY delta.`{TABLO}`").select("version", "timestamp", "operation").show(truncate=False)

print("Süreler:")
for ad, s in sureler.items():
    print(f"  {ad:32s} {s:6.1f} s")
print(f"  {'TOPLAM':32s} {sum(sureler.values()):6.1f} s")

if a.ui_bekle:
    print(f"\nSpark UI açık: http://localhost:4040  ({a.ui_bekle} s bekleniyor)")
    time.sleep(a.ui_bekle)
spark.stop()
