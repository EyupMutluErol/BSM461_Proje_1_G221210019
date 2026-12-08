# -*- coding: utf-8 -*-
"""Z3 SICAK NOKTA, TUZLAMA VE TEKRAR ÖLÇÜMÜ — ham IoT verisi (S3) üzerinde.

Çalıştırma (önce toplu veri üretilmiş olmalı, bkz. README):
  docker compose exec spark spark-submit is/sicak_nokta.py
  docker compose exec spark spark-submit is/sicak_nokta.py --makine "<makine bilgisi>" --kaydet

Ne ölçer:
  1. Aday bölüm anahtarları (sensor_id, bolge, tarih): anahtar sayısı, en büyük anahtarın toplamdaki payı,
     8 bölüme (Spark'ın hash bölümlemesi: pmod(hash(anahtar), 8)) dağıtınca en dolu bölüm ÷ ortalama.
  2. Aynı oran Kafka'nın varsayılan bölümleyicisiyle (murmur2(anahtar) % bölüm sayısı) birkaç bölüm sayısı için.
     Akışta anahtar sensor_id'dir; konunun bölüm sayısı seçimi (Z8) bu tabloya da dayanır.
  3. Tuzlama: en dengesiz anahtarlara tuz eklenir. Tuz sensor_id'den türetilir (rastgele değil), böylece
     aynı sensörün olayları yine aynı bölüme düşer ve sensör içindeki sıra korunur. Önce/sonra oranı yazılır.
  4. Tekrar ve idempotentlik: ham veride birebir aynı satır sayısı; sensör başına sayım, ortalama sıcaklık,
     en yüksek titreşim ve anomali sayısı tekrarlar ayıklanmadan ve ayıklanarak hesaplanır, kaç sensörün
     sonucunun değiştiği yazılır. (Sayım ve toplam tekrardan etkilenir; max/min etkilenmez.)

--kaydet sonuçları kanit/olcumler.csv'ye K2 / Z3 satırları olarak ekler. Aynı ölçüm (bileşen + ölçüm + koşul)
zaten varsa ikinci kez eklemez.
"""
import argparse, csv, datetime, os
from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--bolum", type=int, default=8, help="Spark hash bölümlemesindeki bölüm sayısı (varsayılan 8)")
ap.add_argument("--kafka-bolum", default="3,6,8,12", help="Kafka bölümleyici için denenecek bölüm sayıları")
ap.add_argument("--tuz", type=int, default=8, help="tuzlamada anahtar başına kaç alt anahtar (varsayılan 8)")
ap.add_argument("--makine", default=None, help="ölçümün alındığı makine; --kaydet ile zorunlu")
ap.add_argument("--kaydet", action="store_true", help="sonuçları kanit/olcumler.csv'ye ekle")
ap.add_argument("--kanit-dizin", default="/kit/kanit")
a = ap.parse_args()
if a.kaydet and not a.makine:
    ap.error("--kaydet için --makine \"<işlemci, RAM, Docker belleği, işletim sistemi>\" verin")

HAM = "s3a://ham/iot/"
SEMA = "olay_zamani STRING, sensor_id STRING, bolge STRING, sicaklik DOUBLE, nem DOUBLE, titresim DOUBLE"
ALANLAR = ["olay_zamani", "sensor_id", "bolge", "sicaklik", "nem", "titresim"]
ANAHTARLAR = ["sensor_id", "bolge", "tarih"]
ANOMALI_TITRESIM = 1.0
KAFKA_BOLUMLER = [int(x) for x in a.kafka_bolum.split(",") if x.strip()]

spark = SparkSession.builder.appName("z3-sicak-nokta").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.session.timeZone", "UTC")

satirlar = []          # olcumler.csv'ye gidecek: (olcum, kosul, deger, birim, not)


def kayit(olcum, kosul, deger, birim, not_=""):
    satirlar.append((olcum, kosul, deger, birim, not_))


def murmur2(veri):
    """Kafka'nın Utils.murmur2'si (Java'daki ile aynı sonuç; Kafka birim testindeki değerlerle denendi)."""
    m, n = 0x5BD1E995, len(veri)
    h = (0x9747B28C ^ n) & 0xFFFFFFFF
    for i in range(0, n - n % 4, 4):
        k = veri[i] | (veri[i + 1] << 8) | (veri[i + 2] << 16) | (veri[i + 3] << 24)
        k = (k * m) & 0xFFFFFFFF
        k ^= k >> 24
        k = (k * m) & 0xFFFFFFFF
        h = ((h * m) & 0xFFFFFFFF) ^ k
    i, e = n - n % 4, n % 4
    if e == 3:
        h ^= veri[i + 2] << 16
    if e >= 2:
        h ^= veri[i + 1] << 8
    if e >= 1:
        h ^= veri[i]
        h = (h * m) & 0xFFFFFFFF
    h ^= h >> 13
    h = (h * m) & 0xFFFFFFFF
    h ^= h >> 15
    return h


def kafka_bolumu(anahtar, bolum_sayisi):
    """Kafka varsayılan bölümleyicisi (anahtar varsa): toPositive(murmur2(anahtar)) % bölüm sayısı."""
    return (murmur2(anahtar.encode("utf-8")) & 0x7FFFFFFF) % bolum_sayisi


def bolum_orani(sayimlar, bolum_sayisi):
    """sayimlar: {bölüm no: olay}. En dolu bölüm ÷ ortalama (boş bölümler ortalamaya dahil) ve boş bölüm sayısı."""
    toplam = sum(sayimlar.values())
    ortalama = toplam / bolum_sayisi
    en_dolu = max(sayimlar.values()) if sayimlar else 0
    bos = bolum_sayisi - sum(1 for v in sayimlar.values() if v > 0)
    return en_dolu / ortalama if ortalama else 0.0, bos


print("\n== Z3 · sıcak nokta, tuzlama, tekrar · iot ==")
ham = spark.read.schema(SEMA).json(HAM)                   # tarih sütunu klasör adından (tarih=YYYY-MM-DD)
ham = ham.withColumn("tarih", F.col("tarih").cast("string")).cache()
toplam = ham.count()
print(f"  ham satır: {toplam:,}")
gunler = sorted(r["tarih"] for r in ham.select("tarih").distinct().collect())
KOSUL = f"ham JSON s3a://ham/iot/, {gunler[0]}..{gunler[-1]} UTC, " + f"{toplam:,} satır".replace(",", ".")

# ── 1. Aday anahtarlar: anahtar payı ve Spark hash bölümlemesi ──────────────
print(f"\n1) Aday anahtarlar · Spark hash bölümlemesi, {a.bolum} bölüm")
print(f"   {'anahtar':10s} {'anahtar sayısı':>14s} {'en büyük pay':>13s} {'ideal pay':>10s} "
      f"{'en dolu/ort':>12s} {'boş bölüm':>10s}")
oranlar = {}
for anahtar in ANAHTARLAR:
    dolu = ham.filter(F.col(anahtar).isNotNull())
    anahtar_sayim = dolu.groupBy(anahtar).count()
    n_anahtar = anahtar_sayim.count()
    en_buyuk = anahtar_sayim.agg(F.max("count")).first()[0]
    n_dolu = dolu.count()
    bolum_sayim = {r["b"]: r["count"] for r in
                   dolu.groupBy(F.pmod(F.hash(anahtar), F.lit(a.bolum)).alias("b")).count().collect()}
    oran, bos = bolum_orani(bolum_sayim, a.bolum)
    oranlar[anahtar] = oran
    print(f"   {anahtar:10s} {n_anahtar:14d} {100 * en_buyuk / n_dolu:12.2f}% {100 / n_anahtar:9.2f}% "
          f"{oran:12.2f} {bos:10d}")
    kayit(f"{anahtar} anahtar sayısı", KOSUL, n_anahtar, "adet")
    kayit(f"{anahtar} en büyük anahtar payı", KOSUL, round(100 * en_buyuk / n_dolu, 2), "%",
          f"ideal (eşit) pay %{100 / n_anahtar:.2f}; boş anahtarlı satırlar hariç")
    kayit(f"{anahtar} en dolu bölüm / ortalama · Spark hash", f"{KOSUL}, {a.bolum} bölüm", round(oran, 3), "oran",
          f"pmod(hash(anahtar), {a.bolum}); boş bölüm {bos}")

# ── 2. Kafka bölümleyicisi (murmur2) ───────────────────────────────────────
print("\n2) Kafka varsayılan bölümleyicisi · murmur2(anahtar) % bölüm sayısı")
kafka_anahtar_sayim = {}
for anahtar in ["sensor_id", "bolge"]:
    kafka_anahtar_sayim[anahtar] = {r[anahtar]: r["count"] for r in
                                    ham.filter(F.col(anahtar).isNotNull()).groupBy(anahtar).count().collect()}
for anahtar, sayim in kafka_anahtar_sayim.items():
    for p in KAFKA_BOLUMLER:
        bolum_sayim = {}
        for deger, adet in sayim.items():
            b = kafka_bolumu(deger, p)
            bolum_sayim[b] = bolum_sayim.get(b, 0) + adet
        oran, bos = bolum_orani(bolum_sayim, p)
        print(f"   anahtar {anahtar:10s} · {p:2d} bölüm · en dolu/ort {oran:5.2f} · boş bölüm {bos}")
        kayit(f"{anahtar} en dolu bölüm / ortalama · Kafka murmur2", f"{KOSUL}, {p} bölüm", round(oran, 3), "oran",
              f"Kafka varsayılan bölümleyicisi, betikte hesaplandı; boş bölüm {bos}")

# ── 3. Tuzlama: önce / sonra ───────────────────────────────────────────────
# Tuz sensor_id'den türetilir: aynı sensör hep aynı alt anahtara düşer, sensör içi sıra korunur.
# Toplama iki aşamada yapılır: önce (anahtar, tuz) ile kısmi, sonra anahtar ile son toplam.
print(f"\n3) Tuzlama · tuz = pmod(hash(sensor_id), {a.tuz}) · {a.bolum} bölüm")
tuz = F.pmod(F.hash("sensor_id"), F.lit(a.tuz)).cast("string")
for anahtar in ["bolge", "tarih"]:
    dolu = ham.filter(F.col(anahtar).isNotNull() & F.col("sensor_id").isNotNull())
    tuzlu = dolu.withColumn("tuzlu_anahtar", F.concat_ws("#", F.col(anahtar), tuz))
    bolum_sayim = {r["b"]: r["count"] for r in
                   tuzlu.groupBy(F.pmod(F.hash("tuzlu_anahtar"), F.lit(a.bolum)).alias("b")).count().collect()}
    sonra, bos = bolum_orani(bolum_sayim, a.bolum)
    print(f"   {anahtar:6s}: önce {oranlar[anahtar]:5.2f}  →  tuzlu {sonra:5.2f}  (boş bölüm {bos})")
    kayit(f"{anahtar} en dolu bölüm / ortalama · tuzlamadan sonra", f"{KOSUL}, {a.bolum} bölüm, tuz {a.tuz}",
          round(sonra, 3), "oran",
          f"anahtar#pmod(hash(sensor_id),{a.tuz}); önce {oranlar[anahtar]:.3f}; boş bölüm {bos}")

# Bileşik anahtar (bolge + sensor_id): çözüm seçeneği olarak ayrıca
bilesik = ham.filter(F.col("bolge").isNotNull() & F.col("sensor_id").isNotNull()) \
             .withColumn("k", F.concat_ws("#", "bolge", "sensor_id"))
bolum_sayim = {r["b"]: r["count"] for r in
               bilesik.groupBy(F.pmod(F.hash("k"), F.lit(a.bolum)).alias("b")).count().collect()}
oran_bilesik, bos = bolum_orani(bolum_sayim, a.bolum)
print(f"   bileşik bolge#sensor_id: {oran_bilesik:5.2f}  (boş bölüm {bos})")
kayit("bolge#sensor_id en dolu bölüm / ortalama · Spark hash", f"{KOSUL}, {a.bolum} bölüm", round(oran_bilesik, 3),
      "oran", f"bileşik anahtar; boş bölüm {bos}")

# ── 4. Tekrarlar ve idempotentlik ──────────────────────────────────────────
print("\n4) Tekrar eden olaylar ve sonuca etkisi")
tekil = ham.dropDuplicates(ALANLAR)
tekil_sayi = tekil.count()
tekrar = toplam - tekil_sayi
print(f"   birebir aynı fazladan satır: {tekrar:,}  (toplamın %{100 * tekrar / toplam:.3f}'i)")
kayit("birebir aynı fazladan satır (tekrar)", KOSUL, tekrar, "satır", "6 alanın hepsi aynı; dropDuplicates")


def sensor_ozet(df):
    return (df.filter(F.col("sensor_id").isNotNull())
              .groupBy("sensor_id")
              .agg(F.count("*").alias("sayim"),
                   F.avg("sicaklik").alias("ort_sicaklik"),
                   F.max("titresim").alias("max_titresim"),
                   F.sum((F.col("titresim") > ANOMALI_TITRESIM).cast("int")).alias("anomali")))


once, sonra = sensor_ozet(ham).alias("o"), sensor_ozet(tekil).alias("s")
fark = once.join(sonra, "sensor_id").select(
    "sensor_id",
    (F.col("o.sayim") != F.col("s.sayim")).cast("int").alias("sayim_degisti"),
    (F.abs(F.col("o.ort_sicaklik") - F.col("s.ort_sicaklik")) > 1e-9).cast("int").alias("ort_degisti"),
    (F.col("o.max_titresim") != F.col("s.max_titresim")).cast("int").alias("max_degisti"),
    (F.col("o.anomali") != F.col("s.anomali")).cast("int").alias("anomali_degisti"),
    F.abs(F.col("o.ort_sicaklik") - F.col("s.ort_sicaklik")).alias("ort_fark"),
    (F.col("o.sayim") - F.col("s.sayim")).alias("sayim_fark"))
f = fark.agg(F.count("*").alias("sensor"), F.sum("sayim_degisti").alias("sayim"),
             F.sum("ort_degisti").alias("ort"), F.sum("max_degisti").alias("max"),
             F.sum("anomali_degisti").alias("anomali"), F.max("ort_fark").alias("ort_fark"),
             F.max("sayim_fark").alias("sayim_fark")).first()
print(f"   {f['sensor']} sensörden sonucu tekrar yüzünden değişen:")
print(f"     olay sayısı        {f['sayim']:4d} sensör  (en büyük fark {f['sayim_fark']} olay)")
print(f"     ortalama sıcaklık  {f['ort']:4d} sensör  (en büyük fark {f['ort_fark']:.6f} °C)")
print(f"     en yüksek titreşim {f['max']:4d} sensör")
print(f"     anomali sayısı     {f['anomali']:4d} sensör")
kosul4 = f"{KOSUL}, sensör başına toplama, tekrar ayıklanmadan ve ayıklanarak"
kayit("tekrar yüzünden olay sayısı değişen sensör", kosul4, f["sayim"], "sensör",
      f"{f['sensor']} sensörden; en büyük fark {f['sayim_fark']} olay")
kayit("tekrar yüzünden ortalama sıcaklığı değişen sensör", kosul4, f["ort"], "sensör",
      f"en büyük fark {f['ort_fark']:.6f} °C")
kayit("tekrar yüzünden en yüksek titreşimi değişen sensör", kosul4, f["max"], "sensör", "max tekrardan etkilenmez")
kayit("tekrar yüzünden anomali sayısı değişen sensör", kosul4, f["anomali"], "sensör", f"titresim > {ANOMALI_TITRESIM}")

# ── Kaydet ─────────────────────────────────────────────────────────────────
if a.kaydet:
    dosya = os.path.join(a.kanit_dizin, "olcumler.csv")
    with open(dosya, encoding="utf-8", newline="") as fh:
        var_olan = {(r["kim"], r["bilesen"], r["olcum"], r["kosul"]) for r in csv.DictReader(fh)}
    bugun = datetime.date.today().isoformat()
    yeni = [r for r in satirlar if ("K2", "Z3", r[0], r[1]) not in var_olan]
    with open(dosya, "a", encoding="utf-8", newline="") as fh:
        w = csv.writer(fh, lineterminator="\n")
        for olcum, kosul, deger, birim, not_ in yeni:
            w.writerow([bugun, "K2", "Z3", olcum, kosul, 1, deger, birim,
                        f"{a.makine}; {not_}" if not_ else a.makine])
    print(f"\n{len(yeni)} satır {dosya} dosyasına eklendi ({len(satirlar) - len(yeni)} satır zaten vardı).")
else:
    print(f"\n({len(satirlar)} ölçüm satırı hazır; olcumler.csv'ye yazmak için --makine \"...\" --kaydet)")

ham.unpersist()
spark.stop()
