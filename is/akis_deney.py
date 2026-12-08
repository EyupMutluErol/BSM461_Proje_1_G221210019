# -*- coding: utf-8 -*-
"""Z8 AKIŞ DENEYİ SAYACI — Kafka'daki olaylarla akış işinin çıktısını karşılaştırır.

Watermark deneyi, yeniden başlatma deneyi ve Kafka kırılma deneyinin (Z11) sayılarını bu betik çıkarır.
Her deneyden ÖNCE konu silinip yeniden oluşturulmalı (Kafka'da yalnızca o deneyin olayları olsun) ve
akış işi yeni bir --calisma adıyla başlatılmalı. Üretici bitip akış işi son olayları da işledikten sonra
(akış işi ekranında birkaç yığın "0 satır" görününce) çalıştırın; akış işi açık kalabilir.

  docker compose exec spark spark-submit is/akis_deney.py --calisma wm30-kart --gonderilen 14873 \\
      --deney "watermark 30 dk, kartın geç oranı (%1)" --kanit-dosya watermark-deneyi.txt \\
      --makine "<makine bilgisi>" --kaydet

--gonderilen: üreticinin en sonda yazdığı "✓ toplam N olay" sayısı (tekrarlar dahil değil).

Ölçülenler:
  Kafka'daki mesaj (tekrar dahil) ve tekil olay; bölüm başına mesaj (en dolu ÷ ortalama)
  üretici → Kafka kaybı  = gönderilen − Kafka'daki tekil olay
  akış kaybı             = Kafka'daki tekil olay − çıktıdaki tekil olay   (watermark'ı aşıp atılan)
  çıktıdaki tekrar       = çıktı satırı − çıktıdaki tekil olay            (0 olmalı: tam bir kez)
  geç olay               = Kafka'ya varış − olay_zamani ≥ 30 s olanlar; watermark'tan uzun gecikenler
  uyarı süresi           = Kafka'ya varış → uyarının S3'te kalıcı olduğu an (p50 / p95 / p99 / en çok)
"""
import argparse, csv, datetime, os
from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--calisma", required=True, help="akis_is.py'nin --calisma adı")
ap.add_argument("--gonderilen", type=int, default=None, help="üreticinin yazdığı toplam olay sayısı")
ap.add_argument("--deney", default="", help="deneyin kısa tanımı (kanıt dosyasına ve koşul sütununa yazılır)")
ap.add_argument("--kanit-dosya", default=None, help="kanit/ altında sonuçların EKLENECEĞİ dosya (ör. watermark-deneyi.txt)")
ap.add_argument("--uyari-siniri-s", type=float, default=5.0, help="kartın uyarı süresi (5 s)")
ap.add_argument("--makine", default=None)
ap.add_argument("--kaydet", action="store_true", help="sonuçları kanit/olcumler.csv'ye K2 / Z8 olarak ekle")
ap.add_argument("--bilesen", default="Z8", help="olcumler.csv'deki bileşen (Kafka kırılma deneyi için Z11)")
ap.add_argument("--kanit-dizin", default="/kit/kanit")
a = ap.parse_args()
if a.kaydet and not a.makine:
    ap.error("--kaydet için --makine \"...\" verin")

CIKTI = f"s3a://islenmis/akis/iot/{a.calisma}"
SEMA = "olay_zamani STRING, sensor_id STRING, bolge STRING, sicaklik DOUBLE, nem DOUBLE, titresim DOUBLE"
ALANLAR = ["olay_zamani", "sensor_id", "bolge", "sicaklik", "nem", "titresim"]

spark = SparkSession.builder.appName(f"akis-deney-{a.calisma}").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.session.timeZone", "UTC")

satirlar, metin = [], []


def yaz(s=""):
    print(s)
    metin.append(s)


def kayit(olcum, deger, birim, not_=""):
    satirlar.append((olcum, deger, birim, not_))


ayar = spark.read.parquet(f"{CIKTI}/_ayar/").first()
WM_S = ayar["watermark_dk"] * 60
yaz(f"=== Akış deneyi · çalışma '{a.calisma}' · {a.deney or '-'} ===")
yaz(f"ölçüm zamanı {datetime.datetime.now(datetime.timezone.utc):%Y-%m-%d %H:%M:%S} UTC · "
    f"watermark {ayar['watermark_dk']:g} dk · ilk başlangıç {ayar['ilk_baslangic']} UTC")

# ── Kafka'daki olaylar ─────────────────────────────────────────────────────
kafka = (spark.read.format("kafka")
         .option("kafka.bootstrap.servers", "kafka:29092").option("subscribe", "sensorler")
         .option("startingOffsets", "earliest").option("endingOffsets", "latest").load()
         .select(F.col("value").cast("string").alias("deger"), "partition", "offset",
                 F.col("timestamp").alias("kafka_zamani"))
         .withColumn("o", F.from_json("deger", SEMA))
         .withColumn("olay_zamani", F.to_timestamp("o.olay_zamani"))
         .withColumn("gecikme_s", F.col("kafka_zamani").cast("double") - F.col("olay_zamani").cast("double"))
         .cache())
k = kafka.agg(F.count("*").alias("mesaj"), F.countDistinct("deger").alias("tekil"),
              F.min("kafka_zamani").alias("ilk"), F.max("kafka_zamani").alias("son")).first()
if k["mesaj"] == 0:
    raise SystemExit("Kafka'daki 'sensorler' konusu boş.")
if k["ilk"] < ayar["ilk_baslangic"] - datetime.timedelta(minutes=2):
    yaz(f"⚠️  Kafka'da akış işinden önce gelmiş olaylar var (ilk {k['ilk']}). Konuyu her deneyden önce "
        f"yeniden oluşturmadıysanız sayılar başka deneylerle karışmış olabilir.")
tekil_kafka = kafka.dropDuplicates(["deger"])
g = tekil_kafka.agg(F.sum((F.col("gecikme_s") >= 30).cast("int")).alias("gec"),
                    F.sum((F.col("gecikme_s") > WM_S).cast("int")).alias("wm_asan"),
                    F.max("gecikme_s").alias("en_gec")).first()
bolumler = {r["partition"]: r["count"] for r in kafka.groupBy("partition").count().collect()}
ortalama = k["mesaj"] / len(bolumler)

yaz("\n[Kafka]")
yaz(f"  mesaj (tekrar dahil)     {k['mesaj']:>10,}")
yaz(f"  tekil olay               {k['tekil']:>10,}")
yaz(f"  üreticinin tekrarı       {k['mesaj'] - k['tekil']:>10,}")
yaz(f"  geç olay (≥30 s)         {g['gec']:>10,}   (%{100 * g['gec'] / k['tekil']:.2f}; en geç {g['en_gec'] / 60:.1f} dk)")
yaz(f"  gecikmesi > watermark    {g['wm_asan']:>10,}   (%{100 * g['wm_asan'] / k['tekil']:.3f})")
yaz(f"  bölüm başına mesaj       {dict(sorted(bolumler.items()))}  · en dolu/ort {max(bolumler.values()) / ortalama:.2f}")
kayit("Kafka mesaj (tekrar dahil)", k["mesaj"], "mesaj")
kayit("Kafka tekil olay", k["tekil"], "olay")
kayit("geç olay (varış − olay zamanı ≥ 30 s)", g["gec"], "olay", f"tekil olayın %{100 * g['gec'] / k['tekil']:.2f}'i")
kayit("gecikmesi watermark'tan uzun olay", g["wm_asan"], "olay", f"watermark {ayar['watermark_dk']:g} dk")
kayit("Kafka en dolu bölüm / ortalama", round(max(bolumler.values()) / ortalama, 3), "oran",
      f"{len(bolumler)} bölüm, anahtar sensor_id")

if a.gonderilen is not None:
    uretici_kayip = a.gonderilen - k["tekil"]
    yaz(f"  üreticinin gönderdiği    {a.gonderilen:>10,}   → Kafka'ya ulaşmayan {uretici_kayip:,} "
        f"(%{100 * uretici_kayip / a.gonderilen:.3f})")
    kayit("üreticinin gönderdiği olay", a.gonderilen, "olay", "üretici çıktısı, tekrar hariç")
    kayit("üretici → Kafka kaybı", uretici_kayip, "olay", f"%{100 * uretici_kayip / a.gonderilen:.3f}")

# ── Akış çıktısı ───────────────────────────────────────────────────────────
olaylar = spark.read.parquet(f"{CIKTI}/olaylar/").cache()
c = olaylar.agg(F.count("*").alias("satir"), F.countDistinct("batch_id").alias("yigin")).first()
c_tekil = olaylar.dropDuplicates(ALANLAR).count()
kayip = k["tekil"] - c_tekil
yaz("\n[Akış çıktısı · olaylar/]")
yaz(f"  satır                    {c['satir']:>10,}   ({c['yigin']} yığın)")
yaz(f"  tekil olay               {c_tekil:>10,}")
yaz(f"  çıktıdaki tekrar         {c['satir'] - c_tekil:>10,}   (0 ise her olay bir kez yazılmış)")
yaz(f"  sayıma girmeyen (kayıp)  {kayip:>10,}   (Kafka'daki tekil olayın %{100 * kayip / k['tekil']:.3f}'i;"
    f" kart sınırı %0.1)")
kayit("çıktı satırı", c["satir"], "satır", f"{c['yigin']} yığın")
kayit("çıktıdaki tekrar", c["satir"] - c_tekil, "satır", "0 = tam bir kez")
kayit("sayıma girmeyen olay (akış kaybı)", kayip, "olay", f"Kafka tekil olayın %{100 * kayip / k['tekil']:.3f}'i")
kayit("sayıma girmeyen olay oranı", round(100 * kayip / k["tekil"], 4), "%", "kart sınırı %0.1")

# İş yetişti mi? Her bölümde çıktıdaki en büyük ofset Kafka'dakine yakın olmalı.
son_kafka = {r["partition"]: r["m"] for r in kafka.groupBy("partition").agg(F.max("offset").alias("m")).collect()}
son_cikti = {r["kafka_bolum"]: r["m"] for r in olaylar.groupBy("kafka_bolum").agg(F.max("kafka_ofset").alias("m")).collect()}
geride = {b: son_kafka[b] - son_cikti.get(b, -1) for b in son_kafka if son_kafka[b] - son_cikti.get(b, -1) > 5}
if geride:
    yaz(f"  ⚠️  akış işi henüz yetişmemiş olabilir (bölüm: geride kalan ofset) {geride}; biraz bekleyip yeniden çalıştırın")

# Kaybolan olaylar gerçekten geç olanlar mı?
sol = tekil_kafka.select("o.*", "gecikme_s").withColumn("olay_zamani", F.to_timestamp("olay_zamani")).alias("k")
sag = olaylar.select(*ALANLAR).dropDuplicates(ALANLAR).alias("c")
esit = None                                    # kirli kayıtta boş alan var: null'ları da eşit say (<=>)
for alan in ALANLAR:
    e = F.col(f"k.{alan}").eqNullSafe(F.col(f"c.{alan}"))
    esit = e if esit is None else (esit & e)
kaybolan = sol.join(sag, esit, "left_anti")
kg = kaybolan.agg(F.count("*").alias("n"), F.sum((F.col("gecikme_s") >= 30).cast("int")).alias("gec"),
                  F.min("gecikme_s").alias("en_az")).first()
if kg["n"]:
    yaz(f"  kaybolanların {kg['gec'] or 0:,}'i geç olay; en kısa gecikme {(kg['en_az'] or 0) / 60:.1f} dk")

# ── Uyarı süresi (A1) ──────────────────────────────────────────────────────
try:
    u = spark.read.parquet(f"{CIKTI}/uyari_teslim/")
    q = u.agg(F.count("*").alias("n"),
              F.percentile_approx("gecikme_s", [0.5, 0.95, 0.99], 10000).alias("p"),
              F.max("gecikme_s").alias("en_cok"),
              F.sum((F.col("gecikme_s") > a.uyari_siniri_s).cast("int")).alias("asan")).first()
    yaz("\n[A1 uyarı süresi · Kafka'ya varış → S3'te kalıcı]")
    yaz(f"  uyarı {q['n']:,} · p50 {q['p'][0]:.2f} s · p95 {q['p'][1]:.2f} s · p99 {q['p'][2]:.2f} s · "
        f"en çok {q['en_cok']:.2f} s · {a.uyari_siniri_s:g} s'yi aşan {q['asan']:,}")
    kayit("uyarı süresi p50", round(q["p"][0], 3), "s", f"{q['n']} uyarı; Kafka'ya varış → S3'te kalıcı")
    kayit("uyarı süresi p99", round(q["p"][2], 3), "s", f"{q['n']} uyarı; sınır {a.uyari_siniri_s:g} s")
    kayit("uyarı süresi en çok", round(q["en_cok"], 3), "s", f"{q['n']} uyarı")
    kayit("uyarı süresi sınırı aşan", q["asan"], "uyarı", f"sınır {a.uyari_siniri_s:g} s")
except Exception as e:
    yaz(f"\n[A1 uyarı süresi] okunamadı ({type(e).__name__}): bu çalışmada uyarı oluşmamış olabilir")

# ── A1 pencere ve A2 susan sensör özetleri ─────────────────────────────────
try:
    a1 = spark.read.parquet(f"{CIKTI}/a1_pencere/")
    n = a1.filter("normal_disi").select("sensor_id").distinct().count()
    yaz(f"\n[A1 pencere] en az bir 10 dk'lık pencerede normal dışına çıkan sensör: {n}")
    kayit("A1 normal dışına çıkan sensör (en az bir pencerede)", n, "sensör")
except Exception:
    pass
try:
    sd = spark.read.parquet(f"{CIKTI}/sensor_durum/")
    susan = sd.filter(F.col("durum") == "sustu").select("sensor_id").distinct()
    ornek = [r[0] for r in susan.orderBy("sensor_id").limit(15).collect()]
    yaz(f"[A2] en az bir kontrolde 'sustu' görünen sensör: {susan.count()}  ({', '.join(ornek)})")
    kayit("A2 en az bir kez susan sensör", susan.count(), "sensör")
except Exception:
    pass

# ── Kaydet ─────────────────────────────────────────────────────────────────
if a.kanit_dosya:
    yol = os.path.join(a.kanit_dizin, a.kanit_dosya)
    with open(yol, "a", encoding="utf-8") as fh:
        fh.write("\n".join(metin) + "\n\n")
    print(f"\n→ {yol} dosyasına eklendi")
if a.kaydet:
    dosya = os.path.join(a.kanit_dizin, "olcumler.csv")
    kosul = f"akış, çalışma {a.calisma}" + (f", {a.deney}" if a.deney else "") + f", watermark {ayar['watermark_dk']:g} dk"
    with open(dosya, encoding="utf-8", newline="") as fh:
        var_olan = {(r["kim"], r["bilesen"], r["olcum"], r["kosul"]) for r in csv.DictReader(fh)}
    yeni = [r for r in satirlar if ("K2", a.bilesen, r[0], kosul) not in var_olan]
    bugun = datetime.date.today().isoformat()
    with open(dosya, "a", encoding="utf-8", newline="") as fh:
        w = csv.writer(fh, lineterminator="\n")
        for olcum, deger, birim, not_ in yeni:
            w.writerow([bugun, "K2", a.bilesen, olcum, kosul, 1, deger, birim,
                        f"{a.makine}; {not_}" if not_ else a.makine])
    print(f"{len(yeni)} satır {dosya} dosyasına eklendi ({len(satirlar) - len(yeni)} satır zaten vardı).")
spark.stop()
