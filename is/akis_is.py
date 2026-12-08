# -*- coding: utf-8 -*-
"""AKIŞ HATTI (Z8) — Kafka "sensorler" → Spark Structured Streaming → S3 (s3a://islenmis/akis/iot/).

Çalıştırma (iki ayrı terminal; ÖNCE akış işi, "hazır" yazınca üretici):
  docker compose exec spark spark-submit is/akis_is.py --calisma deneme
  docker compose exec araclar python araclar/uretici.py --grup G221210019 --sablon iot --hiz 50

Sorular (eşik toplu hatla aynı: titresim > 1.0 anomali):
  A1  Son 10 dakikada hangi sensör normalin dışına çıktı?
  A2  Hangi sensör sustu (son N dakikada hiç olay göndermedi)?

Üç sorgu aynı Kafka konusunu okur, her biri kendi checkpoint'iyle:
  ana     ayrıştırma → tekrar ayıklama (dropDuplicatesWithinWatermark) → her mikro-yığında
          olaylar/ (bütün olaylar, deney sayımı ve servis için) ve uyarilar/ (titresim > 1.0) yazılır.
          Uyarı durumsuzdur: pencerenin kapanmasını beklemez, olay gelince 2 s'lik tetikte yazılır.
          Uyarı gecikmesi (yazma anı − Kafka'ya varış anı) her satırda tutulur; akis_deney.py ölçer.
  a1      Kayan pencere (10 dk boyut, 1 dk kayma) × sensor_id: olay, anomali sayısı, en yüksek titreşim.
          update kipi: pencere kapanmadan ara sonuç her tetikte yazılır; watermark yalnızca durumun ne zaman
          silineceğini ve hangi geç olayın atılacağını belirler.
  a2      sensor_id başına son görülme zamanı (durumda en çok 200 sensör). Her tetikte 200 sensörün tam
          listesi (sensorler.csv) ile birleştirilir: son N dk'da olayı olmayan sensör "sustu" işaretlenir.

Teslim garantisi: her sorgu checkpoint'te (Kafka ofsetleri + durum) kaldığı yeri tutar; yarıda kalan
mikro-yığın yeniden başlatınca AYNI batch_id ve AYNI ofsetlerle yeniden çalışır. foreachBatch her yığını
.../batch_id=<n>/ klasörüne overwrite ile yazar; yeniden yazmak aynı sonucu verir (idempotent yazma).
Checkpoint + tekrar oynatılabilir kaynak + idempotent yazma = çıktıda tam bir kez (her olay bir kez).
Üreticinin iki kez gönderdiği olaylar ayrıca dropDuplicatesWithinWatermark ile ayıklanır.

Çıktı yolları (<c> = --calisma; her deney kendi adıyla, birbirine karışmaz):
  s3a://islenmis/akis/iot/<c>/olaylar/  uyarilar/  uyari_teslim/  a1_pencere/  sensor_durum/  _ayar/
  s3a://islenmis/_checkpoint/iot/<c>/<sorgu>/
"""
import argparse, time
from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--sablon", default="iot", choices=["iot"])
ap.add_argument("--calisma", default="ana", help="çalışma (deney) adı: çıktı ve checkpoint klasörü")
ap.add_argument("--cikti", default="s3", choices=["s3", "konsol"],
                help="s3: s3a://islenmis/akis/iot/<calisma>/ · konsol: yalnızca ekrana (geliştirme için)")
ap.add_argument("--watermark-dk", type=float, default=30.0,
                help="watermark süresi, dakika (varsayılan 30: kart %%1 geç olay, en fazla 30 dk geç diyor)")
ap.add_argument("--sessizlik-dk", type=float, default=2.0, help="A2: kaç dakika olay gelmezse 'sustu' (varsayılan 2)")
ap.add_argument("--uyari-tetik-s", type=int, default=2, help="ana sorgunun tetikleme aralığı (uyarı süresi 5 s)")
ap.add_argument("--tetik-s", type=int, default=10, help="a1 ve a2 sorgularının tetikleme aralığı")
ap.add_argument("--sorgular", default="ana,a1,a2", help="çalıştırılacak sorgular (ör. yalnızca 'ana')")
ap.add_argument("--sure", type=int, default=0, help="kaç saniye sonra kendiliğinden dursun (0 = Ctrl+C'ye kadar)")
ap.add_argument("--baslangic", default="earliest", choices=["earliest", "latest"],
                help="İLK çalıştırmada Kafka'nın neresinden okunsun; sonraki başlatmalarda checkpoint geçerlidir")
a = ap.parse_args()

KONU, ANAHTAR = "sensorler", "sensor_id"
SEMA = "olay_zamani STRING, sensor_id STRING, bolge STRING, sicaklik DOUBLE, nem DOUBLE, titresim DOUBLE"
ALANLAR = ["olay_zamani", "sensor_id", "bolge", "sicaklik", "nem", "titresim"]
ANOMALI_TITRESIM = 1.0
CIKTI = f"s3a://islenmis/akis/iot/{a.calisma}"
CHECKPOINT = f"s3a://islenmis/_checkpoint/iot/{a.calisma}"
BOYUT = "s3a://ham/boyut/iot/sensorler.csv"
WM = f"{int(a.watermark_dk * 60)} seconds"
SORGULAR = {s.strip() for s in a.sorgular.split(",") if s.strip()}

spark = SparkSession.builder.appName(f"akis-iot-{a.calisma}").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.session.timeZone", "UTC")

# ── 0. Çalışma ayarları (akis_deney.py okur) ───────────────────────────────
if a.cikti == "s3":
    try:
        eski = spark.read.parquet(f"{CIKTI}/_ayar/").first()
    except Exception:
        eski = None
    if eski is None:
        spark.createDataFrame([(a.calisma, a.watermark_dk, a.sessizlik_dk, a.uyari_tetik_s)],
                              "calisma STRING, watermark_dk DOUBLE, sessizlik_dk DOUBLE, uyari_tetik_s INT") \
             .withColumn("ilk_baslangic", F.current_timestamp()) \
             .coalesce(1).write.mode("overwrite").parquet(f"{CIKTI}/_ayar/")
    elif eski["watermark_dk"] != a.watermark_dk:
        raise SystemExit(f"Bu çalışma {eski['watermark_dk']} dk watermark ile başlatılmış. Aynı checkpoint'le "
                         f"farklı ayar karışık sonuç verir: aynı ayarla başlatın ya da yeni --calisma adı verin.")
    else:
        print(f"↻ '{a.calisma}' çalışması checkpoint'ten devam ediyor (ilk başlangıç {eski['ilk_baslangic']} UTC)")

# ── 1. Kafka'dan oku ve ayrıştır ───────────────────────────────────────────
# startingOffsets yalnızca checkpoint YOKKEN geçerlidir. Deneylerde konu her deneyden önce yeniden
# oluşturulduğu için "earliest" akış işi başlamadan gönderilen olayları da kaçırmaz. Yeniden başlatmada
# Spark checkpoint'teki ofsetten devam eder: kapalıyken Kafka'da biriken olaylar kaybolmaz.
def kafka_oku():
    ham = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", "kafka:29092")
           .option("subscribe", KONU)
           .option("startingOffsets", a.baslangic)
           .option("failOnDataLoss", "true")          # ofset kaybolduysa sessizce atlama, dur
           .load())
    return (ham.select(F.from_json(F.col("value").cast("string"), SEMA).alias("o"),
                       F.col("timestamp").alias("kafka_zamani"),          # olayın Kafka'ya vardığı an
                       F.col("partition").alias("kafka_bolum"), F.col("offset").alias("kafka_ofset"))
               .select("o.*", "kafka_zamani", "kafka_bolum", "kafka_ofset")
               .withColumn("olay_zamani", F.to_timestamp("olay_zamani"))   # olayın gerçekte olduğu an
               .filter(F.col("olay_zamani").isNotNull()))                 # zamanı okunamayan olay pencereye giremez


def kirli_kosul():
    k = None
    for alan in ALANLAR:
        k = F.col(alan).isNull() if k is None else (k | F.col(alan).isNull())
    return k


def yigin_yaz(df, ad, batch_id):
    """Mikro-yığını kendi batch_id klasörüne overwrite ile yazar: aynı yığın yeniden çalışırsa üzerine yazar."""
    if a.cikti == "konsol":
        print(f"── {ad} · yığın {batch_id}")
        df.show(10, truncate=False)
    else:
        df.coalesce(1).write.mode("overwrite").parquet(f"{CIKTI}/{ad}/batch_id={batch_id}")


calisan = []

# ── 2. ana: tekrar ayıklama + olaylar + uyarılar (A1'in hızlı yolu) ─────────
# Watermark = en büyük olay_zamani − WM. Ondan eski olay "geç kalmış" sayılır ve ATILIR (sayıma girmez).
# Kart: olayların %1'i 30 dakikaya kadar geç. Uzun watermark kaybı azaltır ama durumu (tekrar ayıklama
# için hatırlanan olaylar) büyütür ve pencerenin kesinleşmesini geciktirir. Uyarı bu gecikmeyi beklemez.
if "ana" in SORGULAR:
    tekil = (kafka_oku()
             .withWatermark("olay_zamani", WM)
             .dropDuplicatesWithinWatermark(ALANLAR))     # üreticinin iki kez gönderdiği olay bir kez geçer

    def ana_yigin(df, batch_id):
        df = df.withColumn("kirli", kirli_kosul()) \
               .withColumn("yazma_zamani", F.current_timestamp()).persist()
        yigin_yaz(df, "olaylar", batch_id)
        uyarilar = (df.filter(~F.col("kirli") & (F.col("titresim") > ANOMALI_TITRESIM))
                      .withColumn("uyari_gecikme_s",
                                  F.col("yazma_zamani").cast("double") - F.col("kafka_zamani").cast("double"))
                      .withColumn("olaydan_beri_s",
                                  F.col("yazma_zamani").cast("double") - F.col("olay_zamani").cast("double"))
                      .select("sensor_id", "bolge", "olay_zamani", "titresim", "sicaklik",
                              "kafka_zamani", "yazma_zamani", "uyari_gecikme_s", "olaydan_beri_s"))
        varis = [r[0] for r in uyarilar.select(F.col("kafka_zamani").cast("double")).collect()]
        if varis:
            yigin_yaz(uyarilar, "uyarilar", batch_id)
            # Uçtan uca: Kafka'ya varış → uyarının S3'e yazılıp kalıcı olduğu an (yazma süresi DAHİL)
            bitti = time.time()
            if a.cikti == "s3":
                spark.createDataFrame([(batch_id, v, bitti, bitti - v) for v in varis],
                                      "batch_id LONG, kafka_epoch DOUBLE, kalici_epoch DOUBLE, gecikme_s DOUBLE") \
                     .coalesce(1).write.mode("overwrite").parquet(f"{CIKTI}/uyari_teslim/batch_id={batch_id}")
        df.unpersist()

    calisan.append(tekil.writeStream.queryName("ana").outputMode("append")
                   .foreachBatch(ana_yigin)
                   .option("checkpointLocation", f"{CHECKPOINT}/ana/")
                   .trigger(processingTime=f"{a.uyari_tetik_s} seconds").start())

# ── 3. a1: son 10 dakika, sensör başına (kayan pencere) ────────────────────
# Kayan pencere: "son 10 dakika" her dakika yeniden sorulur → 10 dk boyut, 1 dk kayma.
# Bu sorgu tekrar ayıklamaz (update kipinde iki durumlu işlem art arda konamaz). Cevap "hangi sensör"
# sorusudur: en yüksek titreşim tekrardan etkilenmez; anomali SAYISI tekrar kadar (%0,2) şişebilir.
if "a1" in SORGULAR:
    pencere = (kafka_oku()
               .filter(F.col("sensor_id").isNotNull() & F.col("titresim").isNotNull())
               .withWatermark("olay_zamani", WM)
               .groupBy(F.window("olay_zamani", "10 minutes", "1 minute"), "sensor_id")
               .agg(F.count("*").alias("olay"),
                    F.sum((F.col("titresim") > ANOMALI_TITRESIM).cast("int")).alias("anomali"),
                    F.max("titresim").alias("max_titresim"))
               .select(F.col("window.start").alias("pencere_bas"), F.col("window.end").alias("pencere_son"),
                       "sensor_id", "olay", "anomali", "max_titresim"))

    def a1_yigin(df, batch_id):
        yigin_yaz(df.withColumn("yazma_zamani", F.current_timestamp())
                    .withColumn("normal_disi", F.col("anomali") > 0), "a1_pencere", batch_id)

    calisan.append(pencere.writeStream.queryName("a1").outputMode("update")
                   .foreachBatch(a1_yigin)
                   .option("checkpointLocation", f"{CHECKPOINT}/a1/")
                   .trigger(processingTime=f"{a.tetik_s} seconds").start())

# ── 4. a2: susan sensörler ─────────────────────────────────────────────────
# Olay gelmeyen sensör için satır oluşmaz; bu yüzden pencere sayımı değil "son görülme" tutulur ve
# her tetikte 200 sensörün tam listesiyle karşılaştırılır. Saat olarak duvar saati (UTC) kullanılır:
# soru "şu an itibarıyla son N dakikada" sorusudur. Yeniden başlatmada son liste S3'ten geri okunur.
if "a2" in SORGULAR:
    try:
        tum_sensorler = [r["sensor_id"] for r in spark.read.option("header", True).csv(BOYUT)
                         .select("sensor_id").collect()]
    except Exception:
        tum_sensorler = [f"sensor-{i:03d}" for i in range(1, 201)]
    son_gorulme = {}                                   # sensor_id → son olay_zamani (epoch saniye, UTC)
    if a.cikti == "s3":
        try:
            eski = spark.read.parquet(f"{CIKTI}/sensor_durum/")
            son = eski.agg(F.max("batch_id")).first()[0]
            for r in (eski.filter((F.col("batch_id") == son) & F.col("son_gorulme").isNotNull())
                          .select("sensor_id", F.col("son_gorulme").cast("double").alias("e")).collect()):
                son_gorulme[r["sensor_id"]] = r["e"]
            print(f"↻ A2: {len(son_gorulme)} sensörün son görülme zamanı yığın {son}'dan geri okundu")
        except Exception:
            pass
    baslangic = time.time()

    durum = (kafka_oku()
             .filter(F.col("sensor_id").isNotNull())
             .groupBy("sensor_id")
             .agg(F.max("olay_zamani").alias("son_gorulme"), F.count("*").alias("olay")))

    def a2_yigin(df, batch_id):
        # en çok 200 satır: yalnızca bu yığında değişen sensörler gelir
        for r in df.select("sensor_id", F.col("son_gorulme").cast("double").alias("e")).collect():
            if r["e"] is not None and r["e"] > son_gorulme.get(r["sensor_id"], float("-inf")):
                son_gorulme[r["sensor_id"]] = r["e"]
        simdi = time.time()
        sinir = simdi - a.sessizlik_dk * 60
        isiniyor = simdi - baslangic < a.sessizlik_dk * 60     # iş yeni başladı: hiç görülmeyen henüz "sustu" değil
        satirlar = []
        for s in tum_sensorler:
            g = son_gorulme.get(s)
            if g is None:
                d = "bilinmiyor" if isiniyor else "sustu"
            else:
                d = "sustu" if g < sinir else "aktif"
            satirlar.append((s, g, d, simdi))
        sonuc = (spark.createDataFrame(satirlar, "sensor_id STRING, g DOUBLE, durum STRING, k DOUBLE")
                      .select("sensor_id", F.timestamp_seconds("g").alias("son_gorulme"), "durum",
                              F.timestamp_seconds("k").alias("kontrol_zamani")))
        yigin_yaz(sonuc, "sensor_durum", batch_id)
        susan = [x[0] for x in satirlar if x[2] == "sustu"]
        print(f"  [A2 · yığın {batch_id}] son {a.sessizlik_dk:g} dk'da susan {len(susan)} sensör: "
              f"{', '.join(susan[:10])}{' …' if len(susan) > 10 else ''}", flush=True)

    calisan.append(durum.writeStream.queryName("a2").outputMode("update")
                   .foreachBatch(a2_yigin)
                   .option("checkpointLocation", f"{CHECKPOINT}/a2/")
                   .trigger(processingTime=f"{a.tetik_s} seconds").start())

print(f"\n✓ hazır · çalışma '{a.calisma}' · sorgular {', '.join(q.name for q in calisan)} · watermark {a.watermark_dk:g} dk"
      f" · çıktı {CIKTI if a.cikti == 's3' else 'konsol'}")
print("  Spark UI: http://localhost:4040 · durdurmak için Ctrl+C (checkpoint'ten devam edilir)\n", flush=True)

basla = time.time()
try:
    while any(q.isActive for q in calisan):
        time.sleep(5 if a.sure else 30)
        if a.sure and time.time() - basla >= a.sure:
            print(f"\n--sure {a.sure} s doldu, duruluyor (checkpoint'ten devam edilebilir)", flush=True)
            for q in calisan:
                q.stop()
            break
        dusen = [q for q in calisan if not q.isActive]
        if dusen:
            # Bir sorgu hata ile düştüyse süreç yarım çalışmaya devam etmesin: hepsini durdur, hata koduyla çık.
            # (Kafka kırılma deneyinde 'ana' ve 'a2' TimeoutException ile düşmüş, süreç ayakta kalmıştı.)
            for q in dusen:
                print(f"\n✗ sorgu '{q.name}' düştü: {q.exception()}", flush=True)
            for q in calisan:
                if q.isActive:
                    q.stop()
            spark.stop()
            raise SystemExit(1)
        if a.sure and int(time.time() - basla) % 30 >= 5:
            continue
        for q in calisan:
            p = q.lastProgress
            if p:
                print(f"  [{q.name}] yığın {p['batchId']} · {p['numInputRows']} satır · "
                      f"watermark {p.get('eventTime', {}).get('watermark', '-')}", flush=True)
    for q in calisan:
        if q.exception():
            raise q.exception()
except KeyboardInterrupt:
    print("\nDurduruluyor… (yeniden başlatınca aynı --calisma adıyla checkpoint'ten devam eder)")
    for q in calisan:
        q.stop()
spark.stop()
