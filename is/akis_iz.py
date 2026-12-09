# -*- coding: utf-8 -*-
"""Z8 / Z11 AKIŞ İZİ — akış çıktısından olay düzeyinde kanıt çıkarır (rapor tabloları için).

  lag        Kafka kesintisi boyunca bölüm başına "üretilmiş ama işlenmemiş" olay sayısı (zaman çizelgesi).
             Akış çıktısındaki her olayın Kafka zaman damgası (üreticinin oluşturma anı, CreateTime) ve
             yazıldığı yığının zamanı kullanılır; Kafka konusunun kendisi gerekmez.
  watermark  Örnek olay satırları: olay zamanı, Kafka'ya varış, işlendiği yığın ve anı, o yığında geçerli
             watermark, sayıma girip girmediği. Atılan olaylar yalnızca Kafka'da olduğundan bu kip konunun
             o deneyin olaylarını hâlâ içermesini ister (konu yeniden oluşturulmadan çalıştırın).

  docker compose exec spark spark-submit is/akis_iz.py lag --calisma kafka-kirilma \\
      --olay "20:32:41 kafka durduruldu" --olay "20:33:41 kafka başlatıldı" --olay "20:38:36 akış işi yeniden başlatıldı" \\
      --kanit-dosya kirilma-deneyi-kafka-lag.txt
  docker compose exec spark spark-submit is/akis_iz.py watermark --calisma wm2-ornek --kanit-dosya watermark-ornek.txt

Watermark hesabı (yaklaşık, Spark'ın kuralıyla): b yığınında geçerli watermark = b'den ÖNCEKİ yığınlarda görülen
en büyük olay_zamani − watermark süresi. Bir olay, offset'i okunduğu yığında olay_zamani < watermark ise atılır.
Bir olayın okunduğu yığın = Kafka'ya varışından sonra başlayan ilk yığın. Betik bu tahmini, gerçekten sayılan
olayların gerçek yığınlarıyla karşılaştırıp uyum oranını da yazar.
"""
import argparse, datetime, os
from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
alt = ap.add_subparsers(dest="kip", required=True)
for ad in ("lag", "watermark"):
    p = alt.add_parser(ad)
    p.add_argument("--calisma", required=True)
    p.add_argument("--kanit-dosya", default=None, help="kanit/ altında sonucun EKLENECEĞİ dosya")
    p.add_argument("--kanit-dizin", default="/kit/kanit")
alt.choices["lag"].add_argument("--aralik-s", type=int, default=15, help="zaman çizelgesi adımı (saniye)")
alt.choices["lag"].add_argument("--olay", action="append", default=[],
                                help='"SS:DD:ss açıklama" (UTC, çıktı gününde); çizelgede işaretlenir')
alt.choices["watermark"].add_argument("--ornek", type=int, default=4, help="her gruptan kaç örnek satır")
a = ap.parse_args()

CIKTI = f"s3a://islenmis/akis/iot/{a.calisma}"
SEMA = "olay_zamani STRING, sensor_id STRING, bolge STRING, sicaklik DOUBLE, nem DOUBLE, titresim DOUBLE"
ALANLAR = ["olay_zamani", "sensor_id", "bolge", "sicaklik", "nem", "titresim"]

spark = SparkSession.builder.appName(f"akis-iz-{a.kip}-{a.calisma}").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.session.timeZone", "UTC")
metin = []


def yaz(s=""):
    print(s)
    metin.append(s)


def saat(e):
    return datetime.datetime.fromtimestamp(e, datetime.timezone.utc).strftime("%H:%M:%S")


ayar = spark.read.parquet(f"{CIKTI}/_ayar/").first()
W = ayar["watermark_dk"] * 60
olaylar = (spark.read.parquet(f"{CIKTI}/olaylar/")
           .select("sensor_id", "olay_zamani", "kafka_bolum", "kafka_ofset", "batch_id",
                   F.col("olay_zamani").cast("double").alias("olay_e"),
                   F.col("kafka_zamani").cast("double").alias("varis_e"),
                   F.col("yazma_zamani").cast("double").alias("yazma_e")))
# yığın başına başlangıç anı ve o yığına kadar görülen en büyük olay zamanı
yiginlar = sorted((r["batch_id"], r["t"], r["m"]) for r in
                  olaylar.groupBy("batch_id").agg(F.min("yazma_e").alias("t"), F.max("olay_e").alias("m")).collect())

if a.kip == "lag":
    satirlar = olaylar.select("kafka_bolum", "varis_e", "yazma_e").collect()
    bolumler = sorted({r["kafka_bolum"] for r in satirlar})
    bas, son = min(r["varis_e"] for r in satirlar), max(r["yazma_e"] for r in satirlar)
    gun = datetime.datetime.fromtimestamp(bas, datetime.timezone.utc).date()
    isaretler = []
    for o in a.olay:
        hms, _, aciklama = o.partition(" ")
        t = datetime.datetime.combine(gun, datetime.time.fromisoformat(hms), datetime.timezone.utc).timestamp()
        isaretler.append((t, aciklama))
    yaz(f"=== Kafka kesintisi · üretilmiş ama işlenmemiş olay (lag) · çalışma '{a.calisma}' ===")
    yaz("Kaynak: akış çıktısındaki her olayın Kafka zaman damgası (üreticinin oluşturma anı) ve yazıldığı yığının")
    yaz("başlangıç anı. Kesinti sırasında üretilen olaylar üreticinin belleğinde bekleyip Kafka açılınca yazıldı;")
    yaz("'üretilen' sütunu bu yüzden 'Kafka'ya yazılan' değil 'üreticinin oluşturduğu' olaydır.")
    yaz(f"{'saat (UTC)':>10} {'üretilen':>9} {'işlenen':>8} {'lag':>6}   " + "  ".join(f"b{b} lag" for b in bolumler))
    t = bas - (bas % a.aralik_s)
    kalan = sorted(isaretler)
    while t <= son + a.aralik_s:
        while kalan and kalan[0][0] <= t:
            yaz(f"{saat(kalan[0][0]):>10}  ── {kalan[0][1]} ──")
            kalan.pop(0)
        uretilen = {b: 0 for b in bolumler}
        islenen = {b: 0 for b in bolumler}
        for r in satirlar:
            if r["varis_e"] <= t:
                uretilen[r["kafka_bolum"]] += 1
            if r["yazma_e"] <= t:
                islenen[r["kafka_bolum"]] += 1
        u, i = sum(uretilen.values()), sum(islenen.values())
        yaz(f"{saat(t):>10} {u:>9,} {i:>8,} {u - i:>6,}   " +
            "  ".join(f"{uretilen[b] - islenen[b]:>6,}" for b in bolumler))
        t += a.aralik_s
    yaz(f"Son durum: {len(satirlar):,} olayın hepsi işlendi (lag 0).")

else:
    # Kafka'daki bütün olaylar (atılanlar dahil) — konu bu deneyin olaylarını içermeli
    kafka = (spark.read.format("kafka").option("kafka.bootstrap.servers", "kafka:29092")
             .option("subscribe", "sensorler").option("startingOffsets", "earliest")
             .option("endingOffsets", "latest").load()
             .select(F.from_json(F.col("value").cast("string"), SEMA).alias("o"),
                     F.col("partition").alias("kafka_bolum"), F.col("offset").alias("kafka_ofset"),
                     F.col("timestamp").cast("double").alias("varis_e"))
             .select("o.sensor_id", F.to_timestamp("o.olay_zamani").alias("olay_zamani"),
                     "kafka_bolum", "kafka_ofset", "varis_e")
             .withColumn("olay_e", F.col("olay_zamani").cast("double")))
    sayilan = {(r["kafka_bolum"], r["kafka_ofset"]): r["batch_id"] for r in
               olaylar.select("kafka_bolum", "kafka_ofset", "batch_id").collect()}
    kayitlar = kafka.collect()
    if not kayitlar or min(r["varis_e"] for r in kayitlar) < spark.read.parquet(f"{CIKTI}/_ayar/") \
            .select(F.col("ilk_baslangic").cast("double")).first()[0] - 120:
        raise SystemExit("Kafka'daki olaylar bu çalışmaya ait değil (konu yeniden oluşturulmuş olabilir).")

    def okundugu_yigin(varis):
        for b, t, _ in yiginlar:
            if t > varis:
                return b, t
        return None, None

    def watermark(b):
        onceki = [m for bb, _, m in yiginlar if bb < b]
        return (max(onceki) - W) if onceki else None

    satirlar, uyum, toplam_sayilan = [], 0, 0
    for r in kayitlar:
        b, t = okundugu_yigin(r["varis_e"])
        anahtar = (r["kafka_bolum"], r["kafka_ofset"])
        gercek = sayilan.get(anahtar)
        if gercek is not None:
            toplam_sayilan += 1
            uyum += int(gercek == b)
            b = gercek
            t = next(tt for bb, tt, _ in yiginlar if bb == gercek)
        wm = watermark(b) if b is not None else None
        satirlar.append({"sensor": r["sensor_id"], "olay": r["olay_e"], "varis": r["varis_e"], "yigin": b, "islenme": t,
                         "wm": wm, "gecikme": r["varis_e"] - r["olay_e"], "sayildi": gercek is not None,
                         "bolum": r["kafka_bolum"], "ofset": r["kafka_ofset"]})
    atilan = [s for s in satirlar if not s["sayildi"]]
    tutarli = sum(1 for s in atilan if s["wm"] is not None and s["olay"] < s["wm"])
    yaz(f"=== Watermark örnek olayları · çalışma '{a.calisma}' · watermark {ayar['watermark_dk']:g} dk ===")
    yaz(f"Kafka'daki mesaj {len(satirlar):,} · sayılan {toplam_sayilan:,} · sayılmayan {len(atilan):,} "
        f"(üreticinin tekrarları dahil; tekrarın ikinci kopyası da 'sayılmayan'dır)")
    yaz(f"Tahmini yığın, sayılan olayların {100 * uyum / max(1, toplam_sayilan):.1f}%'inde gerçek yığınla aynı; "
        f"sayılmayanların {tutarli:,}/{len(atilan):,}'inde olay zamanı o yığının watermark'ından eski.")
    yaz("Watermark = olayın okunduğu yığından önceki yığınlarda görülen en büyük olay zamanı − watermark süresi (yaklaşık).")
    yaz()
    baslik = f"{'grup':<18} {'sensör':<11} {'olay zamanı':>12} {'Kafka varış':>12} {'gecikme':>8} {'yığın':>6} " \
             f"{'işlenme':>9} {'etkin watermark':>16} {'sayıldı mı':>11}"
    yaz(baslik)

    def ornek(grup, liste):
        for s in liste[:a.ornek]:
            yaz(f"{grup:<18} {s['sensor'] or '-':<11} {saat(s['olay']):>12} {saat(s['varis']):>12} "
                f"{s['gecikme'] / 60:>6.1f}dk {s['yigin'] if s['yigin'] is not None else '-':>6} "
                f"{saat(s['islenme']) if s['islenme'] else '-':>9} {saat(s['wm']) if s['wm'] else '(henüz yok)':>16} "
                f"{'evet' if s['sayildi'] else 'HAYIR':>11}")

    zamaninda = [s for s in satirlar if s["sayildi"] and s["gecikme"] < 30 and s["wm"]]
    gec_sayilan = sorted([s for s in satirlar if s["sayildi"] and s["gecikme"] >= 30 and s["wm"]], key=lambda s: -s["gecikme"])
    gec_atilan = sorted([s for s in atilan if s["gecikme"] >= 30], key=lambda s: s["gecikme"])
    ornek("zamanında", zamaninda[len(zamaninda) // 2:])
    ornek("geç ama sayıldı", gec_sayilan)
    ornek("geç, atıldı", gec_atilan)
    yaz()
    yaz(f"Geç (≥30 s) olay: {sum(1 for s in satirlar if s['gecikme'] >= 30):,} · sayılan {len([s for s in satirlar if s['sayildi'] and s['gecikme'] >= 30]):,}"
        f" · atılan {len(gec_atilan):,} · atılanların en kısa gecikmesi "
        f"{(min(s['gecikme'] for s in gec_atilan) / 60 if gec_atilan else float('nan')):.1f} dk, "
        f"sayılan geçlerin en uzun gecikmesi {(max((s['gecikme'] for s in gec_sayilan), default=0) / 60):.1f} dk")

if a.kanit_dosya:
    yol = os.path.join(a.kanit_dizin, a.kanit_dosya)
    with open(yol, "a", encoding="utf-8") as fh:
        fh.write("\n".join(metin) + "\n\n")
    print(f"\n→ {yol} dosyasına eklendi")
spark.stop()
