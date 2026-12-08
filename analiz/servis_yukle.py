# -*- coding: utf-8 -*-
"""Z6 SERVİS DEPOSU — akış çıktısını (S3) MongoDB'ye yükler ve erişim desenlerinin gecikmesini ölçer.

Araç kapsayıcısında çalışır (pymongo ve DuckDB orada hazır). Önce MongoDB'yi açın:
  docker compose --profile servis up -d

  # Yükle: akis_is.py'nin çıktısını oku, upsert ile yaz (tekrar çalıştırmak sonucu değiştirmez)
  docker compose exec araclar python analiz/servis_yukle.py yukle --calisma ana
  docker compose exec araclar python analiz/servis_yukle.py yukle --calisma ana --surekli 30     # 30 s'de bir
  docker compose exec araclar python analiz/servis_yukle.py yukle --calisma ana --toplu-anomaliler  # + 14 günlük geçmiş

  # Ölç: her erişim deseni 1.000 kez, p50/p95/p99 (kart sınırı p99 ≤ 50 ms); indeksli / indekssiz karşılaştırma
  docker compose exec araclar python analiz/servis_yukle.py olc --indeks-karsilastir --makine "<makine>" --kaydet

Koleksiyonlar (veri modeli kararı raporun 9. bölümünde):
  sensor_durum  _id = sensor_id. Sensörün son durumu tek belgede: A2 durumu (aktif/sustu), son görülme,
                sabit bilgiler (bölge, model, kurulum yılı; sensorler.csv) ve A1'in son 10 dk penceresi GÖMÜLÜ
                (son10dk). Birlikte okunuyor, 1:1 ilişki → gömme. Tek okuma = tek belge.
  anomaliler    titresim > 1.0 olan her olay ayrı belge, sensor_id ile REFERANS. Bir sensörün anomalisi sınırsız
                büyür (gömülü dizi 16 MB belge sınırına ve her eklemede bütün belgenin yeniden yazılmasına
                gider) → ayrı koleksiyon. _id olaydan türetilir: aynı olay ikinci kez yüklenirse yeni belge
                oluşmaz (idempotent upsert).
"""
import argparse, csv, datetime, os, random, statistics, sys, time
from pathlib import Path

KOK = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(KOK / "araclar"))
from ortak import MONGO_ADRES                                   # noqa: E402

import duckdb                                                    # noqa: E402
from pymongo import MongoClient, UpdateOne, ASCENDING            # noqa: E402

ap = argparse.ArgumentParser()
alt = ap.add_subparsers(dest="komut", required=True)
y = alt.add_parser("yukle", help="S3'teki akış çıktısını MongoDB'ye yükle")
y.add_argument("--calisma", default="ana", help="akis_is.py'nin --calisma adı")
y.add_argument("--surekli", type=int, default=0, help="kaç saniyede bir yeniden yüklensin (0 = bir kez)")
y.add_argument("--toplu-anomaliler", action="store_true",
               help="toplu hattın temiz Parquet'indeki (s3://islenmis/iot/) anomalileri de yükle (geçmiş veri)")
o = alt.add_parser("olc", help="erişim desenlerinin gecikmesini ölç")
o.add_argument("--sorgu-sayisi", type=int, default=1000)
o.add_argument("--isinma", type=int, default=50, help="ölçüme katılmayan ilk sorgu sayısı")
o.add_argument("--sinir-ms", type=float, default=50.0, help="kartın servis sorgusu sınırı (p99)")
o.add_argument("--indeks-karsilastir", action="store_true", help="P2'yi indeks olmadan da ölç (indeks sonra geri gelir)")
o.add_argument("--makine", default=None)
o.add_argument("--kaydet", action="store_true", help="kanit/olcumler.csv'ye K2 / Z6 satırları ekle")
a = ap.parse_args()
if a.komut == "olc" and a.kaydet and not a.makine:
    ap.error("--kaydet için --makine \"...\" verin")

db = MongoClient(MONGO_ADRES, serverSelectionTimeoutMS=5000)["iot"]
ANOMALI_TITRESIM = 1.0


def simdi_utc():
    return datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None)    # pymongo naive = UTC


def duck():
    con = duckdb.connect()
    con.execute("LOAD httpfs;")
    con.execute("SET s3_endpoint='s3:8333'; SET s3_use_ssl=false; SET s3_url_style='path';"
                "SET s3_access_key_id='bsm461'; SET s3_secret_access_key='bsm461-gizli'; SET s3_region='us-east-1';")
    return con


def oku(con, sql):
    """DuckDB sorgusu → sözlük listesi. Klasör henüz yoksa boş liste."""
    try:
        cur = con.execute(sql)
    except duckdb.Error as e:
        if "No files found" in str(e) or "does not exist" in str(e) or "404" in str(e):
            return []
        raise
    adlar = [d[0] for d in cur.description]
    return [dict(zip(adlar, r)) for r in cur.fetchall()]


def indeksler():
    db.anomaliler.create_index([("bolge", ASCENDING), ("olay_zamani", ASCENDING)], name="bolge_zaman")
    db.anomaliler.create_index([("olay_zamani", ASCENDING)], name="zaman")
    db.sensor_durum.create_index([("durum", ASCENDING)], name="durum")


# ── yükle ──────────────────────────────────────────────────────────────────
def yukle_bir_kez():
    con = duck()
    kok = f"s3://islenmis/akis/iot/{a.calisma}"
    t0 = time.perf_counter()

    sabit = {r["sensor_id"]: r for r in oku(con, "SELECT * FROM read_csv_auto('s3://ham/boyut/iot/sensorler.csv')")}

    # A2: en son yığının tam listesi (her yığın 200 sensörün tamamını içerir)
    durum = oku(con, f"""
        SELECT sensor_id, son_gorulme, durum, kontrol_zamani
        FROM read_parquet('{kok}/sensor_durum/*/*.parquet', hive_partitioning = true)
        QUALIFY batch_id = max(batch_id) OVER ()""")
    # A1: her (sensör, pencere) için en son yığının değeri (update kipi ara sonuç yazar). "Son 10 dakika" = en son
    # olayı içeren pencerelerden EN ERKEN başlayanı (10 dk boyut, 1 dk kayma → en yeni başlangıç − 9 dk).
    # En yeni başlayan pencere yalnızca son dakikayı kapsar; onu seçmek yanlış olur.
    pencere = {r["sensor_id"]: r for r in oku(con, f"""
        WITH son_deger AS (
          SELECT * FROM read_parquet('{kok}/a1_pencere/*/*.parquet', hive_partitioning = true)
          QUALIFY row_number() OVER (PARTITION BY sensor_id, pencere_bas ORDER BY batch_id DESC) = 1),
        hedef AS (SELECT max(pencere_bas) - INTERVAL 9 MINUTE AS bas FROM son_deger)
        SELECT sensor_id, pencere_bas, pencere_son, olay, anomali, max_titresim
        FROM son_deger, hedef WHERE son_deger.pencere_bas = hedef.bas""")}

    islemler = []
    for r in durum:
        s = r["sensor_id"]
        belge = {"durum": r["durum"], "son_gorulme": r["son_gorulme"], "kontrol_zamani": r["kontrol_zamani"]}
        if s in sabit:
            belge.update(bolge=sabit[s]["bolge"], model=sabit[s]["model"], kurulum_yili=int(sabit[s]["kurulum_yili"]))
        guncelle = {"$set": belge}
        if s in pencere:
            p = pencere[s]
            belge["son10dk"] = {"pencere_bas": p["pencere_bas"], "pencere_son": p["pencere_son"], "olay": int(p["olay"]),
                                "anomali": int(p["anomali"]), "max_titresim": float(p["max_titresim"])}
        else:
            guncelle["$unset"] = {"son10dk": ""}       # son 10 dk'da olayı yok: eski pencere kalmasın
        islemler.append(UpdateOne({"_id": s}, guncelle, upsert=True))
    s1 = db.sensor_durum.bulk_write(islemler, ordered=False) if islemler else None

    def anomali_belgeleri(satirlar, kaynak):
        for r in satirlar:
            _id = f"{r['sensor_id']}|{r['olay_zamani'].isoformat()}|{r['titresim']}"
            yield UpdateOne({"_id": _id}, {"$setOnInsert": {
                "sensor_id": r["sensor_id"], "bolge": r["bolge"], "olay_zamani": r["olay_zamani"],
                "titresim": float(r["titresim"]), "sicaklik": float(r["sicaklik"]), "kaynak": kaynak}}, upsert=True)

    uyarilar = oku(con, f"""SELECT DISTINCT sensor_id, bolge, olay_zamani, titresim, sicaklik
                            FROM read_parquet('{kok}/uyarilar/*/*.parquet', hive_partitioning = true)""")
    islemler = list(anomali_belgeleri(uyarilar, "akis"))
    if a.toplu_anomaliler:
        toplu = oku(con, f"""SELECT DISTINCT sensor_id, bolge, olay_zamani, titresim, sicaklik
                             FROM read_parquet('s3://islenmis/iot/*/*.parquet', hive_partitioning = true)
                             WHERE titresim > {ANOMALI_TITRESIM}""")
        islemler += list(anomali_belgeleri(toplu, "toplu"))
    s2 = [0, 0]                                         # [yeni eklenen, zaten var olan]
    for i in range(0, len(islemler), 5000):
        r = db.anomaliler.bulk_write(islemler[i:i + 5000], ordered=False)
        s2[0] += r.upserted_count
        s2[1] += r.matched_count
    indeksler()

    print(f"[{simdi_utc():%H:%M:%S} UTC] {time.perf_counter() - t0:5.1f} s · "
          f"sensor_durum: {len(durum)} sensör (yeni {s1.upserted_count if s1 else 0}, değişen {s1.modified_count if s1 else 0}) · "
          f"anomaliler: {len(islemler)} olay okundu, yeni {s2[0]}, zaten vardı {s2[1]} · "
          f"toplam belge {db.anomaliler.estimated_document_count()}", flush=True)
    if not durum:
        print(f"  ⚠️  {kok}/sensor_durum/ boş ya da yok: akis_is.py --calisma {a.calisma} çalıştı mı?")


# ── ölç ────────────────────────────────────────────────────────────────────
def yuzdelik(degerler, p):
    s = sorted(degerler)
    return s[min(len(s) - 1, int(round(p / 100 * (len(s) - 1))))]


def zamanla(ad, fonk):
    for _ in range(a.isinma):
        fonk()
    sureler = []
    for _ in range(a.sorgu_sayisi):
        t0 = time.perf_counter()
        fonk()
        sureler.append((time.perf_counter() - t0) * 1000)
    s = {"p50": yuzdelik(sureler, 50), "p95": yuzdelik(sureler, 95), "p99": yuzdelik(sureler, 99),
         "en_cok": max(sureler), "ort": statistics.mean(sureler)}
    print(f"  {ad:44s} p50 {s['p50']:6.2f} · p95 {s['p95']:6.2f} · p99 {s['p99']:6.2f} · en çok {s['en_cok']:7.2f} ms"
          f"  {'✓' if s['p99'] <= a.sinir_ms else '✗'} (sınır {a.sinir_ms:g} ms)")
    return s


def olc():
    sensorler = db.sensor_durum.distinct("_id")
    bolgeler = db.anomaliler.distinct("bolge")
    n_anomali = db.anomaliler.estimated_document_count()
    if not sensorler or not n_anomali:
        sys.exit("MongoDB boş: önce 'yukle' çalıştırın.")
    ilk = db.anomaliler.find_one(sort=[("olay_zamani", 1)])["olay_zamani"]
    son = db.anomaliler.find_one(sort=[("olay_zamani", -1)])["olay_zamani"]
    araliksn = max(3600.0, (son - ilk).total_seconds())
    rnd = random.Random(461)

    def rastgele_an():
        return ilk + datetime.timedelta(seconds=rnd.uniform(3600, araliksn)) if araliksn > 3600 else son

    desenler = {
        "P1 sensör X'in son durumu (_id)": lambda: db.sensor_durum.find_one({"_id": rnd.choice(sensorler)}),
        "P2 son 1 saatte bölge Y'deki anomaliler": lambda: (lambda t: list(db.anomaliler.find(
            {"bolge": rnd.choice(bolgeler), "olay_zamani": {"$gte": t - datetime.timedelta(hours=1), "$lt": t}})))(rastgele_an()),
        "P3 şu an susan sensörler (A2)": lambda: list(db.sensor_durum.find({"durum": "sustu"}, {"_id": 1})),
        "P4 son 10 dk normal dışı sensörler (A1)": lambda: db.anomaliler.distinct(
            "sensor_id", {"olay_zamani": {"$gte": son - datetime.timedelta(minutes=10)}}),
    }
    print(f"\n== Z6 · MongoDB erişim desenleri · {a.sorgu_sayisi} sorgu (+{a.isinma} ısınma) · "
          f"sensor_durum {len(sensorler)} · anomaliler {n_anomali} belge · {ilk:%Y-%m-%d %H:%M}..{son:%Y-%m-%d %H:%M} UTC ==")
    kosul = f"MongoDB 7, araclar kapsayıcısından pymongo, {a.sorgu_sayisi} sorgu, anomaliler {n_anomali} belge"
    satirlar = []
    for ad, fonk in desenler.items():
        s = zamanla(ad, fonk)
        for k in ("p50", "p99"):
            satirlar.append((f"{ad.split(' ', 1)[0]} {ad.split(' ', 1)[1]} {k}", kosul + ", indeksli", round(s[k], 3), "ms",
                             f"en çok {s['en_cok']:.2f} ms; sınır p99 {a.sinir_ms:g} ms"))

    plan = db.anomaliler.find({"bolge": bolgeler[0], "olay_zamani": {"$gte": son - datetime.timedelta(hours=1)}}) \
                        .explain()["executionStats"]
    print(f"  P2 planı (indeksli): incelenen belge {plan['totalDocsExamined']}, dönen {plan['nReturned']}")
    satirlar.append(("P2 incelenen belge (indeksli)", kosul, plan["totalDocsExamined"], "belge",
                     f"dönen {plan['nReturned']}; explain executionStats"))

    if a.indeks_karsilastir:
        db.anomaliler.drop_index("bolge_zaman")
        db.anomaliler.drop_index("zaman")
        try:
            s = zamanla("P2 (indeks YOK)", desenler["P2 son 1 saatte bölge Y'deki anomaliler"])
            plan = db.anomaliler.find({"bolge": bolgeler[0], "olay_zamani": {"$gte": son - datetime.timedelta(hours=1)}}) \
                                .explain()["executionStats"]
            print(f"  P2 planı (indekssiz): incelenen belge {plan['totalDocsExamined']}, dönen {plan['nReturned']}")
            for k in ("p50", "p99"):
                satirlar.append((f"P2 son 1 saatte bölge Y'deki anomaliler {k}", kosul + ", indekssiz", round(s[k], 3), "ms",
                                 f"en çok {s['en_cok']:.2f} ms"))
            satirlar.append(("P2 incelenen belge (indekssiz)", kosul, plan["totalDocsExamined"], "belge",
                             f"dönen {plan['nReturned']}; koleksiyon taraması"))
        finally:
            indeksler()

    if a.kaydet:
        dosya = KOK / "kanit" / "olcumler.csv"
        with open(dosya, encoding="utf-8", newline="") as fh:
            var_olan = {(r["kim"], r["bilesen"], r["olcum"], r["kosul"]) for r in csv.DictReader(fh)}
        yeni = [r for r in satirlar if ("K2", "Z6", r[0], r[1]) not in var_olan]
        with open(dosya, "a", encoding="utf-8", newline="") as fh:
            w = csv.writer(fh, lineterminator="\n")
            for olcum, kosul_, deger, birim, not_ in yeni:
                w.writerow([datetime.date.today().isoformat(), "K2", "Z6", olcum, kosul_,
                            a.sorgu_sayisi if birim == "ms" else 1, deger, birim, f"{a.makine}; {not_}"])
        print(f"\n{len(yeni)} satır {dosya} dosyasına eklendi ({len(satirlar) - len(yeni)} satır zaten vardı).")


if a.komut == "yukle":
    while True:
        yukle_bir_kez()
        if not a.surekli:
            break
        time.sleep(a.surekli)
else:
    olc()
