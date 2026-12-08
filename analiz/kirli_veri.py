"""K3/Z10. Araç kapsayıcısında: python analiz/kirli_veri.py [--kaydet]."""
import argparse
import csv
import fcntl
import io
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
import pyarrow.parquet as pq

from olcek import CSV, nesneler
from ortak import s3

ALANLAR = ("olay_zamani", "sensor_id", "bolge", "sicaklik", "nem", "titresim")
def z1_kapsami(ilk, son):
    kosul = f"G221210019 iot, {ilk}..{son} UTC, 3000000 girdi, 14 dosyanın tamamı"
    with CSV.open(encoding="utf-8", newline="") as f:
        kayitlar = [r for r in csv.DictReader(f) if r["kim"] == "K3" and r["bilesen"] == "Z1"
                    and r["kosul"] == kosul and r["not"].startswith("s3://ham:")]
    return {(r["olcum"], int(r["deger"])) for r in kayitlar
            if r["olcum"] in ("ham JSON toplam boyut", "ham JSON satır sayısı")}


def parquet_satiri(istemci, onek):
    adet = 0
    for sayfa in istemci.get_paginator("list_objects_v2").paginate(Bucket="islenmis", Prefix=onek):
        for nesne in sayfa.get("Contents", []):
            if nesne["Key"].endswith(".parquet"):
                with io.BytesIO() as dosya:
                    istemci.download_fileobj("islenmis", nesne["Key"], dosya)
                    adet += pq.read_metadata(dosya).num_rows
    return adet


def olc(dizin):
    anahtarlar, oku = nesneler(None)
    gunler = {k.split("/")[1] for k in anahtarlar}
    if len(anahtarlar) != 14 or len(gunler) != 14:
        raise ValueError("Z1 için 14 günlük ham veri gerekli.")
    ilk, son = (g.removeprefix("tarih=") for g in (min(gunler), max(gunler)))
    beklenen = z1_kapsami(ilk, son)
    with duckdb.connect(str(dizin / "sayim.db")) as db:
        db.execute("SET threads=2")
        db.execute("SET memory_limit='1GB'")
        db.execute("CREATE TABLE ham(j JSON)")
        bayt = 0
        yol = dizin / "parca.jsonl"
        for k in anahtarlar:
            veri = oku(k)
            bayt += yol.write_bytes(veri)
            db.execute("INSERT INTO ham SELECT json FROM read_ndjson_objects(?)", [str(yol)])
        satir = db.sql("SELECT count(*) FROM ham").fetchone()[0]
        if beklenen != {("ham JSON toplam boyut", bayt), ("ham JSON satır sayısı", satir)}:
            raise ValueError("Ham kapsam Z1 ile uyuşmuyor.")
        # JSON metniyle gruplama, olmayan anahtar ile açık JSON null arasındaki farkı korur.
        db.execute("CREATE TABLE kopyalar AS SELECT j, count(*) n FROM ham GROUP BY j")
        yollar = [f"$.{a}" for a in ALANLAR]
        db.execute(f"""
            CREATE VIEW kalite AS
            SELECT *, len(list_intersect(json_keys(j), {list(ALANLAR)})) < 6 AS eksik,
                   list_contains(json_type(j, {yollar}), 'NULL') AS bos_null,
                   len(list_filter(deger, x -> trim(x) = '')) > 0 AS bos_metin
            FROM (SELECT *, json_extract_string(j, {yollar}) AS deger FROM kopyalar)
        """)
        db.execute("CREATE VIEW sonuc AS SELECT *, bos_null OR bos_metin AS bos FROM kalite")
        ozet = db.sql("""
            SELECT sum(n) AS ham, sum(n) FILTER (WHERE eksik) AS eksik,
                   sum(n) FILTER (WHERE bos_null) AS acik_null,
                   coalesce(sum(n) FILTER (WHERE bos_metin),0) AS bos_metin,
                   coalesce(sum(n) FILTER (WHERE bos),0) AS bos_birlesim,
                   coalesce(sum(n) FILTER (WHERE eksik AND bos),0) AS kesisim,
                   sum(n) FILTER (WHERE eksik OR bos) AS karantina,
                   sum(n-1) AS ham_tekrar,
                   sum(n-1) FILTER (WHERE eksik OR bos) AS kirli_tekrar
            FROM sonuc
        """).fetchone()
        ham, eksik, acik_null, bos_metin, bos_birlesim, kesisim, karantina, ham_tekrar, kirli_tekrar = ozet
        # Spark dropDuplicates kapsamı: tarih bölümü hariç aynı altı alan ve Spark veri tipleri.
        temiz, saglam_tekrar = db.sql("""
            SELECT count(*), sum(n-1) FROM (
                SELECT deger[1], deger[2], deger[3], deger[4]::DOUBLE, deger[5]::DOUBLE,
                       deger[6]::DOUBLE, sum(n) n FROM sonuc WHERE NOT (eksik OR bos)
                GROUP BY ALL)
        """).fetchone()
        for ad, kosul in (("eksik", "eksik"), ("null", "bos_null"),
                          ("sağlam tekrar", "n>1 AND NOT (eksik OR bos)"),
                          ("kirli tekrar", "n>1 AND (eksik OR bos)")):
            print(ad, db.sql(f"SELECT j,n FROM sonuc WHERE {kosul} ORDER BY j LIMIT 1").fetchone())
        print("Ham sensör uçları (kimliği dolu):", db.sql("""
            WITH sensor AS (SELECT deger[2] id, sum(n) adet FROM sonuc
                            WHERE deger[2] IS NOT NULL GROUP BY 1)
            SELECT arg_min(id,adet),min(adet),arg_max(id,adet),max(adet) FROM sensor
        """).fetchone())
    istemci = s3()
    if (parquet_satiri(istemci, "iot_karantina/"), parquet_satiri(istemci, "iot/")) != (karantina, temiz):
        raise ValueError("Yerel Spark karantina/temiz Parquet sayıları DuckDB ile uyuşmuyor.")
    if ham != karantina + saglam_tekrar + temiz or ham_tekrar != kirli_tekrar + saglam_tekrar:
        raise ValueError("Kayıt eşitlikleri uyuşmuyor.")
    kapsam = f"G221210019 iot, {ilk}..{son} UTC, 14 JSONL, {bayt} B, DuckDB"
    return kapsam, {"ham satır": ham, "eksik JSON anahtarı bulunan": eksik, "açık JSON null bulunan": acik_null,
            "boş metin bulunan": bos_metin, "boş veya null bulunan": bos_birlesim, "eksik ve boş kesişimi": kesisim,
            "karantina (eksik veya boş)": karantina, "ham fazladan kopya": ham_tekrar,
            "karantinadaki fazladan kopya": kirli_tekrar, "sağlamdan ayıklanan tekrar": saglam_tekrar,
            "temiz satır": temiz}


def kaydet(kapsam, sonuclar):
    with CSV.open("a+", encoding="utf-8", newline="") as f:
        fcntl.flock(f, fcntl.LOCK_EX)
        f.seek(0)
        mevcut = {tuple(r[1:8]) for r in csv.reader(f)}
        f.seek(0, 2)
        w = csv.writer(f, lineterminator="\n")
        for ad, sayi in sonuclar.items():
            satir = ["K3", "Z10", ad, kapsam, "1", str(sayi), "satır"]
            if tuple(satir) not in mevcut:
                w.writerow([date.today().isoformat(), *satir, "Tüm ham satırlar; analiz/kirli_veri.py"])
        f.flush()


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--kaydet", action="store_true")
    args = p.parse_args()
    with TemporaryDirectory() as tmp:
        kapsam, sonuclar = olc(Path(tmp))
    for ad, deger in sonuclar.items():
        print(f"{ad}: {deger}")
    if args.kaydet:
        kaydet(kapsam, sonuclar)
