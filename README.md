# BSM461_Proje_1_G221210019

BSM 461 Büyük Veriye Giriş dönem projesi · Şablon 3: IoT sensör telemetrisi ve anomali · Grup kodu `G221210019` · Şube 1

Proje, dersin başlangıç kitinin (Kafka 4.0, SeaweedFS S3, Spark 3.5 + Delta Lake) üzerine kuruludur.
Kitin kendi belgeleri: [KIT-README.md](KIT-README.md).

## Sıfırdan çalıştırma

Gereksinim: Docker Desktop, Docker'a en az 5 GB bellek.

```bash
docker compose up -d
./dogrula.sh --tam     # PowerShell: docker compose exec araclar python araclar/dogrula.py
                       #             docker compose exec spark spark-submit is/dogrula_spark.py
```

Senaryo kartı:

```bash
docker compose exec araclar python araclar/senaryo.py --grup G221210019 --sablon iot
```

Toplu veri (ham veri depoya konmaz; aynı grup kodu her seferinde aynı veriyi üretir):

```bash
docker compose exec araclar python araclar/uretici.py --grup G221210019 --sablon iot --toplu 3000000 --gun 14
```

### Toplu hat (Z2, Z5, Z7)

```bash
# Z2: ham JSON ile Parquet (snappy, zstd, gzip) karşılaştırması, sonuçlar kanit/olcumler.csv'ye
docker compose exec spark spark-submit is/bicim_olcum.py --makine "<makine bilgisi>" --kaydet

# Z5: temizleme (kirli kayıtlar s3a://islenmis/iot_karantina/'ya), sensorler.csv join'i, T1 ve T2
#     T2 planı kanit/explain-1.txt'ye yazılır; iş bitince Spark UI 180 s açık kalır (http://localhost:4040)
docker compose exec spark spark-submit is/toplu_is.py --ui-bekle 180
docker compose exec spark spark-submit is/toplu_is.py --yayin-kapali --explain-dosya /kit/kanit/explain-2.txt

# Z5 performans kararı: önbellek kapalı / açık, 3'er çalıştırma (yaklaşık 10 dakika)
docker compose exec spark python3 is/performans_olcum.py --karar onbellek --makine "<makine bilgisi>" --kaydet

# Z7: iki sürüm, zaman yolculuğu, yarıda kesilen yazma (günlük: kanit/kirilma-deneyi-delta.txt)
docker compose exec spark spark-submit is/delta_deney.py hazirla
docker compose exec spark spark-submit is/delta_deney.py yaz --bicim delta     # "YAZMA BAŞLADI"dan ~10 s sonra Ctrl+C
docker compose exec spark spark-submit is/delta_deney.py yaz --bicim parquet   # aynı şekilde Ctrl+C
docker compose exec spark spark-submit is/delta_deney.py kontrol
```

Akış hattı, servis deposu ve pano adımları proje ilerledikçe bu bölüme eklenecek.

## Klasörler

| Klasör | İçerik |
| --- | --- |
| `is/` | Spark işleri (toplu ve akış) |
| `analiz/` | Python analiz betikleri |
| `kanit/` | Ekran görüntüleri, explain() çıktıları, ölçümler (`olcumler.csv`), kırılma deneyleri |
| `araclar/`, `bin/` | Başlangıç kitinin araçları (değiştirilmedi) |
