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

Toplu hat, akış hattı, servis deposu ve pano adımları proje ilerledikçe bu bölüme eklenecek.

## Klasörler

| Klasör | İçerik |
| --- | --- |
| `is/` | Spark işleri (toplu ve akış) |
| `analiz/` | Python analiz betikleri |
| `kanit/` | Ekran görüntüleri, explain() çıktıları, ölçümler (`olcumler.csv`), kırılma deneyleri |
| `araclar/`, `bin/` | Başlangıç kitinin araçları (değiştirilmedi) |
