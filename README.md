# BSM461_Proje_1_G221210019

BSM 461 Büyük Veriye Giriş dönem projesi · Şablon 3: IoT sensör telemetrisi ve anomali · Grup kodu `G221210019` · Şube 1

Proje, dersin başlangıç kitinin (Kafka 4.0, SeaweedFS S3, Spark 3.5 + Delta Lake) üzerine kuruludur.
Kitin kendi belgeleri: [KIT-README.md](KIT-README.md).

## Sıfırdan çalıştırma

Gereksinim: Docker Desktop, Docker'a en az 5 GB bellek, en az 5 GB boş disk, internet (ilk çalıştırmada imaj ve
kütüphane indirilir). Pano için bilgisayarda Python 3.9 veya üstü. Komutlar depo kökünde, aşağıdaki sırayla çalıştırılır.

**Aynı makinede ikinci bir klon:** proje adı (`bsm461`) ve kapsayıcı adları `docker-compose.yml` içinde sabittir; ikinci
klon varsayılan olarak aynı veri birimlerini kullanır ve üretici oradaki IoT verisini siler. Ayrı kurulum için önce
eski klonda `docker compose --profile servis down` (`-v` olmadan; veri durur), sonra yeni klonun her terminalinde
`export COMPOSE_PROJECT_NAME=bsm461prova` çalıştırın.

Komutlardaki `--kaydet` ve bazı betikler `kanit/` altındaki izlenen dosyaların üzerine yazar veya satır ekler. Yalnızca
deniyorsanız bu değişiklikleri commit etmeyin.

```bash
docker compose up -d
./dogrula.sh --tam     # PowerShell: docker compose exec araclar python araclar/dogrula.py
                       #             docker compose exec spark spark-submit is/dogrula_spark.py
```

`--tam` ilk seferde Spark kütüphanelerini indirdiği için birkaç dakika sürer. `up -d` sırasında
`bsm461-araclar:2: already exists` hatası çıkarsa `docker compose build araclar`, ardından
`docker compose up -d --no-build` çalıştırın.

Senaryo kartı:

```bash
docker compose exec araclar python araclar/senaryo.py --grup G221210019 --sablon iot
```

Toplu veri yalnızca ilk kurulumda, boş IoT öneklerine üretilir. Mevcut veriniz varsa bu komutu atlayın. Üretici önce eski IoT dosyalarını siler ve çalıştırıldığı UTC tarihinden önceki 14 günü kullanır. Ham veri Git deposuna konmaz.

```bash
docker compose exec araclar python araclar/uretici.py --grup G221210019 --sablon iot --toplu 3000000 --gun 14
```

### Toplu hat (Z2, Z5, Z7)

`<makine bilgisi>` yerine ölçüm yaptığınız makineyi yazın, ör. `"Apple M1 8 çekirdek, 16 GB RAM"`. İlk iki `toplu_is.py`
komutu hattın kendisidir; `bicim_olcum.py`, `performans_olcum.py` ve `delta_deney.py` ölçüm ve deneydir, sistemi
ayağa kaldırmak için gerekmez.

```bash
# Z2: ham JSON ile Parquet (snappy, zstd, gzip) karşılaştırması, sonuçlar kanit/olcumler.csv'ye
docker compose exec spark spark-submit is/bicim_olcum.py --makine "<makine bilgisi>" --kaydet

# Z5: temizleme (kirli kayıtlar s3a://islenmis/iot_karantina/'ya), sensorler.csv join'i, T1 ve T2
#     T2 planı kanit/explain-1.txt'ye yazılır; iş bitince Spark UI 180 s açık kalır (http://localhost:4040).
#     Komut bu süre boyunca dönmez; UI'a bakmayacaksanız --ui-bekle 180 yazmayın.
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

### Bölümleme ve akış hattı (Z3, Z8)

```bash
# Z3: aday anahtarlar (sensor_id, bolge, tarih), Spark ve Kafka bölümleyicisiyle dağılım, tuzlama, tekrarlar
docker compose exec spark spark-submit is/sicak_nokta.py --makine "<makine bilgisi>" --kaydet

# Z8: konuyu 3 bölümle yeniden oluştur (deneylerdeki değer). --if-exists: temiz kurulumda konu henüz yoktur
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --if-exists --topic sensorler
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic sensorler --partitions 3

# Akış işi (1. terminal): "hazır" yazısını bekleyin ve açık bırakın. Çıktı s3a://islenmis/akis/iot/ana/
docker compose exec spark spark-submit is/akis_is.py --calisma ana
# Üretici (2. terminal): 60 s olay gönderir, sonunda "✓ toplam N olay" yazar
docker compose exec araclar python araclar/uretici.py --grup G221210019 --sablon iot --hiz 50 --sure 60
# Üretici bitince ~30 s bekleyin, sonra 1. terminalde Ctrl+C ile akış işini durdurun.

# Deney sayımı: Kafka'daki olaylar ile akış çıktısı (kayıp, tekrar, uyarı süresi).
# 2946 yerine üreticinin yazdığı toplamı noktasız girin ("2.946" → 2946)
docker compose exec spark spark-submit is/akis_deney.py --calisma ana --gonderilen 2946

# Olay düzeyinde iz: lag çizelgesi ve watermark örnek satırları (konu yeniden oluşturulmadan).
# Kesinti deneyinde lag komutuna olay anlarını ekleyin: --olay "20:32:41 kafka durduruldu"
docker compose exec spark spark-submit is/akis_iz.py lag --calisma ana
docker compose exec spark spark-submit is/akis_iz.py watermark --calisma ana
```

Her deney yeni bir `--calisma` adıyla ve yeniden oluşturulmuş konuyla çalışır. Aynı adla yeniden başlatılan iş
checkpoint'ten devam eder.

### Servis deposu ve pano (Z6, Z9)

```bash
docker compose --profile servis up -d                       # MongoDB (mongodb://localhost:27017); ilk seferde ~1 GB imaj iner

# Z6: akış çıktısını MongoDB'ye yükle (upsert; tekrar çalıştırmak sonucu değiştirmez). Akış çalışırken --surekli 30
docker compose exec araclar python analiz/servis_yukle.py yukle --calisma ana --toplu-anomaliler
# Z6: erişim desenleri, 1.000 sorgunun p50/p99'u, indeksli / indekssiz
docker compose exec araclar python analiz/servis_yukle.py olc --indeks-karsilastir --makine "<makine bilgisi>" --kaydet

# Z9: pano bilgisayardaki Python ile (30 s'de bir yenilenir, kanit/pano.png'ye de yazar)
python3 -m venv ~/.venv-bsm461 && source ~/.venv-bsm461/bin/activate   # PowerShell: python -m venv $HOME\.venv-bsm461; & $HOME\.venv-bsm461\Scripts\Activate.ps1
python3 -m pip install -r analiz/requirements.txt
python3 analiz/pano.py                                      # pencereyi kapatınca biter; tek görüntü için --bir-kez
```

Panonun alttaki iki grafiği yalnızca son 1 saatin anomalilerini gösterir. Akış bir saatten önce durduysa “son 1 saatte
anomali yok” yazması normaldir; dolu grafik için akış ve üretici çalışırken `servis_yukle.py yukle --calisma ana --surekli 30`
kullanın.

## K3 ölçek, veri kalitesi ve grafikler

Önkoşul: servisler açık ve S3'te toplu veri var (yukarıdaki adımlar).

```bash
docker compose exec -T araclar python analiz/olcek.py --kaydet

# Yalnızca toplu_is.py bu ham veri için henüz çalışmadıysa (yukarıdaki sırayı izlediyseniz atlayın):
docker compose exec -T spark spark-submit is/toplu_is.py --explain-dosya /tmp/k3-toplu-plan.txt

docker compose exec -T araclar python analiz/kirli_veri.py --kaydet
docker compose exec -T araclar python -m venv --system-site-packages /opt/k3-grafik
docker compose exec -T araclar /opt/k3-grafik/bin/pip install matplotlib==3.9.4
docker compose exec -T araclar /opt/k3-grafik/bin/python analiz/grafikler.py
```

Z10, Z1’in aynı UTC penceresi için kaydettiği ham satır ve bayt sayılarını denetler. Karantina ve temiz Parquet sayıları K1’in o pencereye ait çıktılarıyla eşleşmelidir. Kit DuckDB, pandas ve PyArrow içerir. Sanal ortam bu paketleri kullanır; Matplotlib kurulumu araç kapsayıcısı yeniden oluşturulduğunda tekrarlanır. Grafik betiği `s3://islenmis/sonuc/t1/` ve `t2/` altındaki Parquet verisini okur ve `kanit/grafik-1.png`, `kanit/grafik-2.png` dosyalarına yazar. Aynı ölçüm yeniden çalıştırıldığında CSV’ye ikinci kez eklenmez.

Teslim taslakları: [rapor (PDF)](rapor/taslak.pdf), [sunum (PDF)](rapor/sunum.pdf). Düzenlenebilir kaynaklar [rapor](rapor/taslak.html) ve [sunum](rapor/sunum.html) dosyalarıdır.

## Klasörler

| Klasör | İçerik |
| --- | --- |
| `is/` | Spark işleri (toplu ve akış) |
| `analiz/` | Python analiz betikleri |
| `kanit/` | Ekran görüntüleri, explain() çıktıları, ölçümler (`olcumler.csv`), kırılma deneyleri |
| `araclar/`, `bin/` | Başlangıç kitinin araçları (değiştirilmedi) |
