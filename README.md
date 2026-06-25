# AccidentPrediction

## Deskripsi

AccidentPrediction merupakan proyek Big Data berbasis **Kappa Architecture** yang dibangun untuk memproses data kecelakaan lalu lintas secara **real-time**. Sistem menggunakan **Apache Kafka** sebagai media ingest data, **Apache Spark Structured Streaming** untuk preprocessing dan prediksi menggunakan **Random Forest Regression**, **ClickHouse** sebagai basis data analitik, serta **Streamlit** dan **Grafana** sebagai media visualisasi.

## Teknologi yang Digunakan

- Python
- Apache Kafka
- Apache Spark Structured Streaming
- ClickHouse
- Docker Desktop
- Streamlit
- Grafana
- Scikit-learn

## Dataset

Dataset yang digunakan adalah **US Accidents** yang dapat diunduh melalui Kaggle:

https://www.kaggle.com/datasets/sobhanmoosavi/us-accidents

> Dataset tidak disertakan dalam repository karena ukuran file yang besar.

## Cara Menjalankan

1. Clone repository.
2. Install seluruh dependency yang diperlukan.
3. Jalankan Docker Desktop.
4. Jalankan container menggunakan:

```bash
docker compose up -d
```

5. Jalankan Kafka Producer.

```bash
python producer.py
```

6. Jalankan Spark Structured Streaming.

```bash
python spark_processor.py
```

7. Jalankan dashboard Streamlit.

```bash
streamlit run streamlit_app.py
```

8. Akses dashboard Grafana melalui browser.

## Struktur Repository

```text
AccidentPrediction
│
├── producer.py
├── spark_processor.py
├── streamlit_app.py
├── train_model.py
├── docker-compose.yml
├── requirements.txt
├── README.md
└── .gitignore
```

## Lisensi

Repository ini dibuat untuk keperluan pembelajaran dan pengembangan proyek mata kuliah Big Data.