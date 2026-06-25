import pandas as pd
import json
import time
from kafka import KafkaProducer

# ==========================================
# 1. KONFIGURASI KAFKA & FILE
# ==========================================
KAFKA_TOPIC = 'us-accidents-topic'
KAFKA_SERVER = 'localhost:9092'
CSV_FILE_PATH = 'US_Accidents.csv' # Ganti dengan nama file CSV aslimu jika berbeda

# Inisialisasi Kafka Producer
# value_serializer mengubah data dictionary Python menjadi format JSON yang siap dikirim
producer = KafkaProducer(
    bootstrap_servers=[KAFKA_SERVER],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

print(f"=== Memulai Simulasi Streaming ke Topik: {KAFKA_TOPIC} ===")

# ==========================================
# 2. PROSES BACA DAN KIRIM DATA (STREAMING)
# ==========================================
def stream_data():
    try:
        columns_to_read = [
            'ID', 'Start_Time', 'Temperature(F)', 'Visibility(mi)',
            'Humidity(%)', 'Weather_Condition', 'Junction', 'Traffic_Signal'
        ]
 
        print("[INFO] Membaca dataset...")
        df = pd.read_csv(CSV_FILE_PATH, usecols=columns_to_read)
 
        # Handle nilai NaN
        df = df.where(pd.notnull(df), None)
 
        # Konversi Start_Time ke datetime dan buang yang invalid
        df['Start_Time'] = pd.to_datetime(df['Start_Time'], errors='coerce')
        df = df.dropna(subset=['Start_Time'])
 
        # Kelompokkan data per window 1 jam
        # Ini mensimulasikan data realtime yang datang per jam
        df['Hour_Group'] = df['Start_Time'].dt.floor('h')
        grouped = df.groupby('Hour_Group')
 
        total_groups = len(grouped)
        print(f"[INFO] Total window jam yang akan dikirim: {total_groups}")
        print(f"[INFO] Mulai streaming data per window jam...\n")
 
        for i, (hour, group) in enumerate(grouped):
            row_count = 0
 
            # Kirim semua baris dalam satu window jam ke Kafka
            for _, row in group.iterrows():
                data_payload = {
                    "ID": str(row['ID']),
                    "Start_Time": str(row['Start_Time']),
                    "Temperature(F)": float(row['Temperature(F)']) if row['Temperature(F)'] is not None else 0.0,
                    "Visibility(mi)": float(row['Visibility(mi)']) if row['Visibility(mi)'] is not None else 0.0,
                    "Humidity(%)": float(row['Humidity(%)']) if row['Humidity(%)'] is not None else 0.0,
                    "Weather_Condition": str(row['Weather_Condition']) if row['Weather_Condition'] is not None else "Clear",
                    "Junction": bool(row['Junction']),
                    "Traffic_Signal": bool(row['Traffic_Signal'])
                }
                producer.send(KAFKA_TOPIC, value=data_payload)
                row_count += 1
 
            # Pastikan semua baris window jam ini sudah terkirim ke Kafka
            producer.flush()
            print(f"[LOG] Window {hour} → {row_count} baris dikirim | Progress: {i+1}/{total_groups}")
 
            # Jeda 5 detik antar window jam
            # Mensimulasikan pergantian jam secara realtime
            # Aman untuk RAM 8GB karena tidak spam data terus-menerus
            time.sleep(0.1)
 
    except FileNotFoundError:
        print(f"ERROR: File CSV '{CSV_FILE_PATH}' tidak ditemukan.")
    except Exception as e:
        print(f"ERROR: Terjadi kesalahan - {e}")
    finally:
        producer.flush()
        producer.close()
        print("\n=== Streaming Selesai / Dihentikan ===")
 
# Jalankan fungsi utama
if __name__ == "__main__":
    stream_data()