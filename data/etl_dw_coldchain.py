import csv
import json
import os
import sqlite3
import urllib.request
from datetime import datetime, timezone, timedelta

CSV_INPUT_PATH = "data/log_sensor_coldchain.csv"
OUTPUT_DIR = "warehouse"
DB_PATH = os.path.join(OUTPUT_DIR, "dw_coldchain_logistics.db")

# Koordinat Koridor Distribusi Majalengka - Cirebon
LATITUDE = -6.835
LONGITUDE = 108.227
OPEN_METEO_URL = (
    f"https://api.open-meteo.com/v1/forecast?"
    f"latitude={LATITUDE}&longitude={LONGITUDE}"
    f"&daily=temperature_2m_max,relative_humidity_2m_max,wind_speed_10m_max"
    f"&timezone=Asia%2FJakarta&past_days=14&forecast_days=1"
)

NAMA_HARI_ID = [
    "Senin", "Selasa", "Rabu", "Kamis", "Jumat", "Sabtu", "Minggu"
]


def extract_sensor_csv(filepath):
    """Membaca data log telemetri sensor IoT termograf dari berkas CSV."""
    rows = []
    with open(filepath, mode="r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            rows.append(row)
    return rows


def extract_weather_api(url):
    """Mengambil data cuaca harian JSON dari Open-Meteo REST API."""
    weather_by_date = {}
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "ETL-ColdChain-DW/1.0"})
        with urllib.request.urlopen(req, timeout=15) as response:
            payload = json.loads(response.read().decode("utf-8"))
            daily = payload.get("daily", {})
            dates = daily.get("time", [])
            temp_max = daily.get("temperature_2m_max", [])
            wind_max = daily.get("wind_speed_10m_max", [])

            for i, d in enumerate(dates):
                weather_by_date[d] = {
                    "suhu_luar_maks_c": float(temp_max[i]) if temp_max[i] is not None else 31.5,
                    "kecepatan_angin_kmh": float(wind_max[i]) if wind_max[i] is not None else 12.0,
                }
    except Exception as exc:
        print(f"[PERINGATAN] Gagal mengambil Open-Meteo API ({exc}), memakai nilai fallback.")
    return weather_by_date


def klasifikasi_cuaca(suhu_luar):
    if suhu_luar >= 34.0:
        return "Panas Terik"
    elif suhu_luar >= 30.0:
        return "Cerah Hangat"
    return "Sejuk Berawan"


def klasifikasi_beban_termal(suhu_luar):
    if suhu_luar >= 34.0:
        return "Beban Tinggi"
    elif suhu_luar >= 30.5:
        return "Beban Sedang"
    return "Beban Rendah"


def transform_data(raw_rows, weather_map):
    """Membersihkan anomali sensor, membentuk dimensi, dan menghitung indikator SLA."""
    dim_waktu = {}
    dim_armada = {}
    dim_cuaca = {}
    fact_rows = []
    anomali_dibuang = []

    armada_id_lookup = {}
    cuaca_id_lookup = {}

    for row in raw_rows:
        tanggal_str = row["tanggal"].strip()
        kode_armada = row["kode_armada"].strip()
        batas_suhu = float(row["batas_suhu_maks_c"])
        suhu_kargo = float(row["suhu_kargo_c"])
        kelembapan_kargo = float(row["kelembapan_kargo_pct"])
        tegangan_v = float(row["tegangan_baterai_v"])
        bukaan_pintu = int(row["bukaan_pintu_kali"])

        # Data Cleansing: buang rekaman sensor rusak (misal +85.0 C atau tegangan 0.0 V)
        if tegangan_v <= 0.0 or suhu_kargo > 50.0 or suhu_kargo < -50.0:
            anomali_dibuang.append(
                f"{tanggal_str} | {kode_armada} ({row['koridor_rute']}) -> suhu={suhu_kargo} C, tegangan={tegangan_v} V"
            )
            continue

        # 1. Dimensi Waktu
        dt = datetime.strptime(tanggal_str, "%Y-%m-%d")
        id_waktu = int(dt.strftime("%Y%m%d"))
        if id_waktu not in dim_waktu:
            kuartal = (dt.month - 1) // 3 + 1
            dim_waktu[id_waktu] = {
                "id_waktu": id_waktu,
                "tanggal": tanggal_str,
                "nama_hari": NAMA_HARI_ID[dt.weekday()],
                "bulan": dt.month,
                "kuartal": kuartal,
                "tahun": dt.year,
            }

        # 2. Dimensi Armada Reefer
        if kode_armada not in armada_id_lookup:
            new_aid = len(armada_id_lookup) + 1
            armada_id_lookup[kode_armada] = new_aid
            dim_armada[new_aid] = {
                "id_armada": new_aid,
                "kode_armada": kode_armada,
                "koridor_rute": row["koridor_rute"].strip(),
                "jenis_muatan": row["jenis_muatan"].strip(),
                "batas_suhu_maks_c": batas_suhu,
            }
        id_armada = armada_id_lookup[kode_armada]

        # 3. Dimensi Cuaca Rute (dari Open-Meteo API)
        cuaca = weather_map.get(
            tanggal_str,
            {"suhu_luar_maks_c": 32.0, "kecepatan_angin_kmh": 11.5},
        )
        suhu_luar = round(cuaca["suhu_luar_maks_c"], 1)
        angin_kmh = round(cuaca["kecepatan_angin_kmh"], 1)
        kat_cuaca = klasifikasi_cuaca(suhu_luar)
        beban_termal = klasifikasi_beban_termal(suhu_luar)
        cuaca_key = (kat_cuaca, suhu_luar, angin_kmh, beban_termal)

        if cuaca_key not in cuaca_id_lookup:
            new_cid = len(cuaca_id_lookup) + 1
            cuaca_id_lookup[cuaca_key] = new_cid
            dim_cuaca[new_cid] = {
                "id_cuaca": new_cid,
                "kategori_cuaca": kat_cuaca,
                "suhu_luar_maks_c": suhu_luar,
                "kecepatan_angin_kmh": angin_kmh,
                "beban_termal_lingkungan": beban_termal,
            }
        id_cuaca = cuaca_id_lookup[cuaca_key]

        # 4. Metrik Turunan Tabel Fakta
        selisih_ambang = round(batas_suhu - suhu_kargo, 2)
        deviasi_positif = max(0.0, suhu_kargo - batas_suhu)
        indeks_stabilitas = round(
            max(0.0, min(100.0, 100.0 - (bukaan_pintu * 2.5) - (deviasi_positif * 10.0))),
            2,
        )
        status_sla = "Sesuai SLA" if suhu_kargo <= batas_suhu else "Penyimpangan Suhu"

        fact_rows.append({
            "id_fakta": len(fact_rows) + 1,
            "id_waktu": id_waktu,
            "id_armada": id_armada,
            "id_cuaca": id_cuaca,
            "suhu_kargo_c": suhu_kargo,
            "kelembapan_kargo_pct": kelembapan_kargo,
            "bukaan_pintu_kali": bukaan_pintu,
            "selisih_suhu_ambang": selisih_ambang,
            "indeks_stabilitas_dingin": indeks_stabilitas,
            "status_kepatuhan_sla": status_sla,
        })

    return (
        list(dim_waktu.values()),
        list(dim_armada.values()),
        list(dim_cuaca.values()),
        fact_rows,
        anomali_dibuang,
    )


def export_csv(filepath, rows):
    if not rows:
        return
    with open(filepath, mode="w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)


def load_to_warehouse(dim_waktu, dim_armada, dim_cuaca, fact_rows, anomali_dibuang):
    """Memuat hasil Star Schema ke SQLite DB, 4 berkas CSV, dan laporan ringkasan."""
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    if os.path.exists(DB_PATH):
        os.remove(DB_PATH)

    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()

    cur.executescript("""
        CREATE TABLE dim_waktu (
            id_waktu INTEGER PRIMARY KEY,
            tanggal TEXT NOT NULL,
            nama_hari TEXT NOT NULL,
            bulan INTEGER NOT NULL,
            kuartal INTEGER NOT NULL,
            tahun INTEGER NOT NULL
        );

        CREATE TABLE dim_armada_reefer (
            id_armada INTEGER PRIMARY KEY,
            kode_armada TEXT NOT NULL,
            koridor_rute TEXT NOT NULL,
            jenis_muatan TEXT NOT NULL,
            batas_suhu_maks_c REAL NOT NULL
        );

        CREATE TABLE dim_cuaca_rute (
            id_cuaca INTEGER PRIMARY KEY,
            kategori_cuaca TEXT NOT NULL,
            suhu_luar_maks_c REAL NOT NULL,
            kecepatan_angin_kmh REAL NOT NULL,
            beban_termal_lingkungan TEXT NOT NULL
        );

        CREATE TABLE fact_pengiriman_coldchain (
            id_fakta INTEGER PRIMARY KEY,
            id_waktu INTEGER NOT NULL,
            id_armada INTEGER NOT NULL,
            id_cuaca INTEGER NOT NULL,
            suhu_kargo_c REAL NOT NULL,
            kelembapan_kargo_pct REAL NOT NULL,
            bukaan_pintu_kali INTEGER NOT NULL,
            selisih_suhu_ambang REAL NOT NULL,
            indeks_stabilitas_dingin REAL NOT NULL,
            status_kepatuhan_sla TEXT NOT NULL,
            FOREIGN KEY (id_waktu) REFERENCES dim_waktu(id_waktu),
            FOREIGN KEY (id_armada) REFERENCES dim_armada_reefer(id_armada),
            FOREIGN KEY (id_cuaca) REFERENCES dim_cuaca_rute(id_cuaca)
        );
    """)

    cur.executemany(
        "INSERT INTO dim_waktu VALUES (:id_waktu, :tanggal, :nama_hari, :bulan, :kuartal, :tahun)",
        dim_waktu,
    )
    cur.executemany(
        "INSERT INTO dim_armada_reefer VALUES (:id_armada, :kode_armada, :koridor_rute, :jenis_muatan, :batas_suhu_maks_c)",
        dim_armada,
    )
    cur.executemany(
        "INSERT INTO dim_cuaca_rute VALUES (:id_cuaca, :kategori_cuaca, :suhu_luar_maks_c, :kecepatan_angin_kmh, :beban_termal_lingkungan)",
        dim_cuaca,
    )
    cur.executemany(
        """INSERT INTO fact_pengiriman_coldchain VALUES (
            :id_fakta, :id_waktu, :id_armada, :id_cuaca,
            :suhu_kargo_c, :kelembapan_kargo_pct, :bukaan_pintu_kali,
            :selisih_suhu_ambang, :indeks_stabilitas_dingin, :status_kepatuhan_sla
        )""",
        fact_rows,
    )

    conn.commit()
    conn.close()

    # Ekspor 4 tabel Star Schema ke CSV
    export_csv(os.path.join(OUTPUT_DIR, "dim_waktu.csv"), dim_waktu)
    export_csv(os.path.join(OUTPUT_DIR, "dim_armada_reefer.csv"), dim_armada)
    export_csv(os.path.join(OUTPUT_DIR, "dim_cuaca_rute.csv"), dim_cuaca)
    export_csv(os.path.join(OUTPUT_DIR, "fact_pengiriman_coldchain.csv"), fact_rows)

    # Buat laporan ringkasan otomatis
    wib = timezone(timedelta(hours=7))
    waktu_eksekusi = datetime.now(wib).strftime("%Y-%m-%d %H:%M:%S WIB")
    rata_stabilitas = round(
        sum(r["indeks_stabilitas_dingin"] for r in fact_rows) / len(fact_rows), 2
    )
    jumlah_patuh = sum(1 for r in fact_rows if r["status_kepatuhan_sla"] == "Sesuai SLA")

    ringkasan_path = os.path.join(OUTPUT_DIR, "laporan_ringkasan_etl.md")
    with open(ringkasan_path, mode="w", encoding="utf-8") as f:
        f.write("# Laporan Eksekusi Otomatis ETL Data Warehouse Cold Chain Logistics\n\n")
        f.write(f"- **Penyusun:** Dimas Aditya Surya (NIM: 2401010087)\n")
        f.write(f"- **Waktu Eksekusi Pipeline:** {waktu_eksekusi}\n")
        f.write(f"- **Total Baris Fakta Valid (`fact_pengiriman_coldchain`):** {len(fact_rows)} baris\n")
        f.write(f"- **Tingkat Kepatuhan Suhu SLA:** {jumlah_patuh} dari {len(fact_rows)} perjalanan\n")
        f.write(f"- **Rata-rata Indeks Stabilitas Pendinginan:** {rata_stabilitas} / 100\n\n")
        f.write("## Log Data Cleansing (Anomali Sensor Dibuang)\n")
        if anomali_dibuang:
            for item in anomali_dibuang:
                f.write(f"- `{item}`\n")
        else:
            f.write("- Tidak ditemukan anomali.\n")


if __name__ == "__main__":
    print("=== Memulai Pipeline ETL Data Warehouse Cold Chain Logistics ===")
    raw_sensor = extract_sensor_csv(CSV_INPUT_PATH)
    weather_data = extract_weather_api(OPEN_METEO_URL)
    d_waktu, d_armada, d_cuaca, f_coldchain, anomali = transform_data(raw_sensor, weather_data)
    load_to_warehouse(d_waktu, d_armada, d_cuaca, f_coldchain, anomali)
    print(f"Selesai! {len(f_coldchain)} baris fakta dimuat ke {DB_PATH}. Anomali dibuang: {len(anomali)}.")
