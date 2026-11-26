"""Назви колонок, станції та фізичні діапазони, спільні для пайплайна і навчання."""

STATIONS = [
    "Aotizhongxin",
    "Changping",
    "Dingling",
    "Dongsi",
    "Guanyuan",
    "Gucheng",
    "Huairou",
    "Nongzhanguan",
    "Shunyi",
    "Tiantan",
    "Wanliu",
    "Wanshouxigong",
]

RAW_COLUMNS = [
    "No", "year", "month", "day", "hour",
    "PM2.5", "PM10", "SO2", "NO2", "CO", "O3",
    "TEMP", "PRES", "DEWP", "RAIN", "wd", "WSPM", "station",
]  # fmt: skip

# назва в сирих даних -> назва у сховищі
RENAME = {
    "PM2.5": "pm25",
    "PM10": "pm10",
    "SO2": "so2",
    "NO2": "no2",
    "CO": "co",
    "O3": "o3",
    "TEMP": "temp",
    "PRES": "pres",
    "DEWP": "dewp",
    "RAIN": "rain",
    "wd": "wd",
    "WSPM": "wspm",
    "station": "station",
}

MEASUREMENTS = ["pm25", "pm10", "so2", "no2", "co", "o3", "temp", "pres", "dewp", "rain", "wspm"]

# Правдоподібні фізичні діапазони; все поза ними вважаємо помилкою датчика або джерела.
RANGES = {
    "pm25": (0, 1000),
    "pm10": (0, 1000),
    "so2": (0, 1000),
    "no2": (0, 1000),
    "co": (0, 20000),
    "o3": (0, 1500),
    "temp": (-50, 55),
    "pres": (900, 1100),
    "dewp": (-60, 40),
    "rain": (0, 200),
    "wspm": (0, 60),
}

HOURS_PER_DAY = 24
MAX_PM25_NULL_RATE = 0.30
