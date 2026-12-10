import argparse
from pathlib import Path
from urllib.request import urlopen, Request
from src.pipeline import records

SOURCES = {
    "weather": (
        "moscow_weather_2025_01.json",
        "https://archive-api.open-meteo.com/v1/archive?latitude=55.75&longitude=37.62&start_date=2025-01-01&end_date=2025-01-31&hourly=temperature_2m,precipitation,wind_speed_10m,relative_humidity_2m&timezone=Europe%2FMoscow",
    ),
    "calendar": (
        "calendar_2025.xml",
        "https://xmlcalendar.ru/data/ru/2025/calendar.xml",
    ),
}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    args = parser.parse_args()
    args.data_dir.mkdir(parents=True, exist_ok=True)
    for source, (filename, url) in SOURCES.items():
        path = args.data_dir / filename
        if path.exists():
            raw = path.read_bytes()
        else:
            with urlopen(
                Request(url, headers={"User-Agent": "TelecomDataPlatform/4.0"}),
                timeout=60,
            ) as response:
                raw = response.read()
        rows = list(records(source, path, raw))
        if not rows:
            raise ValueError(f"No records: {filename}")
        if not path.exists():
            path.write_bytes(raw)
        print(f"{filename}: {len(rows)} records")


if __name__ == "__main__":
    main()
