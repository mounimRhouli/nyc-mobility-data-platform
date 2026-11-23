"""Configuration shared by the replay producer and consumers."""
import os

VEHICLES = ('yellow', 'green', 'fhv', 'hvfhv')


def stream_year():
    year = int(os.getenv('TLC_STREAM_YEAR', '2026'))
    if not 2009 <= year <= 9999:
        raise ValueError('TLC_STREAM_YEAR must be between 2009 and 9999')
    return year


def topic_for(vehicle, year):
    if vehicle not in VEHICLES:
        raise ValueError(f'Unknown vehicle type: {vehicle}')
    name = f'KAFKA_TOPIC_{vehicle.upper()}'
    return (os.getenv(name) or (os.getenv(f'{name}_2026') if year == 2026 else None)
            or f'tlc-{vehicle}-{year}')
