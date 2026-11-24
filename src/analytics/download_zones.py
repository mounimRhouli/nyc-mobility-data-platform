"""Convert the official TLC taxi-zone shapefile archive to WGS84 GeoJSON."""
from __future__ import annotations

import argparse
import json
import sys
import tempfile
from io import BytesIO
from pathlib import Path
from zipfile import ZipFile

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
import shapefile
from pyproj import CRS, Transformer
from core.config.settings import settings
from src.downloads import download_file, make_session


def transform_coordinates(value, transform):
    if len(value) >= 2 and isinstance(value[0], (int, float)):
        longitude, latitude = transform(value[0], value[1])
        return [longitude, latitude]
    return [transform_coordinates(child, transform) for child in value]


def archive_to_geojson(path):
    with ZipFile(path) as archive:
        members = {}
        for extension in ('shp', 'shx', 'dbf', 'prj'):
            matches = [item for item in archive.infolist() if item.filename.lower().endswith('.' + extension)]
            if len(matches) != 1 or matches[0].file_size > 30_000_000:
                raise ValueError(f'Expected one reasonably sized .{extension} file')
            members[extension] = archive.read(matches[0])
    source_crs = CRS.from_wkt(members['prj'].decode('utf-8'))
    transformer = Transformer.from_crs(source_crs, 'EPSG:4326', always_xy=True)
    reader = shapefile.Reader(shp=BytesIO(members['shp']), shx=BytesIO(members['shx']),
                              dbf=BytesIO(members['dbf']))
    features = []
    for record in reader.iterShapeRecords():
        properties = record.record.as_dict()
        zone_id = properties.get('LocationID')
        if zone_id is None:
            raise ValueError('Zone record has no LocationID')
        geometry = record.shape.__geo_interface__
        features.append({'type': 'Feature', 'properties': {'LocationID': int(zone_id),
                         'zone': properties.get('zone'), 'borough': properties.get('borough')},
                         'geometry': {'type': geometry['type'],
                                      'coordinates': transform_coordinates(geometry['coordinates'], transformer.transform)}})
    if not features:
        raise ValueError('The zone archive contains no polygons')
    return {'type': 'FeatureCollection', 'features': features}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, default=settings.DATA_DIR / 'raw' / 'lookup' / 'taxi_zones.geojson')
    args = parser.parse_args()
    if args.output.exists():
        parser.error('output already exists')
    with tempfile.TemporaryDirectory() as directory:
        archive = Path(directory) / 'taxi_zones.zip'
        with make_session(settings.MAX_RETRIES) as session:
            download_file(f'{settings.TLC_LOOKUP_URL}/taxi_zones.zip', archive, session, settings.HTTP_TIMEOUT)
        geojson = archive_to_geojson(archive)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open('x', encoding='utf-8') as target:
        json.dump(geojson, target, separators=(',', ':'))
    print(f'Wrote {len(geojson["features"])} zone geometries to {args.output}')


if __name__ == '__main__':
    main()
