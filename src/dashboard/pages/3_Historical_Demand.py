"""Historical demand analytics from Gold aggregates."""
import os
import json

import pandas as pd
import plotly.express as px
import streamlit as st
from pymongo import MongoClient

from src.dashboard.demand import compare_totals, demand_pipeline, zone_demand_pipeline
from core.config.settings import settings

st.set_page_config(page_title='Historical demand', page_icon='🚕', layout='wide')
st.title('Historical taxi demand')
st.caption('Gold-layer trip counts; filtering is performed by MongoDB. These are published historical records.')

@st.cache_resource
def mongo_client():
    return MongoClient(host=os.getenv('MONGO_HOST', 'mongodb'),
                       port=int(os.getenv('MONGO_PORT', '27017')),
                       username=os.getenv('MONGO_USER', 'admin'),
                       password=os.getenv('MONGO_PASSWORD', 'password123'),
                       authSource=os.getenv('MONGO_AUTH_DB', 'admin'),
                       serverSelectionTimeoutMS=3000)

source_name = st.selectbox('Gold dataset', ['Notebook Gold', 'Managed monthly Gold'])
database_name = (os.getenv('MONGO_DB_GOLD', 'tlc_gold') if source_name == 'Notebook Gold'
                 else os.getenv('BATCH_DB_GOLD', 'tlc_batch_gold'))
try:
    collection = mongo_client()[database_name]['mart_demand_volume']
    years = sorted(value for value in collection.distinct('year') if isinstance(value, int))
except Exception as exc:
    st.error(f'Could not load the demand mart: {exc}')
    st.stop()
if not years:
    st.info('No historical demand data is available. Run the Gold marts notebook first.')
    st.stop()

year = st.selectbox('Year', years, index=len(years)-1)
try:
    vehicles = sorted(v for v in collection.distinct('vehicle_type', {'year': year}) if isinstance(v, str))
    boroughs = sorted(v for v in collection.distinct('borough', {'year': year}) if isinstance(v, str))
    selected_vehicles = st.multiselect('Vehicle types', vehicles, default=vehicles)
    selected_boroughs = st.multiselect('Pickup boroughs', boroughs, default=boroughs)
    pipeline = demand_pipeline(year, selected_vehicles, selected_boroughs)
    records = list(collection.aggregate(pipeline, allowDiskUse=True)) if pipeline else []
except Exception as exc:
    st.error(f'Could not query demand: {exc}')
    st.stop()
if not records:
    st.info('No rows match the selected filters.')
    st.stop()

frame = pd.DataFrame(records)
st.metric('Trips in selected data', f"{int(frame['trips'].sum()):,}")
monthly = frame.groupby('month', as_index=False)['trips'].sum()
st.plotly_chart(px.bar(monthly, x='month', y='trips', title='Trips by month'), use_container_width=True)
months = sorted(monthly['month'].dropna().astype(int).unique())
if len(months) >= 2:
    st.subheader('Compare months')
    left, right = st.columns(2)
    baseline_month = left.selectbox('Baseline month', months, index=0)
    comparison_month = right.selectbox('Comparison month', months, index=len(months)-1)
    baseline = int(monthly.loc[monthly['month'] == baseline_month, 'trips'].sum())
    current = int(monthly.loc[monthly['month'] == comparison_month, 'trips'].sum())
    comparison = compare_totals(baseline, current)
    relative = comparison['relative_change']
    st.metric('Trips in comparison month', f'{current:,}',
              delta=f'{comparison["difference"]:+,} trips' + (f' ({relative:+.1%})' if relative is not None else ''))
hourly = frame.groupby(['month', 'hour'])['trips'].sum().unstack(fill_value=0)
st.plotly_chart(px.imshow(hourly, aspect='auto', labels={'x': 'Hour', 'y': 'Month', 'color': 'Trips'},
                         title='Demand by month and pickup hour'), use_container_width=True)
by_borough = frame.groupby('borough', as_index=False)['trips'].sum().sort_values('trips', ascending=False)
st.plotly_chart(px.bar(by_borough, x='borough', y='trips', title='Trips by pickup borough'), use_container_width=True)


st.subheader('Pickup zones')
map_path = settings.DATA_DIR / 'raw' / 'lookup' / 'taxi_zones.geojson'
if not map_path.exists():
    st.info('Run `python src/analytics/download_zones.py` to prepare the official TLC zone map.')
else:
    try:
        with map_path.open(encoding='utf-8') as source:
            zones = json.load(source)
        zone_rows = list(collection.aggregate(
            zone_demand_pipeline(year, selected_vehicles, selected_boroughs), allowDiskUse=True))
        if zone_rows:
            zone_frame = pd.DataFrame(zone_rows)
            fig = px.choropleth_mapbox(zone_frame, geojson=zones, locations='pickup_zone_id',
                featureidkey='properties.LocationID', color='trips', hover_name='zone_name',
                mapbox_style='carto-positron', center={'lat': 40.73, 'lon': -73.94}, zoom=9,
                opacity=0.65, title='Trips by pickup zone')
            fig.update_layout(margin={'r': 0, 't': 45, 'l': 0, 'b': 0})
            st.plotly_chart(fig, use_container_width=True)
            st.caption('Some TLC location IDs do not have a mapped polygon. Map tiles require network access.')
        else:
            st.info('No mapped pickup zones match the selected filters.')
    except Exception as exc:
        st.error(f'Could not load the zone map: {exc}')
