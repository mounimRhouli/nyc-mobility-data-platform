"""Review model feature shifts against training statistics."""
import os
import pandas as pd
import streamlit as st
from pymongo import MongoClient

st.set_page_config(page_title='Model monitoring', page_icon='📈', layout='wide')
st.title('Anomaly model monitoring')
st.caption('Heuristic feature-mean shifts against training statistics; not a measure of model accuracy.')

@st.cache_resource
def mongo_client():
    return MongoClient(host=os.getenv('MONGO_HOST', 'mongodb'),
                       port=int(os.getenv('MONGO_PORT', '27017')),
                       username=os.getenv('MONGO_USER', 'admin'),
                       password=os.getenv('MONGO_PASSWORD', 'password123'),
                       authSource=os.getenv('MONGO_AUTH_DB', 'admin'), serverSelectionTimeoutMS=3000)

try:
    db = mongo_client()[os.getenv('MONGO_DB_GOLD_STREAM', 'tlc_gold_stream')]
    reports = list(db['stream_model_monitor'].find({}, {'_id': 0}).sort('updated_at', -1).limit(20))
except Exception as exc:
    st.error(f'Could not load model monitoring data: {exc}')
    st.stop()
if not reports:
    st.info('No model monitoring reports are available yet.')
    st.stop()
report = reports[0]
columns = st.columns(3)
columns[0].metric('Records scored', f"{report.get('records_scored', 0):,}")
columns[1].metric('Flagged fraction', f"{report.get('anomaly_rate', 0):.2%}")
columns[2].metric('Replay year', str(report.get('stream_year', 'Unknown')))
st.caption(f"Model {report.get('model_version', 'unknown')} · updated {report.get('updated_at', 'unknown')}")
features = pd.DataFrame(report.get('features') or [])
if not features.empty:
    if features['review'].any():
        st.warning('At least one feature mean is three or more training scaler units from its training mean. Review the data and model.')
    st.dataframe(features, use_container_width=True, hide_index=True)
else:
    st.info('No feature metrics were recorded.')
st.caption('Missing inputs are counted before the model fills them with zero. A mean shift is a review signal, not proof of drift or a reason to retrain automatically. The scaler uses a fallback scale of 1 for constant training features.')
