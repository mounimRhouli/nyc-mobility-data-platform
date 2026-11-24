"""Recent pipeline runs and quality checks."""
import os

import pandas as pd
import streamlit as st
from pymongo import MongoClient

from src.dashboard.quality import summarize_run

st.set_page_config(page_title='Pipeline quality', page_icon='📋', layout='wide')
st.title('Pipeline quality and health')
st.caption('Recent audit records. Missing measurements are shown as empty values.')

@st.cache_resource
def mongo_client():
    return MongoClient(host=os.getenv('MONGO_HOST', 'mongodb'),
                       port=int(os.getenv('MONGO_PORT', '27017')),
                       username=os.getenv('MONGO_USER', 'admin'),
                       password=os.getenv('MONGO_PASSWORD', 'password123'),
                       authSource=os.getenv('MONGO_AUTH_DB', 'admin'),
                       serverSelectionTimeoutMS=3000)

source_name = st.selectbox('Audit dataset', ['Notebook and replay', 'Managed monthly'])
database_name = (os.getenv('MONGO_DB_AUDIT', 'tlc_audit') if source_name == 'Notebook and replay'
                 else os.getenv('BATCH_DB_AUDIT', 'tlc_batch_audit'))
try:
    db = mongo_client()[database_name]
    docs = list(db.pipeline_runs.find({}, {'_id': 0}).sort('start_time', -1).limit(200))
except Exception as exc:
    st.error(f'Could not load audit records: {exc}')
    st.stop()

if not docs:
    st.info('No pipeline audit records are available yet.')
    st.stop()

pipelines = sorted({doc.get('pipeline_name') for doc in docs if doc.get('pipeline_name')})
selected = st.multiselect('Pipeline', pipelines, default=pipelines)
filtered = [doc for doc in docs if doc.get('pipeline_name') in selected]
if not filtered:
    st.info('No runs match the selected pipelines.')
    st.stop()

rows = [summarize_run(doc) for doc in filtered]
latest = rows[0]
cols = st.columns(3)
cols[0].metric('Latest status', latest['status'] or 'Unknown')
cols[1].metric('Latest run', latest['started'] or 'Unknown')
cols[2].metric('Runs shown', len(rows))
threshold = st.slider('Quarantine alert threshold (%)', 0.0, 100.0, 5.0, 0.5)
if str(latest['status']).upper() in {'FAILED', 'FAILURE'}:
    st.error('The latest selected pipeline run failed.')
if latest['quarantine_rate'] is not None and latest['quarantine_rate'] > 0 and latest['quarantine_rate'] * 100 >= threshold:
    st.warning(f"Latest run quarantine rate is {latest['quarantine_rate']:.2%}.")
run_frame = pd.DataFrame(rows)
st.dataframe(run_frame, use_container_width=True, hide_index=True)
trend = run_frame.dropna(subset=['started', 'quarantine_rate']).copy()
if not trend.empty:
    trend['started'] = pd.to_datetime(trend['started'], utc=True, errors='coerce')
    trend = trend.dropna(subset=['started']).sort_values('started')
    if not trend.empty:
        st.subheader('Quarantine rate over recent runs')
        st.line_chart(trend.set_index('started')['quarantine_rate'])

checks = []
for doc in filtered:
    for check in doc.get('quality_checks') or []:
        checks.append({'pipeline': doc.get('pipeline_name'), 'run': doc.get('execution_id'),
                       'check': check.get('check_name'), 'dataset': check.get('dataset'),
                       'status': check.get('status'), 'checked': check.get('records_checked'),
                       'failed': check.get('records_failed'), 'failure_rate': check.get('failure_rate')})
st.subheader('Quality checks')
if checks:
    st.dataframe(pd.DataFrame(checks), use_container_width=True, hide_index=True)
else:
    st.info('The selected runs do not contain individual quality checks.')
