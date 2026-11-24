"""Interactive forecast evaluation on a user-provided hourly demand CSV."""
import pandas as pd
import plotly.express as px
import streamlit as st

from src.analytics.forecast import weekly_naive_backtest
from src.analytics.compare_forecasts import compare_forecasts
from src.dashboard.forecast import parse_hourly_frame

st.set_page_config(page_title='Forecast evaluation', page_icon='📉', layout='wide')
st.title('Demand forecast evaluation')
st.caption('Upload hourly demand with timestamp and trips columns. Metrics describe historical holdout periods, not future guarantees.')
source = st.file_uploader('Hourly demand CSV', type=['csv'])
if source is None:
    st.info('Export hourly demand using the command in the README, then upload it here.')
    st.stop()
try:
    observations = parse_hourly_frame(pd.read_csv(source))
    if len(observations) < 2:
        raise ValueError('At least two rows are required')
    max_holdout = min(168, len(observations) - 1)
    holdout = 1 if max_holdout == 1 else st.slider('Holdout hours', 1, max_holdout, min(24, max_holdout))
    cutoff = observations[-holdout][0]
    report = weekly_naive_backtest(observations, cutoff)
except Exception as exc:
    st.error(f'Could not evaluate this dataset: {exc}')
    st.stop()

columns = st.columns(3)
columns[0].metric('Holdout hours', report['observations'])
columns[1].metric('Baseline coverage', f"{report['coverage']:.1%}" if report['coverage'] is not None else 'N/A')
columns[2].metric('Weekly baseline MAE', f"{report['mae']:.2f}" if report['mae'] is not None else 'N/A')
if report['results']:
    frame = pd.DataFrame(report['results'])
    plot = frame.melt(id_vars=['timestamp'], value_vars=['actual', 'predicted'], var_name='series', value_name='trips')
    st.plotly_chart(px.line(plot, x='timestamp', y='trips', color='series',
                           title='Observed and weekly baseline'), use_container_width=True)
else:
    st.info('No matching prior-week hours are available for the holdout.')

st.caption('The weekly chart is rolling: earlier observed holdout hours may inform predictions a week later.')
if st.button('Run fixed-origin SARIMA comparison'):
    try:
        with st.spinner('Fitting SARIMA; this can take time...'):
            comparison = compare_forecasts(observations, cutoff)
        st.json(comparison)
        if not comparison['sarima_converged']:
            st.warning('SARIMA did not converge; interpret its error cautiously.')
        st.caption('The SARIMA comparison and its weekly baseline use only data available before the holdout starts.')
    except Exception as exc:
        st.error(f'Could not fit the comparison: {exc}')
