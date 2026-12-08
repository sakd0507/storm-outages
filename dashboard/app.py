"""Offline historical test-set explorer. Run with Streamlit; no Spark/GCP login needed."""
import html
import json
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from logic import (
    load_export, classification_counts, precision_recall_points, recovery_text,
    default_case, data_directory, export_stamp,
)
from scaling import scale_out, etl_scale_up, model_scale_up, SOURCE

DATA = data_directory()
TEAL, AMBER, RED, BLUE = '#12b7a4', '#f2b34a', '#ea7480', '#648cdd'
st.set_page_config(page_title='Storm Impact | Historical Outage Explorer', page_icon='⚡', layout='wide')
st.markdown('''<style>
.stApp {background: #f4f7fa;color:#182e46;}
header[data-testid="stHeader"] {background:rgba(244,247,250,.92);}
.block-container{padding-top:2rem;max-width:1480px;}
[data-testid="stSidebar"]{background:#142b43;}
[data-testid="stSidebar"] *{color:#eef6fc;}
[data-testid="stMetric"]{background:white;border:1px solid #dfe8ee;border-radius:12px;padding:17px;}
[data-testid="stMetricLabel"] p{font-size:.85rem;color:#536a80;}
[data-testid="stMetricValue"]{font-size:1.8rem;}
.hero{background:linear-gradient(110deg,#142b43,#1d4657);border-radius:17px;padding:27px 32px;color:white;margin:0 0 22px;}
.eyebrow{font-size:.76rem;letter-spacing:.16em;text-transform:uppercase;color:#8cd5cb;font-weight:700;}
.hero h1{color:white;font-size:2.3rem;line-height:1.2;margin:.4rem 0;}
.hero p{color:#d1e2ed;margin:8px 0 0;max-width:920px;font-size:1rem;}
.small-label{color:#61788a;font-size:.8rem;text-transform:uppercase;letter-spacing:.09em;}
.case-card{border:1px solid #dce6ed;border-left:5px solid #12b7a4;border-radius:12px;background:white;padding:20px 24px;margin:15px 0;}
.case-card h3{margin:.2rem 0 .5rem;font-size:1.25rem;}
div[data-testid="stTabs"] button p {font-weight:600;}
</style>''', unsafe_allow_html=True)


@st.cache_data(show_spinner=False)
def data_export(folder, stamp):
    """Cache a validated export using both files' modification stamps."""
    return load_export(folder)


def chart(fig, height=340):
    fig.update_layout(template='plotly_white', height=height, margin=dict(l=10,r=15,t=40,b=75 if height>=280 else 30),
                      paper_bgcolor='rgba(0,0,0,0)', plot_bgcolor='rgba(0,0,0,0)',
                      font=dict(family='Segoe UI, Arial', color='#29465f'), legend_title_text='',
                      legend=dict(orientation='h',yanchor='top',y=-.27,xanchor='left',x=0))
    st.plotly_chart(fig, width='stretch', config={'displayModeBar': False})


try:
    df, meta = data_export(str(DATA), export_stamp(DATA))
except (OSError, ValueError, KeyError, TypeError) as exc:
    st.error(f'The verified prediction export could not be loaded: {exc}')
    st.info('Copy predictions.parquet and manifest.json from the team dashboard package into dashboard/data, '
            'or set STORM_DASHBOARD_DATA to their directory. See dashboard/README.md for setup. '
            'No synthetic cases are substituted.')
    st.stop()

with st.sidebar:
    st.markdown('## ⚡ Storm Impact')
    st.caption('BIG DATA TECHNOLOGIES · PHASE 6')
    st.divider()
    st.markdown('**Historical test-set explorer**')
    st.write('Final team GBT models')
    st.caption(f"Run: {meta['model_run']} · Spark {meta['spark_version']}")
    st.divider()
    st.write(f"**{len(df):,}** held-out storm–county cases")
    st.write(f"**{int(df.actual_large_outage.sum()):,}** large outages")
    st.write(f"**{meta['observed_recovery_test_rows']:,}** observed recovery endpoints")
    st.divider()
    st.caption('Saved results only. No cloud jobs, retraining, or live forecast requests run from this dashboard.')

st.markdown('''<div class="hero"><div class="eyebrow">Storm-driven power outages</div>
<h1>From storm reports to outage impact.</h1>
<p>Explore held-out historical cases, compare model alerts with observed outcomes, and see where distributed processing helped.</p></div>''', unsafe_allow_html=True)
st.caption('Historical evaluation using completed NOAA reports · County-level association · Recovery is peak to 10% of peak')
explorer, performance, scaling, pipeline = st.tabs(['01  Storm explorer', '02  Model performance', '03  Scaling results', '04  Data & method'])

with explorer:
    st.subheader('Explore one historical case')
    st.write('Choose a location and storm episode. “Large outage” means the observed peak reached at least 5% of estimated county customers.')
    seed = default_case(df)
    states = sorted(df.state.unique())
    a,b,c = st.columns([1,2,1])
    state = a.selectbox('State', states, index=states.index(seed.state))
    state_cases = df.loc[df.state.eq(state)]
    counties = sorted(state_cases.county_display.unique())
    county = b.selectbox('County (FIPS)', counties, index=counties.index(seed.county_display) if seed.county_display in counties else 0)
    county_cases = state_cases.loc[state_cases.county_display.eq(county)]
    years = sorted(county_cases.year.unique(), reverse=True)
    year = c.selectbox('Year', years, index=list(years).index(seed.year) if seed.year in years else 0)
    selected = county_cases.loc[county_cases.year.eq(year)].sort_values(['ep_start_utc','pair_id'])
    labels = {r.pair_id: f"{r.ep_start_utc:%b %d, %Y · %H:%M} UTC | {r.event_types} | Episode {r.EPISODE_ID}" for r in selected.itertuples()}
    ids = selected.pair_id.tolist()
    pair_id = st.selectbox('Storm episode / county case', ids, index=ids.index(seed.pair_id) if seed.pair_id in ids else 0,
                           format_func=lambda v: labels[v])
    row = selected.loc[selected.pair_id.eq(pair_id)].iloc[0]
    st.markdown(f'''<div class="case-card"><div class="small-label">{html.escape(row.state)} · FIPS {html.escape(row.county_fips)}</div>
    <h3>{html.escape(row.county_name)} · {html.escape(str(row.event_types))}</h3>
    {row.ep_start_utc:%d %b %Y, %H:%M} → {row.ep_end_utc:%d %b %Y, %H:%M} UTC</div>''', unsafe_allow_html=True)
    m1,m2,m3,m4 = st.columns(4)
    m1.metric('Model alert', 'Large outage' if row.predicted_large_outage else 'No large outage')
    m2.metric('Observed outcome', 'Large outage' if row.actual_large_outage else 'No large outage')
    m3.metric('Model score', f'{row.score:.3f}', help='Weighted GBT score; not a calibrated probability.')
    peak = row.peak_pct_out
    m4.metric('Observed peak share', f'{peak:.1%}' if pd.notna(peak) else 'Not recorded')
    st.caption(f"{row.outcome} · Alert cutoff {meta['threshold']:.4f}, selected on validation data and fixed before test evaluation. The score is not a probability of a future outage.")
    left,right = st.columns([1.15,1])
    with left:
        st.markdown('#### Model score against the alert cutoff')
        fig=go.Figure(go.Bar(x=[row.score],y=['Score'],orientation='h',marker_color=TEAL))
        fig.add_vline(x=meta['threshold'],line_dash='dash',line_color='#b37813',annotation_text='Alert cutoff')
        fig.update_xaxes(range=[0,1],title='GBT score (0–1)')
        chart(fig,200)
    with right:
        st.markdown('#### Conditional recovery estimate')
        st.caption('If an outage occurs: estimated hours from its peak until recorded customers out fall to ≤10% of that peak.')
        r1,r2=st.columns(2)
        r1.metric('Model estimate',f'{row.predicted_recovery_hours:.1f} hours')
        actual, note = recovery_text(row)
        r2.metric('Observed recovery',actual)
        st.caption(note + ' This is not the time to restore every customer.')
    with st.expander('Case details and interpretation'):
        st.write(f"Matched outage events: {int(row.n_outage_events) if pd.notna(row.n_outage_events) else 'Unknown'} · Observed peak customers out: {int(row.peak_customers_out):,}" if pd.notna(row.peak_customers_out) else 'Observed peak customers out: not recorded')
        st.write('A storm and outage matching by time and county are associated; this does not prove that the storm caused the outage.')
        st.caption(f"Pair ID: {row.pair_id} · Episode: {row.EPISODE_ID} · Split group: {row.group_id}")
    st.markdown('#### This county’s held-out cases in the selected year')
    scatter=px.scatter(selected,x='ep_start_utc',y='score',color='outcome',
        color_discrete_map={'Correct alert':TEAL,'False alert':AMBER,'Missed large outage':RED,'Correct negative':BLUE},
        hover_data=['event_types','peak_pct_out'],labels={'ep_start_utc':'Storm start (UTC)','score':'Model score','outcome':'Outcome'})
    scatter.add_hline(y=meta['threshold'],line_dash='dash',line_color='#b37813')
    scatter.add_trace(go.Scatter(x=[row.ep_start_utc],y=[row.score],mode='markers',marker=dict(size=17,color='rgba(0,0,0,0)',line=dict(color='#142b43',width=3)),name='Selected case',hoverinfo='skip'))
    scatter.update_xaxes(range=[f'{int(year)}-01-01',f'{int(year)+1}-01-01'],tickformat='%b %Y',dtick='M3')
    chart(scatter,310)
    st.download_button('Download this county / year as CSV', selected.drop(columns=['county_display']).to_csv(index=False).encode(),
                        f'storm_cases_{row.county_fips}_{year}.csv','text/csv')

with performance:
    st.subheader('How well did the final models work?')
    st.write('Metrics below use the entire held-out test set. Explorer filters do not change these results.')
    a=meta['classification']; b=meta['recovery']; base=df.label_a.mean()
    cs=st.columns(5)
    for col,label,value in zip(cs,['PR-AUC','Precision','Recall','F1','Positive share'],
                             [f"{meta['exact_auc']['pr_auc']:.3f}",f"{a['precision']:.1%}",f"{a['recall']:.1%}",f"{a['f1']:.3f}",f'{base:.1%}']):
        col.metric(label,value)
    st.caption(f"Task A · {len(df):,} cases · Validation-selected cutoff {meta['threshold']:.4f} · PR-AUC uses the exact Spark curve · Random-ranking reference ≈ {base:.3f}")
    l,r=st.columns(2)
    with l:
        points=precision_recall_points(df)
        fig=px.line(points,x='Recall',y='Precision',color_discrete_sequence=[TEAL])
        fig.add_hline(y=base,line_dash='dot',line_color='#768a9c',annotation_text='Positive-share reference')
        fig.add_trace(go.Scatter(x=[a['recall']],y=[a['precision']],mode='markers',name='Fixed operating point',marker=dict(color=AMBER,size=12)))
        fig.update_xaxes(range=[0,1]);fig.update_yaxes(range=[0,1]);fig.update_layout(title='Precision–recall trade-off')
        chart(fig)
        st.caption('Curve groups equal scores. Headline PR-AUC uses Spark’s evaluator with downsampling disabled; it matches the team CSV within rounding.')
    with r:
        z=[[meta['tn'],meta['fp']],[meta['fn'],meta['tp']]]
        fig=go.Figure(go.Heatmap(z=z,x=['No large outage','Large outage'],y=['No large outage','Large outage'],text=z,texttemplate='%{text:,}',colorscale=[[0,'#eaf4f5'],[1,'#228d85']],showscale=False))
        fig.update_layout(title='Confusion matrix · fixed cutoff',xaxis_title='Model prediction',yaxis_title='Observed label')
        chart(fig)
    st.info('Precision answers “How many alerts were correct?” Recall answers “How many large outages were caught?” The model catches about half of large outages; false alerts remain a limitation.')
    st.markdown('#### Recovery model · observed endpoints only')
    metrics=st.columns(4)
    metrics[0].metric('Mean absolute error',f"{b['mae_hours']:.2f} h")
    metrics[1].metric('Median absolute error',f"{b['median_ae_hours']:.2f} h")
    metrics[2].metric('RMSE · log(1 + hours)',f"{b['rmse_log']:.3f}")
    metrics[3].metric('R² · log(1 + hours)',f"{b['r2_log']:.3f}")
    st.caption(f"Task B · {meta['observed_recovery_test_rows']:,} test cases with a recorded endpoint · Unknown endpoints excluded from these metrics.")
    observed=df.loc[df.recovery_status.eq('observed')].copy()
    observed['Absolute error (hours)']=(observed.actual_recovery_hours-observed.predicted_recovery_hours).abs()
    upper=float(observed['Absolute error (hours)'].quantile(.95))
    fig=px.histogram(observed.loc[observed['Absolute error (hours)'].le(upper)],x='Absolute error (hours)',nbins=45,color_discrete_sequence=[BLUE])
    fig.update_layout(title='Recovery errors · up to the 95th percentile for readability',yaxis_title='Test cases')
    chart(fig,290)
    st.caption('The chart omits the largest 5% of errors; the metrics above include all observed endpoints.')
    with st.expander('Results by year and verification details'):
        summaries=[]
        for year,part in df.groupby('year'):
            c=classification_counts(part)
            summaries.append({'Year':int(year),'Test cases':len(part),'Large outages':int(part.label_a.sum()),'Precision':c['precision'],'Recall':c['recall']})
        st.dataframe(pd.DataFrame(summaries),hide_index=True,width='stretch')
        st.write('Training populations were used to reconstruct each saved model’s preprocessing. Validation determined the alert cutoff. Test precision, recall, F1, and the recovery MAE/RMSE/R² were checked against the published rounding precision.')
        st.write('Spark downsamples AUC curves by default, and its approximate percentiles can vary with partitioning. Reported and recalculated values are retained separately; small differences do not indicate a new model or an improvement.')
        compare=[]
        for task,actual,source in [('Task A',meta['classification'],meta['source_classification']),('Task B',meta['recovery'],meta['source_recovery'])]:
            for metric,value in actual.items():
                compare.append({'Task':task,'Metric':metric,'Team CSV':source[metric],'Local export':value})
        st.dataframe(pd.DataFrame(compare),hide_index=True,width='stretch')
        st.caption(f"Exact Spark AUC with no curve downsampling: PR-AUC {meta['exact_auc']['pr_auc']:.6f}; ROC-AUC {meta['exact_auc']['roc_auc']:.6f}.")
        st.json({k:meta[k] for k in ['source_commit','model_run','exported_at','preprocessing']})

with scaling:
    st.subheader('Where did more data and more workers help?')
    st.warning('Each configuration was measured once. Small timing differences may reflect run-to-run variation. These are team-reported benchmarks, not new dashboard measurements.')
    out=scale_out()
    task=st.selectbox('Scale-out workload',out.Workload.unique())
    table=out.loc[out.Workload.eq(task)].copy()
    first,last=table.iloc[0],table.iloc[-1]
    x,y,z=st.columns(3)
    x.metric('Worker comparison',f'{int(first.Workers)} → {int(last.Workers)}')
    y.metric('Measured speedup',f'{last.Speedup:.2f}×')
    z.metric('Relative efficiency',f'{last.Efficiency:.0%}',help='Speedup divided by the worker-count increase relative to 2 workers.')
    fig=px.bar(table,x='Workers',y='Seconds',text='Seconds',color_discrete_sequence=[TEAL])
    fig.update_xaxes(type='category');fig.update_layout(title=f'{task} · {first["Timing boundary"]}')
    chart(fig,300)
    st.caption(f"Fixed input: {first.Data} · Timing boundary: {first['Timing boundary']}. Cluster creation is excluded. Timings are not comparable across different workloads.")
    st.dataframe(table,hide_index=True,width='stretch')
    st.markdown('#### Scale up the sample · hold capacity at 2 workers')
    etl=etl_scale_up();models=model_scale_up()
    l,r=st.columns(2)
    with l:
        fig=px.line(etl,x='Million readings',y=['Outage events · main step (s)','Storm pairing · main step (s)'],markers=True,color_discrete_sequence=[TEAL,BLUE])
        fig.update_layout(title='ETL workload vs input size',yaxis_title='Main-step seconds')
        chart(fig,310)
    with r:
        fig=px.line(models,x='Training share (%)',y='Fit seconds',color='Workload',markers=True,color_discrete_sequence=[TEAL,BLUE])
        fig.update_layout(title='Model fit vs training sample')
        chart(fig,310)
    st.dataframe(models,hide_index=True,width='stretch')
    st.success('Main finding: distributing the large outage-events ETL helped. GBT training gained little at this table size; building trees sequentially and coordinating workers limits the benefit.')
    st.caption(SOURCE + ' · Phase 2 whole-job seconds converted from reported minutes. Phase 3 and model timings use their reported seconds. No interpolated or projected runs are shown.')
    st.download_button('Download reported scale-out measurements',out.to_csv(index=False).encode(),'reported_scale_out.csv','text/csv')

with pipeline:
    st.subheader('What this project implements')
    st.write('Estimate large-outage impact and observed recovery duration for historical storm–county cases, while measuring the benefit of distributed Spark processing.')
    a,b,c,d=st.columns(4)
    a.metric('Raw outage readings','165.0M')
    b.metric('Outage events','584,036')
    c.metric('Storm–county pairs','235,073')
    d.metric('Modeling rows','229,553')
    st.markdown('#### Source data → distributed preparation → saved models → this explorer')
    flow=st.columns(4)
    for col,title,body in zip(flow,['01 · Sources','02 · Spark ETL','03 · Models','04 · Local demo'],[
        'County outage readings at 15-minute intervals + NOAA Storm Events reports, 2014–2022.',
        'Clean timestamps and county IDs; form outage events; match storms by location and time; build one modeling row per case.',
        'GBT classification for ≥5% peak outage; GBT regression for log(1 + observed recovery hours).',
        'Saved test predictions and verified metrics. No Spark cluster or GCP credentials needed during the presentation.']):
        with col:
            st.markdown(f'**{title}**');st.write(body)
    st.markdown('#### Data quality decisions that matter')
    st.markdown('''- Gold excluded **6,763,505 readings with null customers out** and recomputed percentages, avoiding the Silver capping bug that treated missing as 100% out.
- County FIPS stay as five-character text; storm and outage timestamps are aligned to UTC.
- Missing recovery endpoints remain unknown. They are excluded from the recovery target population, rather than assigned zero hours.
- Related storm/outage cases share a split group. The final split is grouped and random, **not a future-year test**.
- The final models drop episode-duration features. Completed weather reports still make this a retrospective evaluation.''')
    st.markdown('#### Limits to explain in class')
    for text in meta['caveats']:
        st.write('• ' + text)
    st.caption('2014 covers November–December. Coverage varies across years; estimated customer denominators use a 2022 snapshot. Weather reports do not capture grid condition, crew availability, or all outage causes.')
    st.download_button('Download export provenance',json.dumps(meta,indent=2).encode(),'dashboard_manifest.json','application/json')
    st.caption(f"Read-only source: {meta['source_bucket']} · Code snapshot: {meta['source_commit'][:12]} · Export: {meta['exported_at']}")

st.divider()
st.caption('Storm Impact · Phase 6 historical-results dashboard · Final team models · All displayed cases are held-out test records')
