"""Reconstruct train-only preprocessing and score SAVED team models; never retrain them.

Run on a personal local snapshot with Spark 3.5.3. Source data/model folders are
read-only. All export/preprocessor writes require a fresh output directory.
"""
import argparse,csv,json,math,hashlib
from pathlib import Path
from datetime import datetime,timezone

DROP={'f_episode_hours','f_long_episode'}
SOURCE_COMMIT = '7d69a5dd47847195e52adcc585e8cb2706886888'
SOURCE_BUCKET = 'gs://storm-outages/gold_sakshi'
SPARK_VERSION = '3.5.3'
SNAPSHOT_DIRECTORIES = (
    'model_table', 'storm_outage_pairs', 'county_quality',
    'models/task_a_no_episode/gbt', 'models/task_b_no_episode/gbt',
    'results/phase4/task_a_no_episode/metrics',
    'results/phase4/task_b_no_episode/metrics',
)


def parse_export_args(argv=None):
    """Validate local paths before importing Spark or starting a session."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--snapshot', type=Path, required=True,
                        help='Read-only local snapshot of the pinned final team run.')
    parser.add_argument('--out', type=Path, required=True,
                        help='Fresh local output directory, separate from the snapshot.')
    args = parser.parse_args(argv)
    src, out = args.snapshot.expanduser().resolve(), args.out.expanduser().resolve()
    if out == src or out.is_relative_to(src) or src.is_relative_to(out):
        parser.error('Input and output must be separate, non-nested directories.')
    if out.exists():
        parser.error('Choose a fresh output directory; existing exports are never overwritten.')
    missing = [name for name in SNAPSHOT_DIRECTORIES if not (src / name).is_dir()]
    if missing:
        parser.error('Snapshot is incomplete; missing directories: ' + ', '.join(missing))
    return src, out

def threshold_on_validation(rows):
    rows=sorted(rows,reverse=True);total=sum(y for _,y in rows)
    best=(0.,.5);tp=fp=0
    for i,(p,y) in enumerate(rows):
        tp+=y;fp+=1-y
        if i+1<len(rows) and rows[i+1][0]==p:continue
        precision=tp/(tp+fp);recall=tp/total if total else 0.
        f1=2*precision*recall/(precision+recall) if precision+recall else 0.
        if f1>best[0]:best=(f1,p)
    return best[1]

def read_metrics(folder):
    rows=[]
    for f in Path(folder).glob('part-*.csv'):
        with f.open() as s:rows.extend(csv.DictReader(s))
    return next(r for r in rows if r['model']=='gbt' and r['split']=='test')

def check_metrics(actual,expected,tolerance):
    for k,v in actual.items():
        if not math.isfinite(v) or abs(v-float(expected[k]))>tolerance:
            raise ValueError(f'Metric reproduction failed: {k}: {v} vs {expected[k]}')

def main(argv=None):
    src, out = parse_export_args(argv)
    from pyspark.sql import SparkSession,functions as F
    from pyspark.ml import Pipeline
    from pyspark.ml.feature import StringIndexer,OneHotEncoder,VectorAssembler,StandardScaler
    from pyspark.ml.classification import GBTClassificationModel
    from pyspark.ml.regression import GBTRegressionModel
    from pyspark.ml.functions import vector_to_array
    from pyspark.ml.evaluation import BinaryClassificationEvaluator,RegressionEvaluator
    spark=SparkSession.builder.appName('personal_phase6_export_saved_models').config('spark.sql.session.timeZone','UTC').getOrCreate()
    try:
        if spark.version != SPARK_VERSION:
            raise ValueError(f'This pinned exporter requires Spark {SPARK_VERSION}, got {spark.version}.')
        spark.sparkContext.setLogLevel('WARN')
        t=spark.read.parquet(str(src/'model_table'))
        if t.groupBy('pair_id').count().where('count>1').limit(1).count():raise ValueError('Duplicate pair IDs')
        cols=sorted(c for c in t.columns if c.startswith('f_') and not c.startswith('f_cat_') and c not in DROP)
        out.mkdir(parents=True)
        def prep(label,name):
            population=t.where(F.col(label).isNotNull());train=population.where("split='train'")
            pipeline=Pipeline(stages=[StringIndexer(inputCol='f_cat_st',outputCol='st_idx',handleInvalid='keep'),
                OneHotEncoder(inputCols=['st_idx'],outputCols=['st_oh'],handleInvalid='keep'),
                VectorAssembler(inputCols=cols+['st_oh'],outputCol='x'),
                StandardScaler(inputCol='x',outputCol='x_scaled',withMean=False,withStd=True)])
            fitted=pipeline.fit(train);fitted.write().save(str(out/'preprocessing'/name))
            print('PREPROCESSOR_RECONSTRUCTED',name,train.count(),flush=True)
            return fitted,population
        pa,ta=prep('label_a','task_a');ma=GBTClassificationModel.load(str(src/'models/task_a_no_episode/gbt'))
        va=ma.transform(pa.transform(ta.where("split='val'"))).withColumn('score',vector_to_array('probability')[1]).cache()
        cutoff=threshold_on_validation([(r.score,r.label_a) for r in va.select('score','label_a').collect()])
        expected_a=read_metrics(src/'results/phase4/task_a_no_episode/metrics')
        if abs(cutoff-float(expected_a['threshold']))>.00006:raise ValueError('Reconstructed cutoff does not match saved metrics')
        tests=ta.where("split='test'")
        prediction=ma.transform(pa.transform(tests)).withColumn('score',vector_to_array('probability')[1]).cache()
        if prediction.count()!=35052:raise ValueError('Unexpected team test population; verify snapshot version')
        matrix=prediction.agg(F.sum(((F.col('score')>=cutoff)&(F.col('label_a')==1)).cast('int')).alias('tp'),
            F.sum(((F.col('score')>=cutoff)&(F.col('label_a')==0)).cast('int')).alias('fp'),
            F.sum(((F.col('score')<cutoff)&(F.col('label_a')==1)).cast('int')).alias('fn')).first()
        precision=matrix.tp/(matrix.tp+matrix.fp);recall=matrix.tp/(matrix.tp+matrix.fn)
        actual_a=dict(pr_auc=BinaryClassificationEvaluator(labelCol='label_a',rawPredictionCol='score',metricName='areaUnderPR').evaluate(prediction),
            roc_auc=BinaryClassificationEvaluator(labelCol='label_a',rawPredictionCol='score',metricName='areaUnderROC').evaluate(prediction),
            precision=precision,recall=recall,f1=2*precision*recall/(precision+recall))
        print('CLASSIFICATION_DIAGNOSTICS',actual_a,'matrix',matrix,'cutoff',cutoff,'partitions',prediction.rdd.getNumPartitions(),flush=True)
        check_metrics({k:v for k,v in actual_a.items() if k not in ('pr_auc','roc_auc')},expected_a,.00006)
        # Spark downsamples AUC curves to ~1,000 bins, with extra points at partition
        # boundaries. Keep the source metrics and independent exact (numBins=0) AUCs;
        # do not present a small recomputation difference as a model improvement.
        exact_auc={k:BinaryClassificationEvaluator(labelCol='label_a',rawPredictionCol='score',metricName=m,numBins=0).evaluate(prediction)
                   for k,m in [('pr_auc','areaUnderPR'),('roc_auc','areaUnderROC')]}
        for k in exact_auc:
            if abs(actual_a[k]-float(expected_a[k]))>.001 or abs(exact_auc[k]-float(expected_a[k]))>.001:
                raise ValueError(f'AUC discrepancy exceeds diagnostic tolerance: {k}')
        check_metrics(exact_auc,expected_a,.00006)
        print('CLASSIFICATION_ALERT_METRICS_MATCH',actual_a,'cutoff',cutoff,'exact_auc',exact_auc,flush=True)
        pb,tb=prep('label_b_log','task_b');mb=GBTRegressionModel.load(str(src/'models/task_b_no_episode/gbt'))
        btest=mb.transform(pb.transform(tb.where("split='test'"))).cache();predcol=mb.getPredictionCol()
        if btest.count()!=7593:raise ValueError('Unexpected recovery test population')
        expected_b=read_metrics(src/'results/phase4/task_b_no_episode/metrics')
        err=F.abs(F.expm1(predcol)-F.expm1('label_b_log'))
        bstats=btest.select(err.alias('ae')).agg(F.avg('ae').alias('mae_hours'),F.expr('percentile_approx(ae,0.5)').alias('median_ae_hours')).first()
        actual_b=dict(mae_hours=bstats.mae_hours,median_ae_hours=bstats.median_ae_hours,
            rmse_log=RegressionEvaluator(labelCol='label_b_log',predictionCol=predcol,metricName='rmse').evaluate(btest),
            r2_log=RegressionEvaluator(labelCol='label_b_log',predictionCol=predcol,metricName='r2').evaluate(btest))
        check_metrics(actual_b,expected_b,.0006)
        print('RECOVERY_METRICS_MATCH',actual_b,flush=True)
        # Conditional recovery estimates for every displayed case; actual recovery
        # remains null when an endpoint was not observed. Never fill it with zero.
        allb=mb.transform(pb.transform(tests)).select('pair_id',F.expm1(predcol).alias('predicted_recovery_hours'))
        preds=prediction.select('pair_id','EPISODE_ID','county_fips','year','group_id','label_a','label_b_log','score',
            (F.col('score')>=cutoff).alias('predicted_large_outage')).join(allb,'pair_id')
        pairs=spark.read.parquet(str(src/'storm_outage_pairs'))
        wanted=['pair_id','ep_start_utc','ep_end_utc','event_types','max_wind_kts','n_outage_events','peak_customers_out','peak_pct_out','county_customers','restored_by_gap']
        context=pairs.select(*[c for c in wanted if c in pairs.columns])
        if context.groupBy('pair_id').count().where('count>1').limit(1).count():raise ValueError('Duplicate context')
        quality=spark.read.parquet(str(src/'county_quality')).select(F.col('fips_code').alias('county_fips'),F.col('county').alias('county_name'),F.col('state_abbr').alias('state'))
        if quality.groupBy('county_fips').count().where('count>1').limit(1).count():raise ValueError('Duplicate county reference')
        final=preds.join(context,'pair_id','left').join(quality,'county_fips','left')
        final=final.withColumn('event_types',F.concat_ws(' | ','event_types')).withColumn('actual_recovery_hours',F.expm1('label_b_log'))
        final=final.withColumn('recovery_status',F.when(F.col('n_outage_events')==0,'no_matched_outage').when(F.col('label_b_log').isNotNull(),'observed').otherwise('not_observed'))
        df=final.toPandas()
        if len(df)!=35052 or df.pair_id.duplicated().any():raise ValueError('Export population changed during joins')
        data=out/'data';data.mkdir();df.to_parquet(data/'predictions.parquet',index=False)
        metadata=dict(source_commit=SOURCE_COMMIT,source_bucket=SOURCE_BUCKET,
            exported_at=datetime.now(timezone.utc).isoformat(),spark_version=spark.version,model_run='no_episode',threshold=cutoff,
            rows=len(df),observed_recovery_test_rows=7593,feature_columns=cols,classification=actual_a,recovery=actual_b,
            source_classification={k:float(expected_a[k]) for k in actual_a},source_recovery={k:float(expected_b[k]) for k in actual_b},
            exact_auc=exact_auc,auc_method='Recomputed Spark numBins=1000; source results retained separately; exact numBins=0 included',
            tp=int(matrix.tp),fp=int(matrix.fp),fn=int(matrix.fn),tn=len(df)-int(matrix.tp+matrix.fp+matrix.fn),
            preprocessing='Reconstructed separately on each task original training population; alert cutoff/P/R/F1 and recovery MAE/RMSE/R2 match within published rounding; approximate AUC and median retained separately',
            caveats=['Historical completed storm reports, not a live weather forecast','Scores are not calibrated probabilities',
                     'Storm/outage matching is association, not proof of causation','Recovery means peak to observed <=10% of peak, not full restoration',
                     'Customer denominators use a historical snapshot; coverage varies','Random grouped split does not establish future-year generalization'])
        metadata['data_sha256'] = hashlib.sha256((data/'predictions.parquet').read_bytes()).hexdigest()
        (data/'manifest.json').write_text(json.dumps(metadata,indent=2), encoding='utf-8')
        print('VERIFIED_DASHBOARD_EXPORT',len(df),out,flush=True)
    finally:
        spark.stop()

if __name__=='__main__':main()
