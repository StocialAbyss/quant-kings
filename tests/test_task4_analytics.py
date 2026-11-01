"""Task 4 checks guard matched samples, group ranks and model interpretation."""
from datetime import date
import importlib.util
from pathlib import Path
import sys
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'scripts' / 'task4'))


@unittest.skipUnless(importlib.util.find_spec('pyspark'), 'Spark supplied by CI/EMR')
class Task4AnalyticsTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        cls.spark = (SparkSession.builder.master('local[2]').appName('Task4Synthetic')
                     .config('spark.sql.shuffle.partitions', '2').getOrCreate())
        cls.spark.sparkContext.setLogLevel('ERROR')

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_rank_metrics_isolate_models_and_groups(self):
        from analytics import weekly_metrics
        d = date(2017, 1, 6)
        values = [(a, m, d, g, float(i), float(i if m == 'good' else -i))
                  for a in ['a', 'b'] for m in ['good', 'bad'] for g in ['low', 'high'] for i in range(3)]
        df = self.spark.createDataFrame(values, ['arm', 'model_id', 'anchor_date', 'group', 'target', 'prediction'])
        result = weekly_metrics(df, ['group']).collect()
        self.assertEqual(len(result), 8)
        for row in result:
            self.assertAlmostEqual(row.spearman, 1. if row.model_id == 'good' else -1.)

    def test_prediction_join_rejects_missing_keys_and_changed_labels(self):
        from analytics import attach_predictions
        from pyspark.sql import functions as F
        d = date(2017, 1, 6)
        base = self.spark.createDataFrame([('X', d, .1), ('Y', d, .2)], ['Name', 'anchor_date', 'target'])
        good = base.withColumn('prediction', F.lit(.15))
        self.assertEqual(attach_predictions(base, good, 2).count(), 2)
        with self.assertRaises(ValueError):
            attach_predictions(base, good.where("Name='X'"), 2)
        with self.assertRaises(ValueError):
            attach_predictions(base, good.withColumn('target', F.lit(9.)), 2)

    def test_context_deduplicates_stocks_and_rejects_mixed_values(self):
        from analytics import context_by_week
        d = date(2015, 8, 7)
        frame = self.spark.createDataFrame([(d, 'X', 1.), (d, 'Y', 1.)], ['anchor_date', 'Name', 'tone'])
        self.assertEqual(context_by_week(frame, ['tone']).count(), 1)
        bad = self.spark.createDataFrame([(d, 1.), (d, 2.)], ['anchor_date', 'tone'])
        with self.assertRaises(ValueError):
            context_by_week(bad, ['tone'])

    def test_bins_are_fitted_to_training_and_boundaries_are_explicit(self):
        from analytics import bin_column, fit_thresholds
        training = self.spark.createDataFrame([(float(i),) for i in range(9)], ['x'])
        cuts = fit_thresholds(training, ['x'], [1/3, 2/3])['x']
        test = self.spark.createDataFrame([(cuts[0],), (cuts[1],), (100000.,)], ['x'])
        labels = [r.group for r in test.withColumn('group', bin_column('x', cuts)).orderBy('x').collect()]
        self.assertEqual(labels, ['low', 'medium', 'high'])
        self.assertEqual(cuts, fit_thresholds(training, ['x'], [1/3, 2/3])['x'])

    def test_components_reconstruct_actual_fitted_spark_pipeline(self):
        from analytics import linear_components
        from pyspark.ml import Pipeline
        from pyspark.ml.feature import StandardScaler, VectorAssembler
        from pyspark.ml.regression import LinearRegression
        from pyspark.sql import functions as F
        values = [(float(x), float(t), float(x*t), 1.+2*x+.1*t+.3*x*t) for x in range(8) for t in [-1, 0, 1]]
        df = self.spark.createDataFrame(values, ['x', 'tone', 'interaction', 'target'])
        pipeline = Pipeline(stages=[VectorAssembler(inputCols=['x','tone','interaction'], outputCol='assembled'),
             StandardScaler(inputCol='assembled', outputCol='features', withMean=True, withStd=True),
             LinearRegression(featuresCol='features', labelCol='target', regParam=.01)]).fit(df)
        scaler, model = pipeline.stages[1:]
        details = {'features':['x','tone','interaction'], 'scaler_std':list(scaler.std), 'scaler_mean':list(scaler.mean),
                   'coefficients':dict(zip(['x','tone','interaction'], list(model.coefficients))), 'intercept':model.intercept}
        components, _, _ = linear_components(pipeline.transform(df), details, ['x'], ['tone'], ['interaction'])
        difference = components.select(F.max(F.abs(F.col('prediction')-F.col('reconstructed_prediction')))).first()[0]
        self.assertLess(difference, 1e-10)

    def test_summaries_weight_weeks_equally(self):
        from analytics import summarize_weeks
        rows = [('x',100,1.,1.,100.), ('x',1,-1.,3.,9.)]
        df = self.spark.createDataFrame(rows, ['arm','rows','spearman','mae','squared_error_sum'])
        from pyspark.sql import functions as F
        df = df.withColumn('rmse', F.sqrt(F.col('squared_error_sum')/F.col('rows')))
        result = summarize_weeks(df, ['arm']).first()
        self.assertAlmostEqual(result.mean_weekly_spearman, 0.)
        self.assertAlmostEqual(result.pooled_mae, 103/101)
        self.assertEqual(result.weeks, 2)


if __name__ == '__main__':
    unittest.main()
