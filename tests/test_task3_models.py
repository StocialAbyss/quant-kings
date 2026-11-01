"""Meaningful synthetic checks for ranking, selection and saved preprocessing."""
from datetime import date
import importlib.util
import json
from pathlib import Path
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'scripts' / 'task3'))
from common import circular_block_interval, selection_key, summarize_weeks


class Task3SelectionTests(unittest.TestCase):
    def test_equal_week_weighting_and_pooled_errors(self):
        rows = [{'rows': 100, 'spearman': 1., 'mae': 1., 'squared_error_sum': 100., 'rmse': 1.},
                {'rows': 1, 'spearman': -1., 'mae': 3., 'squared_error_sum': 9., 'rmse': 3.}]
        result = summarize_weeks(rows)
        self.assertEqual(result['mean_weekly_spearman'], 0.)
        self.assertAlmostEqual(result['pooled_mae'], 103 / 101)
        self.assertEqual(result['mean_weekly_mae'], 2.)

    def test_selection_uses_validation_and_rejects_missing_weeks(self):
        def candidate(score, error, name):
            return {'candidate_id': name, 'validation': {'mean_weekly_spearman': score,
                    'mean_weekly_mae': error, 'weeks': 52, 'valid_rank_weeks': 52}}
        self.assertLess(selection_key(candidate(.2, .5, 'a')), selection_key(candidate(.1, .1, 'b')))
        self.assertLess(selection_key(candidate(.2, .1, 'a')), selection_key(candidate(.2, .2, 'b')))
        incomplete = candidate(.5, .1, 'bad')
        incomplete['validation']['valid_rank_weeks'] = 51
        with self.assertRaises(ValueError):
            selection_key(incomplete)

    def test_block_bootstrap_is_reproducible_and_retains_constant_difference(self):
        a = circular_block_interval([.1] * 26, replicates=100)
        self.assertEqual(a, circular_block_interval([.1] * 26, replicates=100))
        self.assertAlmostEqual(a['lower'], .1)
        self.assertAlmostEqual(a['upper'], .1)


@unittest.skipUnless(importlib.util.find_spec('pyspark'), 'Spark supplied by CI/EMR')
class Task3SparkTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        cls.spark = (SparkSession.builder.master('local[2]').appName('Task3Synthetic')
                     .config('spark.sql.shuffle.partitions', '2').getOrCreate())
        cls.spark.sparkContext.setLogLevel('ERROR')

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_average_ranks_and_undefined_constant_baseline(self):
        from common import weekly_metrics
        d = date(2016, 1, 8)
        rows = [(d, .1, .1), (d, .1, .2), (d, .3, .3)]
        df = self.spark.createDataFrame(rows, ['anchor_date', 'prediction', 'target'])
        result = weekly_metrics(df).first()
        self.assertAlmostEqual(result.spearman, 0.8660254037844386)
        from pyspark.sql import functions as F
        result = summarize_weeks(weekly_metrics(df.withColumn('prediction', F.lit(0.))).collect())
        self.assertIsNone(result['mean_weekly_spearman'])
        self.assertEqual(result['undefined_rank_weeks'], 1)

    def test_weights_have_deterministic_ties_and_sum_to_one(self):
        from common import research_weights
        d = date(2017, 1, 6)
        frame = self.spark.createDataFrame([(str(i).zfill(2), d, 1.) for i in range(11)],
                                           ['Name', 'anchor_date', 'prediction'])
        rows = research_weights(frame).orderBy('Name').collect()
        self.assertEqual([r.Name for r in rows if r.research_weight], ['00', '01'])
        self.assertAlmostEqual(sum(r.research_weight for r in rows), 1.)

    def test_scaler_trained_only_on_train_and_complete_model_reload(self):
        from pyspark.ml import PipelineModel
        from train_models import estimator
        from verify_models import compare_predictions
        plan = json.loads((ROOT / 'config' / 'task3-plan.json').read_text())
        train = self.spark.createDataFrame([(float(i), float(i) * .1) for i in range(20)], ['signal', 'target'])
        model = estimator(plan, ['signal'], plan['candidates'][0]).fit(train)
        self.assertAlmostEqual(float(model.stages[1].mean[0]), 9.5)
        validation = self.spark.createDataFrame([('X', date(2016, 1, 8), 100000., 0.)],
                     ['Name', 'anchor_date', 'signal', 'target'])
        expected = model.transform(validation)
        with tempfile.TemporaryDirectory() as directory:
            destination = (Path(directory) / 'complete-model').as_uri()
            model.write().save(destination)
            loaded = PipelineModel.load(destination)
            check = compare_predictions(expected, loaded.transform(validation), 1e-10, 1e-8)
            self.assertEqual(check['outside_tolerance'], 0)
            self.assertAlmostEqual(float(loaded.stages[1].mean[0]), 9.5)

    def test_reload_detects_missing_prediction_keys(self):
        from verify_models import compare_predictions
        df = self.spark.createDataFrame([('X', date(2017, 1, 6), .1), ('Y', date(2017, 1, 6), .2)],
                                        ['Name', 'anchor_date', 'prediction'])
        with self.assertRaises(ValueError):
            compare_predictions(df, df.where("Name='X'"), 1e-10, 1e-8)


if __name__ == '__main__':
    unittest.main()
