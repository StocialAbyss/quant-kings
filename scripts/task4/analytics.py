"""Distributed Task 4 analytical primitives; no model fitting."""
from functools import reduce
from pyspark.sql import Window, functions as F

KEYS = ['Name', 'anchor_date']


def context_by_week(frame, columns):
    grouped = frame.groupBy('anchor_date').agg(F.countDistinct(F.struct(*columns)).alias('contexts'))
    if grouped.where('contexts != 1').limit(1).count():
        raise ValueError('Context is not constant within week')
    return frame.select('anchor_date', *columns).distinct()


def fit_thresholds(training, columns, probabilities):
    values = training.approxQuantile(columns, probabilities, 0.0)
    result = dict(zip(columns, values))
    if any(len(pair) != 2 for pair in values):
        raise ValueError('Missing training quantiles')
    return result


def bin_column(column, thresholds):
    return (F.when(F.col(column) <= thresholds[0], 'low')
            .when(F.col(column) <= thresholds[1], 'medium').otherwise('high'))


def attach_predictions(base, saved, expected):
    if saved.count() != expected or saved.select(*KEYS).distinct().count() != expected:
        raise ValueError('Saved prediction count/key mismatch')
    if (base.select(*KEYS).exceptAll(saved.select(*KEYS)).limit(1).count()
            or saved.select(*KEYS).exceptAll(base.select(*KEYS)).limit(1).count()):
        raise ValueError('Saved prediction key multiset mismatch')
    joined = base.join(saved.select(*KEYS, 'prediction', F.col('target').alias('saved_target')), KEYS)
    invalid = (F.col('prediction').isNull() | F.isnan('prediction') |
               (F.abs('prediction') == float('inf')) | F.col('saved_target').isNull() |
               F.isnan('saved_target') | (F.abs('target') == float('inf')) |
               (F.abs(F.col('target') - F.col('saved_target')) > 1e-12))
    if joined.where(invalid).limit(1).count():
        raise ValueError('Saved labels/predictions incompatible with prepared table')
    return joined.drop('saved_target')


def weekly_metrics(frame, extra_groups=()):
    keys = ['arm', 'model_id', 'anchor_date'] + list(extra_groups)
    p = frame
    for value, rank in [('prediction', '_pred_rank'), ('target', '_target_rank')]:
        order = Window.partitionBy(*keys).orderBy(value)
        ties = Window.partitionBy(*keys, value)
        p = p.withColumn(rank, F.rank().over(order) + (F.count('*').over(ties) - 1) / 2.)
    p = p.withColumn('_error', F.col('prediction') - F.col('target'))
    return (p.groupBy(*keys).agg(F.count('*').alias('rows'),
            F.corr('_pred_rank', '_target_rank').alias('spearman'),
            F.avg(F.abs('_error')).alias('mae'),
            F.sum(F.col('_error') ** 2).alias('squared_error_sum'))
            .withColumn('spearman', F.when(~F.isnan('spearman'), F.col('spearman')))
            .withColumn('rmse', F.sqrt(F.col('squared_error_sum') / F.col('rows'))))


def summarize_weeks(frame, groups):
    return frame.groupBy(*groups).agg(F.sum('rows').alias('rows'), F.count('*').alias('weeks'),
        F.count('spearman').alias('valid_rank_weeks'), F.avg('spearman').alias('mean_weekly_spearman'),
        (F.sum(F.col('mae') * F.col('rows')) / F.sum('rows')).alias('pooled_mae'),
        F.sqrt(F.sum('squared_error_sum') / F.sum('rows')).alias('pooled_rmse'),
        F.avg('mae').alias('mean_weekly_mae'))


def linear_components(frame, details, price_features, context_features, interactions):
    features = details['features']
    raw = {feature: (details['coefficients'][feature] / std if std else 0.)
           for feature, std in zip(features, details['scaler_std'])}
    intercept = details['intercept'] - sum(raw[f] * mean for f, mean in zip(features, details['scaler_mean']))
    def score(columns):
        return reduce(lambda a, b: a + b, [F.col(c) * F.lit(raw[c]) for c in columns], F.lit(0.))
    result = (frame.withColumn('price_component', score(price_features))
              .withColumn('context_component', score(context_features))
              .withColumn('interaction_component', score(interactions)))
    result = result.withColumn('reconstructed_prediction', F.lit(intercept) + F.col('price_component') +
                                F.col('context_component') + F.col('interaction_component'))
    return result, raw, intercept
