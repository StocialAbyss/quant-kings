"""Task 3B: peer-relative weekly ranking.

Shared helpers for peer formation, peer-relative features, ranking metrics and the
within-week permutation test. Spark helpers import pyspark lazily so the plain-Python
statistics and reference implementations can be tested without a Spark installation.

Timing rules enforced here:
- Peers for a calendar period are formed only from daily returns in the
  `lookback_sessions` observed sessions strictly before that period's first session.
- Weekly features come from Task 2, which already ends histories at the session before
  each anchor. Peer means of those features therefore use the same information set.
- The peer-relative target uses peers' outcomes over the identical anchor-to-next-anchor
  window, so it is a label only, never a predictor.
"""
from datetime import datetime, timezone
import json
import math
from pathlib import Path
import random

METRICS = ('ic', 'spread', 'half_accuracy')


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def load_plan(path):
    plan = json.loads(Path(path).read_text())
    validate_plan(plan)
    return plan


def candidate_ids(plan):
    return list(plan['rules']) + [c['id'] for c in plan['learned']]


def validate_plan(plan):
    peer = plan['peers']
    if peer['refresh'] not in {'quarter', 'year', 'month'}:
        raise ValueError('Peer refresh must be month, quarter or year')
    if peer['minimum_overlap_sessions'] > peer['lookback_sessions']:
        raise ValueError('Minimum overlap cannot exceed the lookback window')
    for key in ('minimum_peers_with_history', 'minimum_peers_with_outcome'):
        if not 1 <= peer[key] <= peer['peer_count']:
            raise ValueError(key + ' must be between 1 and peer_count')
    if set(plan['context_features']) != {'group_move_5', 'peer_mean_correlation'}:
        raise ValueError('Context features are fixed by peer_relative_frame: group_move_5, peer_mean_correlation')
    if 'relative_move_5' not in plan['peer_relative_features']:
        raise ValueError('relative_move_5 is required to build group_move_5')
    produced = set(plan['peer_relative_features'].values()) | set(plan['context_features'])
    produced |= set(plan['peer_relative_features'])
    missing = [f for f in plan['model_features'] if f not in produced]
    if missing:
        raise ValueError('Model features not produced by preparation: ' + str(missing))
    for name, rule in plan['rules'].items():
        if rule['column'] not in produced or rule['sign'] not in (-1, 1):
            raise ValueError('Invalid rule: ' + name)
    ids = candidate_ids(plan)
    if len(ids) != len(set(ids)) or not all(i.replace('_', '').isalnum() for i in ids):
        raise ValueError('Candidate IDs must be unique and alphanumeric/underscore')
    if plan['reference_rule'] not in plan['rules']:
        raise ValueError('Reference rule must be one of the declared rules')
    if {c['family'] for c in plan['learned']} - {'linear', 'logistic', 'gbt'}:
        raise ValueError('Unknown learned family')
    if not 0 < plan['watchlist_fraction'] < 0.5:
        raise ValueError('Watchlist fraction must leave distinct top and bottom groups')


# ---------------------------------------------------------------------------
# Plain-Python statistics (also used on the small aggregates collected from Spark)
# ---------------------------------------------------------------------------

def _finite(x):
    return x is not None and isinstance(x, (int, float)) and math.isfinite(x)


def summarize_weekly(rows, ids):
    """Equal-week means; weeks with an undefined rank correlation are counted, not filled."""
    records = [r.asDict() if hasattr(r, 'asDict') else dict(r) for r in rows]
    result = {}
    for i in ids:
        out = {'weeks': len(records), 'rows': sum(r['rows'] for r in records)}
        for m in METRICS:
            values = [r[m + '_' + i] for r in records if _finite(r.get(m + '_' + i))]
            out['valid_' + m + '_weeks'] = len(values)
            out['mean_weekly_' + m] = sum(values) / len(values) if values else None
        result[i] = out
    return result


def weekly_series(rows, metric, candidate):
    """Chronological per-week values for one metric, for bootstrap intervals."""
    records = sorted((r.asDict() if hasattr(r, 'asDict') else dict(r) for r in rows),
                     key=lambda r: str(r['anchor_date']))
    return {str(r['anchor_date']): r.get(metric + '_' + candidate) for r in records}


def selection_key(candidate_id, metrics):
    if metrics['mean_weekly_ic'] is None or metrics['valid_ic_weeks'] != metrics['weeks']:
        raise ValueError('Candidate has undefined weekly ranking metrics: ' + candidate_id)
    return (-metrics['mean_weekly_ic'], -metrics['mean_weekly_spread'], candidate_id)


def permutation_p(observed, null_values):
    """One-sided (greater) permutation p-value with the +1 correction; ties count against us."""
    valid = [v for v in null_values if _finite(v)]
    if not _finite(observed) or not valid:
        return None
    return (1 + sum(v >= observed - 1e-15 for v in valid)) / (1 + len(valid))


def _quantile(values, q):
    s = sorted(values)
    position = (len(s) - 1) * q
    lo, hi = math.floor(position), math.ceil(position)
    return s[lo] + (s[hi] - s[lo]) * (position - lo)


def permutation_report(observed, null_rows, ids, selected):
    """Per-candidate p-values plus a max-statistic p-value that accounts for picking the
    best of all declared candidates (each replicate permutes targets once for everyone)."""
    rows = [r.asDict() if hasattr(r, 'asDict') else dict(r) for r in null_rows]
    report = {'replicates': len(rows), 'candidates': {}}
    for i in ids:
        entry = {}
        for m in METRICS:
            obs = observed[i]['mean_weekly_' + m]
            nulls = [r[m + '_' + i] for r in rows if _finite(r.get(m + '_' + i))]
            entry[m] = {'observed': obs, 'p_value': permutation_p(obs, nulls),
                        'null_mean': sum(nulls) / len(nulls) if nulls else None,
                        'null_sd': (math.sqrt(sum((x - sum(nulls) / len(nulls)) ** 2 for x in nulls) / (len(nulls) - 1))
                                    if len(nulls) > 1 else None),
                        'null_q95': _quantile(nulls, .95) if nulls else None,
                        'null_q99': _quantile(nulls, .99) if nulls else None}
        report['candidates'][i] = entry
    for m in METRICS:
        maxima = []
        for r in rows:
            values = [r.get(m + '_' + i) for i in ids if _finite(r.get(m + '_' + i))]
            if values:
                maxima.append(max(values))
        report['max_over_candidates_' + m] = {
            'selected': selected, 'observed': observed[selected]['mean_weekly_' + m],
            'p_value': permutation_p(observed[selected]['mean_weekly_' + m], maxima)}
    return report


def circular_block_interval(differences, block=4, replicates=2000, seed=1234):
    """Identical to scripts/task3/common.circular_block_interval (checked by unit test)."""
    n = len(differences)
    if n < 2 or not all(math.isfinite(x) for x in differences):
        return {'weeks': n, 'mean_difference': None, 'lower': None, 'upper': None}
    rng = random.Random(seed)
    means = []
    for _ in range(replicates):
        sample = []
        while len(sample) < n:
            start = rng.randrange(n)
            sample.extend(differences[(start + j) % n] for j in range(min(block, n)))
        means.append(sum(sample[:n]) / n)
    means.sort()

    def quantile(q):
        position = (len(means) - 1) * q
        lo, hi = math.floor(position), math.ceil(position)
        return means[lo] + (means[hi] - means[lo]) * (position - lo)
    return {'weeks': n, 'mean_difference': sum(differences) / n, 'lower': quantile(.025),
            'upper': quantile(.975), 'block_weeks': block, 'replicates': replicates, 'seed': seed}


def paired_interval(weekly_rows, metric, model, reference, block, replicates, seed):
    a = weekly_series(weekly_rows, metric, model)
    b = weekly_series(weekly_rows, metric, reference)
    dates = [d for d in sorted(a) if _finite(a[d]) and _finite(b.get(d))]
    result = circular_block_interval([a[d] - b[d] for d in dates], block, replicates, seed)
    result.update(model=model, reference=reference, metric=metric)
    return result


# ---------------------------------------------------------------------------
# Plain-Python reference implementations used by the Spark tests
# ---------------------------------------------------------------------------

def pearson(xs, ys):
    n = len(xs)
    if n < 2:
        return None
    mx, my = sum(xs) / n, sum(ys) / n
    sxx = sum((x - mx) ** 2 for x in xs)
    syy = sum((y - my) ** 2 for y in ys)
    if sxx == 0 or syy == 0:
        return None
    return sum((x - mx) * (y - my) for x, y in zip(xs, ys)) / math.sqrt(sxx * syy)


def reference_peers(returns, k, minimum_overlap, clip):
    """returns: {name: {session_id: log_return}} for one formation window."""
    names = sorted(returns)
    chosen = {}
    for a in names:
        scored = []
        for b in names:
            if a == b:
                continue
            common = sorted(set(returns[a]) & set(returns[b]))
            if len(common) < minimum_overlap:
                continue
            c = pearson([max(-clip, min(clip, returns[a][s])) for s in common],
                        [max(-clip, min(clip, returns[b][s])) for s in common])
            if c is not None:
                scored.append((-c, b, c))
        chosen[a] = [(b, c) for _, b, c in sorted(scored)[:k]]
    return chosen


def average_ranks(values):
    order = sorted(range(len(values)), key=lambda i: values[i])
    ranks = [0.0] * len(values)
    i = 0
    while i < len(order):
        j = i
        while j + 1 < len(order) and values[order[j + 1]] == values[order[i]]:
            j += 1
        for t in range(i, j + 1):
            ranks[order[t]] = (i + j) / 2.0 + 1
        i = j + 1
    return ranks


def reference_week_stats(names, scores, targets, fraction):
    """Same definitions as ranked() + weekly_aggregate() for one week of one candidate."""
    n = len(names)
    k = max(1, math.ceil(n * fraction))
    positions = sorted(range(n), key=lambda i: (-scores[i], names[i]))
    pos = {i: p + 1 for p, i in enumerate(positions)}
    top = [targets[i] for i in range(n) if pos[i] <= k]
    bottom = [targets[i] for i in range(n) if pos[i] > n - k]
    correct = [((pos[i] <= n / 2.0) == (targets[i] > 0)) for i in range(n)]
    return {'ic': pearson(average_ranks(scores), average_ranks(targets)),
            'spread': sum(top) / len(top) - sum(bottom) / len(bottom),
            'half_accuracy': sum(correct) / n}


# ---------------------------------------------------------------------------
# Spark helpers
# ---------------------------------------------------------------------------

def daily_returns(clean):
    """Close-to-close log returns between consecutive observed panel sessions only."""
    from pyspark.sql import Window, functions as F
    w = Window.partitionBy('Name').orderBy('session_id')
    r = (clean.select('Name', 'session_id', 'close')
         .withColumn('previous_close', F.lag('close').over(w))
         .withColumn('previous_session_id', F.lag('session_id').over(w)))
    return (r.where(F.col('session_id') - F.col('previous_session_id') == 1)
            .select('Name', 'session_id', F.log(F.col('close') / F.col('previous_close')).alias('ret')))


def period_start(column, refresh):
    from pyspark.sql import functions as F
    return F.to_date(F.date_trunc(refresh, F.col(column)))


def formation_periods(calendar, refresh, lookback):
    """One formation per period, at its first observed session; full lookback required."""
    from pyspark.sql import functions as F
    c = calendar.withColumn('period_start', period_start('date', refresh))
    f = c.groupBy('period_start').agg(F.min('session_id').alias('formation_session_id'),
                                      F.min('date').alias('formation_date'))
    f = f.withColumn('window_first_session_id', F.col('formation_session_id') - F.lit(lookback))
    # Session 1 has no return, so the earliest usable return is session 2.
    return f.where(F.col('window_first_session_id') >= 2)


def pair_correlations(returns, formations, minimum_overlap, clip):
    """Distributed pairwise Pearson correlations inside each formation window (both directions)."""
    from pyspark.sql import functions as F
    r = returns.withColumn('ret', F.greatest(F.lit(-clip), F.least(F.lit(clip), F.col('ret'))))
    f = F.broadcast(formations.select('period_start', 'formation_session_id', 'window_first_session_id'))
    members = r.join(f, (r.session_id >= f.window_first_session_id) & (r.session_id < f.formation_session_id))
    members = members.select('period_start', 'session_id', 'Name', 'ret')
    a = members.select('period_start', 'session_id', F.col('Name').alias('name_a'), F.col('ret').alias('ret_a'))
    b = members.select('period_start', 'session_id', F.col('Name').alias('name_b'), F.col('ret').alias('ret_b'))
    pairs = a.join(b, ['period_start', 'session_id']).where(F.col('name_a') < F.col('name_b'))
    c = (pairs.groupBy('period_start', 'name_a', 'name_b')
         .agg(F.count('*').alias('overlap_sessions'), F.corr('ret_a', 'ret_b').alias('correlation')))
    c = c.where((F.col('overlap_sessions') >= minimum_overlap) & F.col('correlation').isNotNull()
                & ~F.isnan('correlation'))
    forward = c.select('period_start', F.col('name_a').alias('Name'), F.col('name_b').alias('peer'),
                       'overlap_sessions', 'correlation')
    backward = c.select('period_start', F.col('name_b').alias('Name'), F.col('name_a').alias('peer'),
                        'overlap_sessions', 'correlation')
    return forward.unionByName(backward)


def top_peers(correlations, k):
    from pyspark.sql import Window, functions as F
    w = Window.partitionBy('period_start', 'Name').orderBy(F.desc('correlation'), F.asc('peer'))
    return correlations.withColumn('peer_rank', F.row_number().over(w)).where(F.col('peer_rank') <= k)


def peer_retention(peers, formations):
    """Share of each stock's peers retained from the previous formation (stability evidence)."""
    from pyspark.sql import Window, functions as F
    order = Window.orderBy('period_start')
    f = formations.select('period_start').withColumn('previous_period', F.lag('period_start').over(order))
    current = peers.join(f, 'period_start').where(F.col('previous_period').isNotNull())
    previous = peers.select(F.col('period_start').alias('previous_period'), 'Name', 'peer', F.lit(1).alias('kept'))
    joined = current.join(previous, ['previous_period', 'Name', 'peer'], 'left')
    return (joined.groupBy('period_start').agg(F.avg(F.coalesce('kept', F.lit(0))).alias('peer_retention'),
                                               F.countDistinct('Name').alias('stocks'))
            .orderBy('period_start'))


def peer_relative_frame(weekly, peers, formations, plan):
    """Attach peer means, peer-relative features, the peer-relative target and statuses.

    `weekly` is Task 2's audit/weekly_candidates: every anchor x stock, with Task 2's
    preparation_status. A peer contributes features only if its own Task 2 history is
    complete, and contributes an outcome only if its own source_log_ratio is observed.
    """
    from pyspark.sql import functions as F
    p = plan['peers']
    mapping = plan['peer_relative_features']
    base_features = list(mapping)
    history_ok = F.col('preparation_status') != 'history_warmup_gap_or_missing'
    base = (weekly.withColumn('period_start', period_start('anchor_date', p['refresh']))
            .join(formations.select('period_start', 'formation_session_id'), 'period_start', 'left'))
    peer_side = weekly.select(F.col('Name').alias('peer'), 'anchor_date', history_ok.alias('peer_history_ok'),
                              *[F.col(c).alias('peer_value_' + c) for c in base_features],
                              F.col('source_log_ratio').alias('peer_outcome'))
    links = (base.select('Name', 'anchor_date', 'period_start')
             .join(peers.select('period_start', 'Name', 'peer', 'correlation'), ['period_start', 'Name'])
             .join(peer_side, ['peer', 'anchor_date'], 'left'))
    ok = F.coalesce(F.col('peer_history_ok'), F.lit(False))
    with_outcome = ok & F.col('peer_outcome').isNotNull()
    aggregates = [F.count('*').alias('peers_assigned'),
                  F.sum(ok.cast('int')).alias('peers_with_history'),
                  F.sum(with_outcome.cast('int')).alias('peers_with_outcome'),
                  F.avg('correlation').alias('peer_mean_correlation'),
                  F.avg(F.when(with_outcome, F.col('peer_outcome'))).alias('peer_mean_outcome')]
    aggregates += [F.avg(F.when(ok, F.col('peer_value_' + c))).alias('peer_mean_' + c) for c in base_features]
    summary = links.groupBy('Name', 'anchor_date').agg(*aggregates)
    out = base.join(summary, ['Name', 'anchor_date'], 'left')
    for count in ('peers_assigned', 'peers_with_history', 'peers_with_outcome'):
        out = out.withColumn(count, F.coalesce(F.col(count), F.lit(0)))
    for source, name in mapping.items():
        out = out.withColumn(name, F.col(source) - F.col('peer_mean_' + source))
    out = out.withColumn('group_move_5', F.col('peer_mean_relative_move_5'))
    out = out.withColumn('peer_target', F.col('source_log_ratio') - F.col('peer_mean_outcome'))
    out = out.withColumn('label', (F.col('peer_target') > 0).cast('double'))
    has_formation = F.col('formation_session_id').isNotNull() & (F.col('peers_assigned') > 0)
    enough_history = F.col('peers_with_history') >= p['minimum_peers_with_history']
    enough_outcomes = F.col('peers_with_outcome') >= p['minimum_peers_with_outcome']
    forecast = history_ok & has_formation & enough_history
    labelled = forecast & (F.col('preparation_status') == 'accepted') & enough_outcomes
    status = (F.when(~history_ok, F.col('preparation_status'))
              .when(~has_formation, F.lit('no_peer_formation'))
              .when(~enough_history, F.lit('insufficient_peer_history'))
              .when(F.col('preparation_status') != 'accepted', F.col('preparation_status'))
              .when(~enough_outcomes, F.lit('insufficient_peer_outcomes'))
              .otherwise(F.lit('accepted')))
    out = (out.withColumn('forecast_eligible', forecast).withColumn('labelled', labelled)
           .withColumn('peer_status', status))
    # Labels exist only for labelled rows; forecast-only rows keep their features.
    for column in ('peer_target', 'label'):
        out = out.withColumn(column, F.when(F.col('labelled'), F.col(column)))
    keys = ['Name', 'anchor_date', 'end_date', 'history_date', 'anchor_session_id', 'end_session_id', 'split',
            'period_start', 'formation_session_id']
    features = base_features + list(mapping.values()) + ['group_move_5', 'peer_mean_correlation']
    diagnostics = ['peers_assigned', 'peers_with_history', 'peers_with_outcome', 'source_log_ratio',
                   'peer_mean_outcome', 'peer_target', 'label', 'target', 'extreme_history_flag',
                   'preparation_status', 'peer_status', 'forecast_eligible', 'labelled']
    return out.select(*keys, *features, *diagnostics)


def add_rule_scores(frame, plan):
    from pyspark.sql import functions as F
    for name, rule in plan['rules'].items():
        frame = frame.withColumn('s_' + name, F.lit(float(rule['sign'])) * F.col(rule['column']))
    return frame


def average_rank(df, column, output, partition=('anchor_date',)):
    from pyspark.sql import Window, functions as F
    ordered = Window.partitionBy(*partition).orderBy(F.col(column))
    ties = Window.partitionBy(*partition, column)
    return df.withColumn(output, F.rank().over(ordered) + (F.count('*').over(ties) - 1) / 2.0)


def ranked(frame, ids, fraction):
    """Per-week ranks and top/bottom/upper-half membership for every candidate score s_<id>."""
    from pyspark.sql import Window, functions as F
    w = Window.partitionBy('anchor_date')
    p = (frame.withColumn('_n', F.count('*').over(w))
         .withColumn('_k', F.greatest(F.lit(1), F.ceil(F.col('_n') * F.lit(fraction)))))
    p = average_rank(p, 'peer_target', 'target_rank')
    for i in ids:
        s = 's_' + i
        p = average_rank(p, s, 'r_' + i)
        p = p.withColumn('_pos', F.row_number().over(w.orderBy(F.desc(s), F.asc('Name'))))
        p = (p.withColumn('top_' + i, F.col('_pos') <= F.col('_k'))
             .withColumn('bottom_' + i, F.col('_pos') > F.col('_n') - F.col('_k'))
             .withColumn('upper_' + i, F.col('_pos') <= F.col('_n') / 2.0))
    return p.drop('_pos', '_n', '_k')


def weekly_aggregate(frame, ids, keys):
    """IC (Spearman via average ranks), top-minus-bottom spread and top-half direction accuracy."""
    from pyspark.sql import functions as F
    outperform = F.col('peer_target') > 0
    aggregates = [F.count('*').alias('rows')]
    for i in ids:
        upper = F.col('upper_' + i)
        aggregates += [F.corr('r_' + i, 'target_rank').alias('ic_' + i),
                       (F.avg(F.when(F.col('top_' + i), F.col('peer_target')))
                        - F.avg(F.when(F.col('bottom_' + i), F.col('peer_target')))).alias('spread_' + i),
                       F.avg(((upper & outperform) | (~upper & ~outperform)).cast('double')).alias('half_accuracy_' + i)]
    out = frame.groupBy(*keys).agg(*aggregates)
    for i in ids:
        out = out.withColumn('ic_' + i, F.when(~F.isnan('ic_' + i), F.col('ic_' + i)))
    return out


def permutation_null(spark, ranked_frame, ids, replicates, seed):
    """Within-week target permutations, shared by all candidates in each replicate.

    Each replicate gives every stock in a week a pseudo-random slot (deterministic hash of
    seed, replicate, week and stock, so it is independent of partitioning) and assigns it
    the target that sits in that slot. Scores, ranks and portfolio membership are untouched,
    so the null keeps each week's cross-section and each candidate's score distribution.
    Only one aggregate row per replicate is collected.
    """
    from pyspark.sql import Window, functions as F
    keep = ['anchor_date', 'Name'] + [c + i for i in ids for c in ('r_', 'top_', 'bottom_', 'upper_')]
    base = ranked_frame.withColumn('_slot', F.row_number().over(Window.partitionBy('anchor_date').orderBy('Name')))
    targets = base.select('anchor_date', '_slot', 'peer_target', 'target_rank')
    reps = spark.range(replicates).withColumnRenamed('id', 'b')
    perm = base.select(*keep).crossJoin(F.broadcast(reps))
    key = F.xxhash64(F.lit(int(seed)), F.col('b'), F.col('anchor_date'), F.col('Name'))
    perm = perm.withColumn('_slot', F.row_number().over(Window.partitionBy('b', 'anchor_date').orderBy(key, F.col('Name'))))
    perm = perm.join(targets, ['anchor_date', '_slot'])
    weekly = weekly_aggregate(perm, ids, ['b', 'anchor_date'])
    stats = weekly.groupBy('b').agg(*[F.avg(m + '_' + i).alias(m + '_' + i) for i in ids for m in METRICS])
    return [r.asDict() for r in stats.orderBy('b').collect()]


def evaluate_scored(spark, scored, ids, plan, permutations=True):
    """Collect weekly aggregates and the permutation null for a labelled, scored frame."""
    r = ranked(scored, ids, plan['watchlist_fraction']).cache()
    weekly = [x.asDict() for x in weekly_aggregate(r, ids, ['anchor_date']).orderBy('anchor_date').collect()]
    observed = summarize_weekly(weekly, ids)
    result = {'weekly': weekly, 'summary': observed}
    if permutations:
        result['null'] = permutation_null(spark, r, ids, plan['permutation']['replicates'], plan['permutation']['seed'])
    r.unpersist()
    return result


def estimator(plan, spec):
    from pyspark.ml import Pipeline
    from pyspark.ml.classification import GBTClassifier, LogisticRegression
    from pyspark.ml.feature import StandardScaler, VectorAssembler
    from pyspark.ml.regression import LinearRegression
    assemble = VectorAssembler(inputCols=plan['model_features'], outputCol='assembled', handleInvalid='error')
    scale = StandardScaler(inputCol='assembled', outputCol='features', withMean=True, withStd=True)
    if spec['family'] == 'linear':
        final = LinearRegression(featuresCol='features', labelCol='peer_target', regParam=spec['regParam'],
                                 elasticNetParam=0.0, standardization=False)
    elif spec['family'] == 'logistic':
        final = LogisticRegression(featuresCol='features', labelCol='label', regParam=spec['regParam'],
                                   elasticNetParam=0.0, standardization=False, family='binomial')
    else:
        final = GBTClassifier(featuresCol='features', labelCol='label', maxDepth=spec['maxDepth'],
                              maxIter=spec['maxIter'], stepSize=spec['stepSize'], seed=plan['seed'])
    return Pipeline(stages=[assemble, scale, final])


MODEL_COLUMNS = ['assembled', 'features', 'prediction', 'rawPrediction', 'probability']


def add_model_score(model, frame, spec):
    from pyspark.ml.functions import vector_to_array
    from pyspark.sql import functions as F
    out = model.transform(frame)
    score = F.col('prediction') if spec['family'] == 'linear' else vector_to_array('probability')[1]
    out = out.withColumn('s_' + spec['id'], score)
    return out.drop(*[c for c in MODEL_COLUMNS if c in out.columns])


def model_details(model, plan):
    scaler, fitted = model.stages[1], model.stages[-1]
    result = {'features': plan['model_features'], 'scaler_mean': list(map(float, scaler.mean)),
              'scaler_std': list(map(float, scaler.std)), 'stages': [type(s).__name__ for s in model.stages]}
    if hasattr(fitted, 'coefficients'):
        result['coefficients'] = dict(zip(plan['model_features'], map(float, fitted.coefficients)))
        result['intercept'] = float(fitted.intercept)
    else:
        result['feature_importances'] = dict(zip(plan['model_features'], map(float, fitted.featureImportances)))
    return result


def load_split(spark, root, split, labelled_only):
    from pyspark.sql import functions as F
    df = spark.read.parquet(root + '/prepared/peer_relative').where(F.col('split') == split)
    if labelled_only:
        df = df.where(F.col('labelled'))
    return df


def write_json(path, value):
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    Path(path).write_text(json.dumps(value, indent=2, allow_nan=False, default=str))
