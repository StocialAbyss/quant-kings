"""Task 3B training: fit on 2013-2015, select on 2016, freeze before any 2017 read.

Rules and learned models are scored on the same labelled 2016 rows. Selection uses mean
weekly IC, then mean weekly top-minus-bottom spread, then ID; rules are eligible to win.
All learned PipelineModels (with train-fitted scaling) and their 2016 scores are saved so
the separate evaluation application can prove reload reproduction.

spark-submit --py-files scripts/task3b/peer_common.py scripts/task3b/peer_train.py \
  --output-root /user/hadoop/quant-kings/task3b/RUN_ID --plan config/task3b-peer-plan.json \
  --evidence-dir evidence/task3b/RUN_ID --run-id RUN_ID --source-commit COMMIT
"""
import argparse
from pathlib import Path
import time
from pyspark.sql import SparkSession, functions as F
from peer_common import (add_model_score, add_rule_scores, candidate_ids, estimator, evaluate_scored, load_plan,
                         load_split, model_details, selection_key, utc_now, write_json)

KEYS = ['Name', 'anchor_date']


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output-root', required=True)
    parser.add_argument('--plan', required=True)
    parser.add_argument('--evidence-dir', required=True)
    parser.add_argument('--run-id', required=True)
    parser.add_argument('--source-commit', required=True)
    args = parser.parse_args()
    plan = load_plan(args.plan)
    selection_path = Path(args.evidence_dir) / 'selection.json'
    if selection_path.exists():
        raise SystemExit('selection.json already exists; use a fresh run ID instead of refitting over a frozen run')
    start = time.monotonic()
    spark = (SparkSession.builder.appName('QuantKings-Task3B-Train-Validation')
             .config('spark.sql.shuffle.partitions', str(plan['spark']['shuffle_partitions']))
             .config('spark.sql.session.timeZone', 'UTC').getOrCreate())
    spark.sparkContext.setLogLevel('WARN')
    report = {'started_utc': utc_now(), 'run_id': args.run_id, 'source_commit': args.source_commit,
              'application_id': spark.sparkContext.applicationId, 'spark_version': spark.version,
              'plan': plan, 'test_read': False, 'status': 'training', 'learned': {}}
    columns = KEYS + ['peer_target', 'label'] + sorted(set(plan['model_features']) |
                                                      {r['column'] for r in plan['rules'].values()})
    # Deterministic layout: hash-partition by stock and sort, so GBT split-candidate sampling sees the
    # same rows in the same order on every run (round-robin repartition made GBT results run-dependent).
    train = (load_split(spark, args.output_root, 'train', True).select(*columns)
             .repartition(8, 'Name').sortWithinPartitions('Name', 'anchor_date').cache())
    validation = (load_split(spark, args.output_root, 'validation', True).select(*columns)
                  .repartition(8, 'Name').sortWithinPartitions('Name', 'anchor_date').cache())
    report['rows'] = {'train': train.count(), 'validation': validation.count(),
                      'train_outperform': train.agg(F.sum('label')).first()[0],
                      'train_first_anchor': str(train.agg(F.min('anchor_date')).first()[0]),
                      'train_last_outcome_source': 'Task 2 split_boundary status keeps every training outcome inside 2013-2015'}
    scored = add_rule_scores(validation, plan)
    for spec in plan['learned']:
        t = time.monotonic()
        model = estimator(plan, spec).fit(train)
        path = args.output_root + '/models/' + spec['id']
        model.write().save(path)
        scored = add_model_score(model, scored, spec)
        report['learned'][spec['id']] = {'spec': spec, 'model_path': path, 'details': model_details(model, plan),
                                         'fit_seconds': time.monotonic() - t}
        print('FITTED ' + spec['id'], flush=True)
    ids = candidate_ids(plan)
    scored = scored.cache()
    scored.select(*KEYS, *['s_' + i for i in ids]).write.mode('errorifexists').parquet(
        args.output_root + '/scores/validation')
    evaluation = evaluate_scored(spark, scored, ids, plan, permutations=False)
    metrics = evaluation['summary']
    ordered = sorted(ids, key=lambda i: selection_key(i, metrics[i]))
    learned_ids = [c['id'] for c in plan['learned']]
    report.update(validation_metrics=metrics, validation_weekly=evaluation['weekly'],
                  validation_order=ordered, selected=ordered[0],
                  best_learned=min(learned_ids, key=lambda i: selection_key(i, metrics[i])),
                  best_rule=min(plan['rules'], key=lambda i: selection_key(i, metrics[i])),
                  completed_utc=utc_now(), elapsed_seconds=time.monotonic() - start,
                  status='frozen_before_test')
    # The frozen selection is persisted before any test application can start.
    write_json(selection_path, report)
    print('SELECTED ' + report['selected'] + ' order=' + str(ordered), flush=True)
    spark.stop()


if __name__ == '__main__':
    main()
