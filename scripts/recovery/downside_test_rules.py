"""Pure rules for the single frozen 2017 downside test (no Spark imports)."""
import math

MARKER = 'test-started.json'
PREFIX = 'evidence/downside-test/'


def validate_plan(plan):
    required = ['bucket', 'region', 'price_audit_prefix', 'cleaned_prices_prefix', 'frozen_prepared_prefix',
                'expected_frozen_rows', 'risk_model_uri', 'risk_reference_2016', 'cohort_2016',
                'training_through_2015', 'test_year', 'primary_fraction', 'optional_fraction', 'baselines',
                'bootstrap', 'tolerance', 'input_sets']
    missing = [k for k in required if k not in plan]
    if missing:
        raise ValueError('Plan is missing: ' + str(missing))
    if plan['test_year'] != 2017:
        raise ValueError('This runner only evaluates the held-out 2017 year')
    if not 0 < plan['primary_fraction'] < plan['optional_fraction'] < .5:
        raise ValueError('Review fractions must satisfy 0 < primary < optional < 0.5')
    prior = plan['training_through_2015']
    if abs(prior['events'] / prior['rows'] - prior['prior']) > 1e-12:
        raise ValueError('Training prior does not match its counts')
    needed = {'never_event', 'global_frequency', 'history_frequency', 'historical_sigma'}
    if not needed <= set(plan['baselines']):
        raise ValueError('Baselines must include ' + str(sorted(needed)))
    prefixes = [s['prefix'] for s in plan['input_sets']]
    for key in ['price_audit_prefix', 'cleaned_prices_prefix', 'frozen_prepared_prefix', 'risk_reference_2016']:
        if not any(p.rstrip('/') == plan[key].rstrip('/') for p in prefixes):
            raise ValueError('No immutable input inventory for ' + key)
    return plan


def earlier_test_reads(keys):
    """Any earlier run of this test that reached the 2017 read leaves a marker."""
    return sorted(k for k in keys if k.startswith(PREFIX) and k.endswith('/' + MARKER))


def may_start(existing_markers, run_id, acknowledge):
    own = PREFIX + run_id + '/' + MARKER
    others = [k for k in existing_markers if k != own]
    if others:
        return False, 'Another run already read 2017: ' + ', '.join(others)
    if existing_markers and not acknowledge:
        return False, 'This run already read 2017 and stopped; rerun only with --acknowledge-interrupted-test'
    return True, 'first read' if not existing_markers else 'acknowledged rerun after interruption'


def _finite(x):
    return x is not None and isinstance(x, (int, float)) and math.isfinite(x)


def assess(intervals, model_ap, sigma_ap, tolerance=1e-12):
    """Apply the pre-registered rules to computed 2017 intervals."""
    def lower_positive(name):
        i = intervals.get(name, {})
        return _finite(i.get('lower')) and i['lower'] > 0
    return {
        'ranking_beats_chance': lower_positive('global_frequency'),
        'beats_stock_history_rule': lower_positive('history_frequency'),
        'equivalent_to_historical_sigma': _finite(model_ap) and _finite(sigma_ap) and abs(model_ap - sigma_ap) <= tolerance,
        'scope': ('Single frozen 2017 evaluation of the agreed risk-only benchmark. 2017 was previously used in the '
                  'earlier continuation study, so it is a near-independent rather than untouched test. Alerts '
                  'allocate analyst attention; no return or trading claim.')}
