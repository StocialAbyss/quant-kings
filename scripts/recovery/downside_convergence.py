"""Only the iteration budget differs from the original eight-neuron network."""
from downside_neural import estimator as original_estimator,mean_scores
from convergence_io import arguments,candidate_specs as specs,choose,ensemble_id,BUDGETS,SEEDS

def estimator(spec):
    pipeline=original_estimator(spec)
    pipeline.getStages()[-1].setMaxIter(spec['max_iter'])
    return pipeline
