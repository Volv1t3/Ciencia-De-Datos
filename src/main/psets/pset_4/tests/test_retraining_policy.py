from datetime import date

import pytest

from retraining.politica import load_policy, select_holdout, trigger
from simulacion.batches import build_batches


def inputs():
    batches = [{**batch.to_dict(), 'scored': True} for batch in build_batches()]
    records = [{'scenario': 'drift', 'batch_id': i, 'eventos': 20, 'batch_labeled_rows': 100,
                'exposure_ssd_months': 100, 'pr_auc_evento': .05, 'cost_by_k': {'20': 4001.}}
               for i in range(1, 9)]
    return batches, records


def test_only_mature_consecutive_supported_performance():
    batches, rows = inputs()
    policy = load_policy()
    assert not trigger(batches, rows, {}, 'drift', date(2019, 12, 4), policy)['train']
    assert trigger(batches, rows, {}, 'drift', date(2019, 12, 8), policy)['batches'] == [1, 2]
    rows[1]['eventos'] = 19
    for index in range(2, 8):
        rows[index]['cost_by_k'] = {'20': 4000.}
    reports = {i: {'cv_comparable': False, 'cv_lower_bound': .2, 'high_drift_features': ['edad']}
               for i in range(1, 9)}
    result = trigger(batches, rows, reports, 'drift', date(2019, 12, 27), policy)
    assert not result['train'] and result['evaluaciones'][1]['desempeno'] == 'desconocido'
    assert trigger(batches, rows, reports, 'drift', date(2019, 12, 30), policy)['motivo'] == 'calendario'
    assert not trigger(batches, rows, reports, 'drift', date(2019, 12, 30), policy, 8)['train']
    for i in (3, 4):
        reports[i]['cv_comparable'] = True
    result = trigger(batches, rows, reports, 'drift', date(2019, 12, 16), policy)
    assert result['motivo'] == 'desempeno' and result['batches'] == [3, 4]


def test_holdout_and_strict_embargo():
    batches, rows = inputs()
    policy = load_policy()
    batch, end = select_holdout(batches, rows, 'drift', date(2019, 12, 21), policy)
    assert batch['batch_id'] == 5
    assert (date.fromisoformat(batch['start']) - end).days == 31
    with pytest.raises(ValueError, match='maduro'):
        select_holdout(batches, rows, 'drift', date(2019, 12, 21), policy, 6)


def test_snapshot_from_share_matches_owner_table():
    from retraining.reentrenar import same_table

    share = 'WXVGCFK_QF18928_S_CDATOS_PSET2_SNOWFLAKE_SHARE_1792893424527.S_CDATOS_PSET2_OBT.OBT_MC1_RN'
    assert same_table(share, 'S_CDATOS_PSET2.S_CDATOS_PSET2_OBT.OBT_MC1_RN')
    assert not same_table(share, 'S_CDATOS_PSET2.S_CDATOS_PSET2_OBT.OBT_MC2_RN')
