"""
script_etl DAG test cases
"""

DAG_NAME = "script_etl"


def test_dag_is_importable(dag_bag):
    dag = dag_bag.get_dag(DAG_NAME)
    assert dag is not None
    assert dag.params['dryrun'] == 'no'


def test_get_args_dryrun(dag_bag):
    get_args = dag_bag.get_dag(DAG_NAME).get_task('get_args').python_callable
    extra_args = ['--analysisId', 'ana_1']

    assert get_args(extra_args, 'delete_analysis')[-2:] == extra_args
    assert get_args(extra_args, 'delete_analysis', None)[-2:] == extra_args
    assert get_args(extra_args, 'delete_analysis', 'yes')[-3:] == extra_args + ['--dryrun']
    # not added twice when already typed in extra_args
    assert get_args(extra_args + ['--dryrun'], 'delete_analysis', 'yes').count('--dryrun') == 1
    assert get_args(None, 'delete_analysis', 'yes')[-1] == '--dryrun'
