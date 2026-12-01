from validation.summarize_live import backlog, grouped, quantile


def test_backlog_distinguishes_waiting_to_submit_from_unfinished_committed_tasks():
    run = {
        "observation_seconds": 6,
        "samples": [
            {
                "id": "a",
                "intended_at": 0,
                "submitted_at": 0,
                "committed_at": 1,
                "finished_at": 3,
            },
            {
                "id": "b",
                "intended_at": 1,
                "submitted_at": 2,
                "committed_at": 4,
                "finished_at": 6,
            },
        ],
    }
    at_two = next(p for p in backlog(run, 2) if p["seconds"] == 2)
    assert at_two["offered_unfinished"] == 2
    assert at_two["committed_unfinished"] == 1
    final = backlog(run, 2)[-1]
    assert final["completed"] == 2
    assert final["committed_unfinished"] == 0


def test_nearest_rank_quantile_handles_small_sample_tail():
    assert quantile([100, 1, 3, 2], 50) == 2
    assert quantile([100, 1, 3, 2], 95) == 100


def test_pooled_tail_is_not_the_median_of_trial_tails():
    def run(values):
        return dict(
            mode="redis",
            offered_rate=None,
            relay_count=0,
            jobs_per_second=10,
            enqueue_to_start_ms={"p95": quantile(values, 95)},
            samples=[{"enqueue_to_start_ms": v} for v in values],
            sql={"statements": 0, "commits": 0},
            jobs=len(values),
            sql_log_bytes=0,
            sql_container_cpu_percent_of_one_core=1,
            business_probe={"latency_ms": {"p95": 1}},
        )

    result = grouped([run([1] * 100), run([100])])[0]
    assert result["median_trial_p95_ms"] == 50.5
    assert result["pooled_p95_ms"] == 1
