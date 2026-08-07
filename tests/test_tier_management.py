"""Tests for adaptive tier management: access tracking, scoring, planning."""

import asyncio
from datetime import datetime, timedelta
from pathlib import Path

import pytest

from adaptive_tier_management import (
    AccessPattern,
    AdaptiveTierManager,
    StorageTier,
    TierPredictionModel,
)


def make_pattern(
    file_id: str = "f1",
    access_count: int = 1,
    access_frequency: float = 0.0,
    tier: StorageTier = StorageTier.WARM,
    file_size: int = 1024,
    last_access: datetime = None,
) -> AccessPattern:
    now = last_access or datetime.now()
    return AccessPattern(
        file_id=file_id,
        access_count=access_count,
        last_access=now,
        access_frequency=access_frequency,
        avg_time_between_access=0.0,
        access_times=[now],
        file_size=file_size,
        current_tier=tier,
        content_type="application/json",
    )


@pytest.fixture
def manager(tmp_path: Path) -> AdaptiveTierManager:
    return AdaptiveTierManager(model_path=tmp_path / "model.joblib")


def test_first_access_creates_a_pattern(manager):
    manager.record_access("f1", StorageTier.WARM, 2048, "application/json")

    pattern = manager.access_patterns["f1"]
    assert pattern.access_count == 1
    assert pattern.file_size == 2048
    assert pattern.current_tier is StorageTier.WARM


def test_repeated_access_accumulates_on_one_pattern(manager):
    for _ in range(5):
        manager.record_access("f1", StorageTier.WARM, 2048, "application/json")

    assert len(manager.access_patterns) == 1
    assert manager.access_patterns["f1"].access_count == 5
    assert len(manager.access_patterns["f1"].access_times) == 5


def test_feature_extraction_has_one_value_per_named_feature():
    model = TierPredictionModel()

    features = model.extract_features(make_pattern())

    assert features.shape == (len(model.feature_names),)


def test_frequently_accessed_files_score_higher_than_cold_ones():
    model = TierPredictionModel()

    hot = make_pattern("hot", access_count=500, access_frequency=100.0)
    cold = make_pattern(
        "cold",
        access_count=1,
        access_frequency=0.01,
        last_access=datetime.now() - timedelta(days=400),
    )

    assert model.calculate_tier_score(hot) > model.calculate_tier_score(cold)


def test_an_untrained_model_still_returns_a_valid_tier():
    model = TierPredictionModel()

    tier, confidence = model.predict_optimal_tier(make_pattern())

    assert tier in set(StorageTier)
    assert 0.0 <= confidence <= 1.0


def test_training_needs_a_minimum_number_of_patterns(manager):
    manager.record_access("f1", StorageTier.WARM, 1024, "application/json")

    result = asyncio.run(manager.train_model())

    assert "error" in result


def test_training_persists_the_model(manager, tmp_path):
    for i in range(40):
        manager.access_patterns[f"f{i}"] = make_pattern(
            f"f{i}", access_count=i, access_frequency=float(i)
        )

    result = asyncio.run(manager.train_model())

    assert "error" not in result
    assert manager.prediction_model.is_trained
    assert (tmp_path / "model.joblib").exists()


def test_a_saved_model_can_be_loaded_back(manager, tmp_path):
    for i in range(40):
        manager.access_patterns[f"f{i}"] = make_pattern(
            f"f{i}", access_count=i, access_frequency=float(i)
        )
    asyncio.run(manager.train_model())

    reloaded = AdaptiveTierManager(model_path=tmp_path / "model.joblib")

    assert reloaded.prediction_model.is_trained


def test_an_empty_queue_reports_nothing_to_do(manager):
    result = asyncio.run(manager.process_migration_queue())

    assert result["migrations_processed"] == 0


def test_queued_migrations_are_handed_to_the_executor(manager):
    seen = []

    async def executor(migration):
        seen.append(migration["file_id"])
        return True

    manager.migration_executor = executor
    manager.migration_queue = [
        {
            "file_id": "f1",
            "current_tier": StorageTier.COLD,
            "target_tier": StorageTier.HOT,
            "confidence": 0.9,
            "priority": 5,
            "timestamp": datetime.now(),
        }
    ]
    manager.access_patterns["f1"] = make_pattern("f1", tier=StorageTier.COLD)

    result = asyncio.run(manager.process_migration_queue())

    assert seen == ["f1"]
    assert result["migrations_processed"] == 1
    assert result["successful_migrations"] == 1
    assert manager.access_patterns["f1"].current_tier is StorageTier.HOT


def test_a_failing_executor_is_counted_as_an_unsuccessful_migration(manager):
    async def executor(migration):
        return False

    manager.migration_executor = executor
    manager.migration_queue = [
        {
            "file_id": "f1",
            "current_tier": StorageTier.COLD,
            "target_tier": StorageTier.HOT,
            "confidence": 0.9,
            "priority": 5,
            "timestamp": datetime.now(),
        }
    ]
    manager.access_patterns["f1"] = make_pattern("f1", tier=StorageTier.COLD)

    result = asyncio.run(manager.process_migration_queue())

    assert result["successful_migrations"] == 0
    assert manager.access_patterns["f1"].current_tier is StorageTier.COLD


def test_the_queue_is_drained_highest_priority_first(manager):
    order = []

    async def executor(migration):
        order.append(migration["priority"])
        return True

    manager.migration_executor = executor
    for priority in (2, 9, 5):
        manager.migration_queue.append(
            {
                "file_id": f"f{priority}",
                "current_tier": StorageTier.COLD,
                "target_tier": StorageTier.HOT,
                "confidence": 0.9,
                "priority": priority,
                "timestamp": datetime.now(),
            }
        )
        manager.access_patterns[f"f{priority}"] = make_pattern(
            f"f{priority}", tier=StorageTier.COLD
        )

    asyncio.run(manager.process_migration_queue())

    assert order == [9, 5, 2]


def test_metrics_report_the_tracked_population(manager):
    manager.record_access("f1", StorageTier.HOT, 1024, "application/json")
    manager.record_access("f2", StorageTier.COLD, 4096, "application/json")

    metrics = manager.get_performance_metrics()

    assert metrics["total_files_tracked"] == 2
    assert metrics["tier_distribution"]["hot"] == 1
    assert metrics["tier_distribution"]["cold"] == 1
    assert metrics["model_trained"] is False
