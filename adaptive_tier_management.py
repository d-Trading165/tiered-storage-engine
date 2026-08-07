#!/usr/bin/env python3
"""
Adaptive Tier Management System

Tracks per-object access patterns and uses a RandomForest regressor to predict
which tier each object belongs in, queueing migrations when the prediction
disagrees with the object's current tier.

This module decides *what* should move. Actually moving the bytes is the job of
the ``migration_executor`` callback passed to ``AdaptiveTierManager``; without
one the manager runs in planning-only mode.
"""
import asyncio
import json
import logging
import time
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Awaitable, Callable, Dict, List, Optional, Tuple
from dataclasses import dataclass
from enum import Enum

import numpy as np
import pandas as pd
from sklearn.ensemble import RandomForestRegressor
from sklearn.preprocessing import StandardScaler
from sklearn.model_selection import train_test_split
from sklearn.metrics import mean_absolute_error, r2_score
import joblib

logger = logging.getLogger(__name__)

class StorageTier(str, Enum):
    """Storage tier definitions"""
    HOT = "hot"      # < 1ms access, SSD/NVMe, most recent data
    WARM = "warm"    # < 10ms access, SSD, frequently accessed
    COLD = "cold"    # < 100ms access, HDD, infrequently accessed
    ARCHIVE = "archive"  # > 1s access, cloud/tape, rarely accessed

@dataclass
class AccessPattern:
    """Data access pattern metrics"""
    file_id: str
    access_count: int
    last_access: datetime
    access_frequency: float  # accesses per day
    avg_time_between_access: float  # hours
    access_times: List[datetime]
    file_size: int
    current_tier: StorageTier
    content_type: str
    
    # Derived metrics
    recency_score: float = 0.0  # How recently accessed (0-1)
    frequency_score: float = 0.0  # How frequently accessed (0-1)
    size_score: float = 0.0  # Size efficiency score (0-1)
    
class TierPredictionModel:
    """ML model for predicting optimal storage tier"""
    
    def __init__(self):
        self.model = RandomForestRegressor(
            n_estimators=100,
            max_depth=10,
            random_state=42,
            n_jobs=-1
        )
        self.scaler = StandardScaler()
        self.is_trained = False
        self.feature_names = [
            'access_count', 'recency_hours', 'frequency_per_day',
            'avg_hours_between_access', 'file_size_mb', 'content_type_encoded'
        ]
        
    def extract_features(self, pattern: AccessPattern) -> np.ndarray:
        """Extract features from access pattern"""
        now = datetime.now()
        
        # Time-based features
        recency_hours = (now - pattern.last_access).total_seconds() / 3600
        
        # Content type encoding (simple numeric mapping)
        content_type_map = {
            'application/json': 1,
            'text/plain': 2, 
            'image/': 3,
            'video/': 4,
            'audio/': 5,
            'application/octet-stream': 6
        }
        content_type_encoded = content_type_map.get(pattern.content_type, 0)
        
        features = np.array([
            pattern.access_count,
            recency_hours,
            pattern.access_frequency,
            pattern.avg_time_between_access,
            pattern.file_size / (1024 * 1024),  # Convert to MB
            content_type_encoded
        ])
        
        return features
    
    def calculate_tier_score(self, pattern: AccessPattern) -> float:
        """Calculate optimal tier score (0=archive, 1=hot)"""
        now = datetime.now()
        
        # Recency component (0-1, higher = more recent)
        hours_since_access = (now - pattern.last_access).total_seconds() / 3600
        recency_score = max(0, 1 - (hours_since_access / (24 * 7)))  # 1 week decay
        
        # Frequency component (0-1, higher = more frequent)
        frequency_score = min(1, pattern.access_frequency / 10)  # Cap at 10 accesses/day
        
        # Size efficiency (smaller files prefer higher tiers)
        size_mb = pattern.file_size / (1024 * 1024)
        size_score = max(0, 1 - (size_mb / 100))  # Penalty for files > 100MB
        
        # Weighted combination
        tier_score = (
            recency_score * 0.4 +
            frequency_score * 0.4 +
            size_score * 0.2
        )
        
        return min(1.0, max(0.0, tier_score))
    
    def train(self, patterns: List[AccessPattern]) -> Dict[str, float]:
        """Train the tier prediction model"""
        if len(patterns) < 10:
            logger.warning("Not enough data for training (need at least 10 patterns)")
            return {"error": "insufficient_data"}
        
        # Extract features and targets
        X = np.array([self.extract_features(p) for p in patterns])
        y = np.array([self.calculate_tier_score(p) for p in patterns])
        
        # Split data
        X_train, X_test, y_train, y_test = train_test_split(
            X, y, test_size=0.2, random_state=42
        )
        
        # Scale features
        X_train_scaled = self.scaler.fit_transform(X_train)
        X_test_scaled = self.scaler.transform(X_test)
        
        # Train model
        self.model.fit(X_train_scaled, y_train)
        
        # Evaluate
        y_pred = self.model.predict(X_test_scaled)
        mae = mean_absolute_error(y_test, y_pred)
        r2 = r2_score(y_test, y_pred)
        
        self.is_trained = True
        
        return {
            "mae": mae,
            "r2_score": r2,
            "training_samples": len(X_train),
            "test_samples": len(X_test),
            "feature_importance": dict(zip(self.feature_names, self.model.feature_importances_))
        }
    
    def predict_optimal_tier(self, pattern: AccessPattern) -> Tuple[StorageTier, float]:
        """Predict optimal storage tier for a file"""
        if not self.is_trained:
            # Fallback to rule-based prediction
            score = self.calculate_tier_score(pattern)
        else:
            features = self.extract_features(pattern).reshape(1, -1)
            features_scaled = self.scaler.transform(features)
            score = self.model.predict(features_scaled)[0]
        
        # Convert score to tier
        if score >= 0.8:
            return StorageTier.HOT, score
        elif score >= 0.6:
            return StorageTier.WARM, score
        elif score >= 0.3:
            return StorageTier.COLD, score
        else:
            return StorageTier.ARCHIVE, score
    
    def save_model(self, path: Path):
        """Save trained model"""
        if self.is_trained:
            model_data = {
                'model': self.model,
                'scaler': self.scaler,
                'feature_names': self.feature_names
            }
            joblib.dump(model_data, path)
            logger.info(f"Model saved to {path}")
    
    def load_model(self, path: Path) -> bool:
        """Load trained model"""
        try:
            model_data = joblib.load(path)
            self.model = model_data['model']
            self.scaler = model_data['scaler']
            self.feature_names = model_data['feature_names']
            self.is_trained = True
            logger.info(f"Model loaded from {path}")
            return True
        except Exception as e:
            logger.error(f"Failed to load model: {e}")
            return False

class AdaptiveTierManager:
    """Adaptive tier management with ML-based optimization"""
    
    def __init__(
        self,
        model_path: Optional[Path] = None,
        migration_executor: Optional[Callable[[Dict[str, Any]], Awaitable[bool]]] = None,
    ):
        """
        Args:
            model_path: Where the trained tier-prediction model is persisted.
            migration_executor: Async callable that performs the physical move for
                one queued migration and returns whether it succeeded. If omitted,
                this manager only *plans* migrations: ``process_migration_queue``
                will drain the queue without touching any bytes on disk.
        """
        self.prediction_model = TierPredictionModel()
        self.access_patterns: Dict[str, AccessPattern] = {}
        self.migration_queue: List[Dict[str, Any]] = []
        self.migration_executor = migration_executor
        self.model_path = model_path or Path("adaptive_tier_model.joblib")
        
        # Performance tracking
        self.migration_stats = {
            "total_migrations": 0,
            "successful_migrations": 0,
            "latency_improvements": [],
            "space_savings": []
        }
        
        # Load existing model if available
        if self.model_path.exists():
            self.prediction_model.load_model(self.model_path)
    
    def record_access(
        self, 
        file_id: str, 
        current_tier: StorageTier,
        file_size: int,
        content_type: str
    ):
        """Record file access for pattern learning"""
        now = datetime.now()
        
        if file_id in self.access_patterns:
            pattern = self.access_patterns[file_id]
            pattern.access_count += 1
            pattern.last_access = now
            pattern.access_times.append(now)
            
            # Recalculate frequency metrics
            pattern.access_frequency = self._calculate_frequency(pattern.access_times)
            pattern.avg_time_between_access = self._calculate_avg_interval(pattern.access_times)
        else:
            # Create new access pattern
            pattern = AccessPattern(
                file_id=file_id,
                access_count=1,
                last_access=now,
                access_frequency=0.0,
                avg_time_between_access=0.0,
                access_times=[now],
                file_size=file_size,
                current_tier=current_tier,
                content_type=content_type
            )
            self.access_patterns[file_id] = pattern
        
        # Check if migration is needed
        self._evaluate_migration_need(pattern)
    
    def _calculate_frequency(self, access_times: List[datetime]) -> float:
        """Calculate access frequency (accesses per day)"""
        if len(access_times) < 2:
            return 0.0
        
        time_span = (access_times[-1] - access_times[0]).total_seconds() / (24 * 3600)
        if time_span == 0:
            return len(access_times)
        
        return len(access_times) / max(1, time_span)
    
    def _calculate_avg_interval(self, access_times: List[datetime]) -> float:
        """Calculate average time between accesses (hours)"""
        if len(access_times) < 2:
            return 0.0
        
        intervals = [
            (access_times[i] - access_times[i-1]).total_seconds() / 3600
            for i in range(1, len(access_times))
        ]
        return sum(intervals) / len(intervals)
    
    def _evaluate_migration_need(self, pattern: AccessPattern):
        """Evaluate if file needs tier migration"""
        optimal_tier, confidence = self.prediction_model.predict_optimal_tier(pattern)
        
        if optimal_tier != pattern.current_tier and confidence > 0.7:
            migration_task = {
                "file_id": pattern.file_id,
                "current_tier": pattern.current_tier,
                "target_tier": optimal_tier,
                "confidence": confidence,
                "priority": self._calculate_migration_priority(pattern, optimal_tier),
                "timestamp": datetime.now()
            }
            
            self.migration_queue.append(migration_task)
            logger.info(f"Queued migration: {pattern.file_id} from {pattern.current_tier} to {optimal_tier}")
    
    def _calculate_migration_priority(self, pattern: AccessPattern, target_tier: StorageTier) -> int:
        """Calculate migration priority (1-10, higher = more urgent)"""
        base_priority = 5
        
        # High priority for hot data in cold storage
        if target_tier == StorageTier.HOT and pattern.current_tier in [StorageTier.COLD, StorageTier.ARCHIVE]:
            base_priority += 3
        
        # High priority for frequent access
        if pattern.access_frequency > 5:  # 5+ accesses per day
            base_priority += 2
        
        # High priority for recent access
        hours_since_access = (datetime.now() - pattern.last_access).total_seconds() / 3600
        if hours_since_access < 1:  # Accessed in last hour
            base_priority += 2
        
        # Size consideration (smaller files get higher priority for hot tier)
        if target_tier == StorageTier.HOT and pattern.file_size < 10 * 1024 * 1024:  # < 10MB
            base_priority += 1
        
        return min(10, max(1, base_priority))
    
    async def process_migration_queue(self, max_migrations: int = 10) -> Dict[str, Any]:
        """Process pending tier migrations"""
        if not self.migration_queue:
            return {"migrations_processed": 0, "message": "No pending migrations"}
        
        # Sort by priority
        self.migration_queue.sort(key=lambda x: x["priority"], reverse=True)
        
        processed = 0
        successful = 0
        results = []
        
        for migration in self.migration_queue[:max_migrations]:
            try:
                # Simulate migration (replace with actual storage engine call)
                success = await self._execute_migration(migration)
                
                if success:
                    successful += 1
                    self.migration_stats["successful_migrations"] += 1
                    
                    # Update pattern with new tier
                    pattern = self.access_patterns[migration["file_id"]]
                    pattern.current_tier = migration["target_tier"]
                
                processed += 1
                self.migration_stats["total_migrations"] += 1
                
                results.append({
                    "file_id": migration["file_id"],
                    "migration": f"{migration['current_tier']} -> {migration['target_tier']}",
                    "success": success
                })
                
            except Exception as e:
                logger.error(f"Migration failed for {migration['file_id']}: {e}")
        
        # Remove processed migrations
        self.migration_queue = self.migration_queue[max_migrations:]
        
        return {
            "migrations_processed": processed,
            "successful_migrations": successful,
            "success_rate": successful / processed if processed > 0 else 0,
            "queue_remaining": len(self.migration_queue),
            "results": results
        }
    
    async def _execute_migration(self, migration: Dict[str, Any]) -> bool:
        """
        Perform one queued migration.

        Delegates to the ``migration_executor`` supplied at construction time.
        Without one this manager is planning-only: it records the intent and
        reports success without moving any data.
        """
        logger.info(
            "Migrating %s from %s to %s",
            migration["file_id"],
            migration["current_tier"],
            migration["target_tier"],
        )

        if self.migration_executor is None:
            logger.debug("No migration executor configured; planning only")
            return True

        return await self.migration_executor(migration)
    
    async def train_model(self) -> Dict[str, Any]:
        """Train the prediction model with collected access patterns"""
        patterns = list(self.access_patterns.values())
        
        if len(patterns) < 10:
            return {"error": "Not enough access patterns for training", "patterns_needed": 10 - len(patterns)}
        
        training_results = self.prediction_model.train(patterns)
        
        # Save model
        self.prediction_model.save_model(self.model_path)
        
        return {
            "training_results": training_results,
            "total_patterns": len(patterns),
            "model_saved": str(self.model_path)
        }
    
    def get_performance_metrics(self) -> Dict[str, Any]:
        """Get adaptive tier management performance metrics"""
        total_patterns = len(self.access_patterns)
        active_patterns = sum(1 for p in self.access_patterns.values() 
                            if (datetime.now() - p.last_access).days < 7)
        
        # Calculate tier distribution
        tier_distribution = {}
        for tier in StorageTier:
            count = sum(1 for p in self.access_patterns.values() if p.current_tier == tier)
            tier_distribution[tier.value] = count
        
        return {
            "total_files_tracked": total_patterns,
            "active_files_last_week": active_patterns,
            "tier_distribution": tier_distribution,
            "pending_migrations": len(self.migration_queue),
            "migration_stats": self.migration_stats,
            "model_trained": self.prediction_model.is_trained,
            "average_access_frequency": np.mean([p.access_frequency for p in self.access_patterns.values()]) if self.access_patterns else 0
        }

# Example usage
async def demo_adaptive_tier_manager():
    """Walk the manager through a synthetic access history and print the plan."""
    print("Adaptive Tier Management demo")
    print("=" * 50)
    
    manager = AdaptiveTierManager()
    
    # Simulate access patterns
    test_files = [
        ("file1.json", StorageTier.WARM, 1024, "application/json"),
        ("file2.txt", StorageTier.COLD, 5000, "text/plain"),
        ("file3.mp4", StorageTier.ARCHIVE, 50*1024*1024, "video/mp4"),
        ("file4.json", StorageTier.HOT, 2048, "application/json"),
    ]
    
    # Generate access patterns
    for file_id, tier, size, content_type in test_files:
        # Simulate different access patterns
        if "file1" in file_id:
            # Frequent access - should move to hot
            for _ in range(20):
                manager.record_access(file_id, tier, size, content_type)
                await asyncio.sleep(0.01)
        elif "file2" in file_id:
            # Moderate access - should stay warm
            for _ in range(5):
                manager.record_access(file_id, tier, size, content_type)
                await asyncio.sleep(0.01)
        elif "file3" in file_id:
            # Rare access - should stay archive
            manager.record_access(file_id, tier, size, content_type)
        else:
            # Recent but infrequent - might move to warm
            for _ in range(3):
                manager.record_access(file_id, tier, size, content_type)
                await asyncio.sleep(0.01)
    
    # Train model
    print("\n Training prediction model...")
    training_results = await manager.train_model()
    print(f"Training results: {training_results}")
    
    # Process migrations
    print("\n Processing tier migrations...")
    migration_results = await manager.process_migration_queue()
    print(f"Migration results: {migration_results}")
    
    # Get performance metrics
    print("\n Performance metrics:")
    metrics = manager.get_performance_metrics()
    for key, value in metrics.items():
        print(f"{key}: {value}")
    
    return manager

if __name__ == "__main__":
    asyncio.run(demo_adaptive_tier_manager())
