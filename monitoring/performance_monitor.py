# Advanced Performance Monitoring Interface
# Collects tier, compression, ML-routing and integration metrics for the
# tiered storage engine, and raises threshold-based alerts.

import asyncio
import json
import logging
import time
from datetime import datetime, timedelta
from pathlib import Path
from typing import Dict, List, Optional, Any, Union
from dataclasses import dataclass, asdict
from enum import Enum
import threading
import psutil
import numpy as np
from collections import defaultdict, deque

logger = logging.getLogger(__name__)

class AlertSeverity(Enum):
    INFO = "info"
    WARNING = "warning"
    CRITICAL = "critical"

@dataclass
class TierMetrics:
    """Storage tier performance metrics"""
    tier_name: str
    read_operations: int = 0
    write_operations: int = 0
    avg_read_time_ms: float = 0.0
    avg_write_time_ms: float = 0.0
    cache_hit_rate: float = 0.0
    error_rate: float = 0.0
    utilization_percent: float = 0.0
    auto_migration_count: int = 0
    optimal_placement_accuracy: float = 0.0

@dataclass
class CompressionMetrics:
    """Compression subsystem metrics"""
    algorithm_usage: Dict[str, int]
    compression_ratios: Dict[str, float]
    avg_compression_time_ms: Dict[str, float]
    avg_decompression_time_ms: Dict[str, float]
    space_saved_bytes: int = 0
    algorithm_selection_accuracy: float = 0.0
    parallel_efficiency: float = 0.0

@dataclass
class MLMetrics:
    """ML optimization performance metrics"""
    dataset_optimization_time_ms: float = 0.0
    feature_extraction_time_ms: float = 0.0
    data_type_optimization_savings: float = 0.0
    model_routing_accuracy: float = 0.0
    preprocessing_efficiency: float = 0.0
    storage_efficiency: float = 0.0
    training_data_access_time_ms: float = 0.0

@dataclass
class IntegrationMetrics:
    """Cross-system integration metrics"""
    webhook_response_times: Dict[str, float]
    data_pipeline_throughput: float = 0.0
    cross_system_sync_latency_ms: float = 0.0
    api_integration_success_rate: float = 0.0
    real_time_processing_latency_ms: float = 0.0
    connection_pool_efficiency: float = 0.0
    cache_hit_rate: float = 0.0

@dataclass
class SystemMetrics:
    """System-level performance metrics"""
    memory_usage_bytes: int = 0
    memory_usage_percent: float = 0.0
    cpu_usage_percent: float = 0.0
    disk_io_read_bytes: int = 0
    disk_io_write_bytes: int = 0
    network_io_bytes: int = 0
    concurrent_operations: int = 0
    error_rate: float = 0.0
    uptime_seconds: float = 0.0

@dataclass
class PerformanceSnapshot:
    """Complete performance snapshot"""
    timestamp: datetime
    tier_metrics: Dict[str, TierMetrics]
    compression_metrics: CompressionMetrics
    ml_metrics: MLMetrics
    integration_metrics: IntegrationMetrics
    system_metrics: SystemMetrics
    overall_efficiency_score: float = 0.0

class PerformanceEvent:
    """Performance event for real-time tracking"""
    def __init__(self, event_type: str, data: Dict[str, Any], severity: AlertSeverity = AlertSeverity.INFO):
        self.timestamp = datetime.now()
        self.event_type = event_type
        self.data = data
        self.severity = severity

class StoragePerformanceMonitor:
    """Advanced performance monitor for the tiered storage engine"""

    def __init__(self, config: Dict[str, Any]):
        self.config = config
        # Names of downstream systems whose webhook latency is tracked.
        # Callers override this to match their own deployment.
        self.integrated_systems: List[str] = list(
            config.get("integrated_systems", ["ingest_service", "analytics_service"])
        )
        self.monitoring_enabled = True
        self.start_time = time.time()
        
        # Performance history (last 1000 snapshots)
        self.performance_history = deque(maxlen=1000)
        
        # Real-time metrics accumulation
        self.tier_stats = defaultdict(lambda: defaultdict(list))
        self.compression_stats = defaultdict(list)
        self.ml_stats = defaultdict(list)
        self.integration_stats = defaultdict(list)
        self.event_queue = deque(maxlen=10000)
        
        # Alert thresholds
        self.alert_thresholds = {
            'max_tier_response_time_ms': 1000,
            'min_compression_ratio': 0.3,
            'max_ml_processing_time_ms': 30000,
            'max_integration_latency_ms': 5000,
            'max_error_rate': 0.05,
            'max_memory_usage_percent': 80,
            'max_cpu_usage_percent': 80,
        }
        
        # Background monitoring thread
        self.monitoring_thread = None
        self.stop_monitoring = threading.Event()
        
        logger.info("Storage performance monitor initialized")
    
    def start_monitoring(self):
        """Start background performance monitoring"""
        if self.monitoring_thread is None or not self.monitoring_thread.is_alive():
            self.stop_monitoring.clear()
            self.monitoring_thread = threading.Thread(target=self._monitoring_loop)
            self.monitoring_thread.daemon = True
            self.monitoring_thread.start()
            logger.info("Performance monitoring started")
    
    def stop_monitoring_system(self):
        """Stop background monitoring"""
        self.stop_monitoring.set()
        if self.monitoring_thread:
            self.monitoring_thread.join(timeout=5)
        logger.info("Performance monitoring stopped")
    
    def _monitoring_loop(self):
        """Background monitoring loop"""
        while not self.stop_monitoring.is_set():
            try:
                # Collect performance snapshot
                snapshot = self._collect_performance_snapshot()
                self.performance_history.append(snapshot)
                
                # Check for alerts
                self._check_alerts(snapshot)
                
                # Wait for next collection interval
                self.stop_monitoring.wait(10)  # 10-second intervals
                
            except Exception as e:
                logger.error(f"Error in monitoring loop: {e}")
                self.stop_monitoring.wait(10)
    
    def _collect_performance_snapshot(self) -> PerformanceSnapshot:
        """Collect current performance metrics"""
        return PerformanceSnapshot(
            timestamp=datetime.now(),
            tier_metrics=self._collect_tier_metrics(),
            compression_metrics=self._collect_compression_metrics(),
            ml_metrics=self._collect_ml_metrics(),
            integration_metrics=self._collect_integration_metrics(),
            system_metrics=self._collect_system_metrics(),
            overall_efficiency_score=self._calculate_overall_efficiency()
        )
    
    def _collect_tier_metrics(self) -> Dict[str, TierMetrics]:
        """Collect storage tier performance metrics"""
        tier_metrics = {}
        
        for tier_name in ['hot', 'warm', 'cold', 'archive']:
            stats = self.tier_stats[tier_name]
            
            tier_metrics[tier_name] = TierMetrics(
                tier_name=tier_name,
                read_operations=len(stats.get('read_operations', [])),
                write_operations=len(stats.get('write_operations', [])),
                avg_read_time_ms=np.mean(stats.get('read_times', [0])),
                avg_write_time_ms=np.mean(stats.get('write_times', [0])),
                cache_hit_rate=np.mean(stats.get('cache_hits', [0])),
                error_rate=np.mean(stats.get('error_rates', [0])),
                utilization_percent=stats.get('utilization', [0])[-1] if stats.get('utilization') else 0,
                auto_migration_count=len(stats.get('migrations', [])),
                optimal_placement_accuracy=np.mean(stats.get('placement_accuracy', [0]))
            )
        
        return tier_metrics
    
    def _collect_compression_metrics(self) -> CompressionMetrics:
        """Collect compression performance metrics"""
        stats = self.compression_stats
        
        return CompressionMetrics(
            algorithm_usage=dict(stats.get('algorithm_usage', {})),
            compression_ratios=dict(stats.get('compression_ratios', {})),
            avg_compression_time_ms=dict(stats.get('compression_times', {})),
            avg_decompression_time_ms=dict(stats.get('decompression_times', {})),
            space_saved_bytes=sum(stats.get('space_saved', [])),
            algorithm_selection_accuracy=np.mean(stats.get('selection_accuracy', [0])),
            parallel_efficiency=np.mean(stats.get('parallel_efficiency', [0]))
        )
    
    def _collect_ml_metrics(self) -> MLMetrics:
        """Collect ML optimization metrics"""
        stats = self.ml_stats
        
        return MLMetrics(
            dataset_optimization_time_ms=np.mean(stats.get('optimization_times', [0])),
            feature_extraction_time_ms=np.mean(stats.get('extraction_times', [0])),
            data_type_optimization_savings=np.mean(stats.get('type_optimization_savings', [0])),
            model_routing_accuracy=np.mean(stats.get('routing_accuracy', [0])),
            preprocessing_efficiency=np.mean(stats.get('preprocessing_efficiency', [0])),
            storage_efficiency=np.mean(stats.get('storage_efficiency', [0])),
            training_data_access_time_ms=np.mean(stats.get('access_times', [0]))
        )
    
    def _collect_integration_metrics(self) -> IntegrationMetrics:
        """Collect integration performance metrics"""
        stats = self.integration_stats
        
        webhook_times = {}
        for system in self.integrated_systems:
            webhook_times[system] = np.mean(stats.get(f'{system}_webhook_times', [0]))
        
        return IntegrationMetrics(
            webhook_response_times=webhook_times,
            data_pipeline_throughput=np.mean(stats.get('pipeline_throughput', [0])),
            cross_system_sync_latency_ms=np.mean(stats.get('sync_latency', [0])),
            api_integration_success_rate=np.mean(stats.get('integration_success_rate', [0])),
            real_time_processing_latency_ms=np.mean(stats.get('realtime_latency', [0])),
            connection_pool_efficiency=np.mean(stats.get('pool_efficiency', [0])),
            cache_hit_rate=np.mean(stats.get('cache_hit_rate', [0]))
        )
    
    def _collect_system_metrics(self) -> SystemMetrics:
        """Collect system-level metrics"""
        try:
            memory = psutil.virtual_memory()
            cpu_percent = psutil.cpu_percent(interval=0.1)
            disk_io = psutil.disk_io_counters()
            net_io = psutil.net_io_counters()
            
            return SystemMetrics(
                memory_usage_bytes=memory.used,
                memory_usage_percent=memory.percent,
                cpu_usage_percent=cpu_percent,
                disk_io_read_bytes=disk_io.read_bytes if disk_io else 0,
                disk_io_write_bytes=disk_io.write_bytes if disk_io else 0,
                network_io_bytes=(net_io.bytes_sent + net_io.bytes_recv) if net_io else 0,
                concurrent_operations=threading.active_count(),
                error_rate=self._calculate_error_rate(),
                uptime_seconds=time.time() - self.start_time
            )
        except Exception as e:
            logger.warning(f"Failed to collect system metrics: {e}")
            return SystemMetrics()
    
    def _calculate_overall_efficiency(self) -> float:
        """Calculate a single 0-1 health score across tier, compression and ML metrics"""
        try:
            # Weighted efficiency calculation
            tier_efficiency = self._calculate_tier_efficiency()
            compression_efficiency = self._calculate_compression_efficiency()
            ml_efficiency = self._calculate_ml_efficiency()
            integration_efficiency = self._calculate_integration_efficiency()
            
            # Weighted average (tier and compression are most critical)
            weights = {
                'tier': 0.3,
                'compression': 0.25,
                'ml': 0.25,
                'integration': 0.2
            }
            
            efficiency_score = (
                tier_efficiency * weights['tier'] +
                compression_efficiency * weights['compression'] +
                ml_efficiency * weights['ml'] +
                integration_efficiency * weights['integration']
            )
            
            return min(max(efficiency_score, 0.0), 1.0)  # Clamp between 0 and 1
            
        except Exception as e:
            logger.warning(f"Failed to calculate overall efficiency: {e}")
            return 0.0
    
    def _calculate_tier_efficiency(self) -> float:
        """Calculate tier management efficiency"""
        if not self.performance_history:
            return 0.0
        
        recent_snapshots = list(self.performance_history)[-10:]  # Last 10 snapshots
        
        efficiencies = []
        for snapshot in recent_snapshots:
            tier_metrics = snapshot.tier_metrics
            
            # Calculate based on optimal placement accuracy and response times
            placement_scores = [m.optimal_placement_accuracy for m in tier_metrics.values()]
            response_scores = []
            
            for tier_name, metrics in tier_metrics.items():
                target_time = {'hot': 50, 'warm': 200, 'cold': 1000, 'archive': 5000}
                actual_time = max(metrics.avg_read_time_ms, metrics.avg_write_time_ms)
                response_scores.append(min(target_time[tier_name] / max(actual_time, 1), 1.0))
            
            if placement_scores and response_scores:
                efficiencies.append((np.mean(placement_scores) + np.mean(response_scores)) / 2)
        
        return np.mean(efficiencies) if efficiencies else 0.0
    
    def _calculate_compression_efficiency(self) -> float:
        """Calculate compression efficiency"""
        stats = self.compression_stats
        
        # Based on compression ratios and algorithm selection accuracy
        ratios = list(stats.get('compression_ratios', {}).values())
        accuracy = stats.get('selection_accuracy', [0])
        
        if ratios and accuracy:
            avg_ratio = np.mean(ratios)
            avg_accuracy = np.mean(accuracy)
            
            # Good compression ratio is around 0.3-0.5, excellent accuracy is >0.9
            ratio_score = min((1.0 - avg_ratio) / 0.7, 1.0)  # Lower ratio is better
            
            return (ratio_score + avg_accuracy) / 2
        
        return 0.0
    
    def _calculate_ml_efficiency(self) -> float:
        """Calculate ML optimization efficiency"""
        stats = self.ml_stats
        
        # Based on routing accuracy and storage efficiency
        routing_acc = np.mean(stats.get('routing_accuracy', [0]))
        storage_eff = np.mean(stats.get('storage_efficiency', [0]))
        
        return (routing_acc + storage_eff) / 2
    
    def _calculate_integration_efficiency(self) -> float:
        """Calculate integration efficiency"""
        stats = self.integration_stats
        
        # Based on success rate and latency
        success_rate = np.mean(stats.get('integration_success_rate', [0]))
        latencies = stats.get('sync_latency', [0])
        
        if latencies:
            # Target latency is 1000ms, excellent is <500ms
            avg_latency = np.mean(latencies)
            latency_score = min(1000 / max(avg_latency, 100), 1.0)
        else:
            latency_score = 0.0
        
        return (success_rate + latency_score) / 2
    
    def _calculate_error_rate(self) -> float:
        """Calculate recent error rate"""
        recent_events = [e for e in self.event_queue if (datetime.now() - e.timestamp).seconds < 300]
        error_events = [e for e in recent_events if e.severity == AlertSeverity.CRITICAL]
        
        if recent_events:
            return len(error_events) / len(recent_events)
        return 0.0
    
    def _check_alerts(self, snapshot: PerformanceSnapshot):
        """Check performance metrics against alert thresholds"""
        alerts = []
        
        # System-level alerts
        if snapshot.system_metrics.memory_usage_percent > self.alert_thresholds['max_memory_usage_percent']:
            alerts.append({
                'type': 'high_memory_usage',
                'value': snapshot.system_metrics.memory_usage_percent,
                'threshold': self.alert_thresholds['max_memory_usage_percent'],
                'severity': AlertSeverity.WARNING
            })
        
        if snapshot.system_metrics.cpu_usage_percent > self.alert_thresholds['max_cpu_usage_percent']:
            alerts.append({
                'type': 'high_cpu_usage',
                'value': snapshot.system_metrics.cpu_usage_percent,
                'threshold': self.alert_thresholds['max_cpu_usage_percent'],
                'severity': AlertSeverity.WARNING
            })
        
        # Tier performance alerts
        for tier_name, metrics in snapshot.tier_metrics.items():
            if max(metrics.avg_read_time_ms, metrics.avg_write_time_ms) > self.alert_thresholds['max_tier_response_time_ms']:
                alerts.append({
                    'type': 'slow_tier_response',
                    'tier': tier_name,
                    'value': max(metrics.avg_read_time_ms, metrics.avg_write_time_ms),
                    'threshold': self.alert_thresholds['max_tier_response_time_ms'],
                    'severity': AlertSeverity.WARNING
                })
        
        # Overall efficiency alert
        if snapshot.overall_efficiency_score < 0.7:
            alerts.append({
                'type': 'low_overall_efficiency',
                'value': snapshot.overall_efficiency_score,
                'threshold': 0.7,
                'severity': AlertSeverity.WARNING
            })
        
        # Log alerts
        for alert in alerts:
            logger.warning(f"Performance Alert: {alert}")
            self.record_event('performance_alert', alert, alert['severity'])
    
    def record_event(self, event_type: str, data: Dict[str, Any], severity: AlertSeverity = AlertSeverity.INFO):
        """Record a performance event"""
        event = PerformanceEvent(event_type, data, severity)
        self.event_queue.append(event)
    
    # Public API methods for integration with your existing systems
    
    def record_tier_operation(self, tier: str, operation: str, duration_ms: float, success: bool):
        """Record a tier operation for monitoring"""
        self.tier_stats[tier][f'{operation}_operations'].append(1)
        self.tier_stats[tier][f'{operation}_times'].append(duration_ms)
        if not success:
            self.tier_stats[tier]['error_rates'].append(1)
        else:
            self.tier_stats[tier]['error_rates'].append(0)
    
    def record_compression_operation(self, algorithm: str, original_size: int, compressed_size: int, duration_ms: float):
        """Record a compression operation"""
        ratio = compressed_size / original_size if original_size > 0 else 1.0
        
        if algorithm not in self.compression_stats['algorithm_usage']:
            self.compression_stats['algorithm_usage'][algorithm] = 0
        self.compression_stats['algorithm_usage'][algorithm] += 1
        
        self.compression_stats['compression_ratios'][algorithm] = ratio
        self.compression_stats['compression_times'][algorithm] = duration_ms
        self.compression_stats['space_saved'].append(original_size - compressed_size)
    
    def record_ml_operation(self, operation_type: str, dataset_size: int, duration_ms: float, efficiency_score: float):
        """Record an ML operation"""
        self.ml_stats[f'{operation_type}_times'].append(duration_ms)
        if operation_type == 'optimization':
            self.ml_stats['storage_efficiency'].append(efficiency_score)
        elif operation_type == 'routing':
            self.ml_stats['routing_accuracy'].append(efficiency_score)
    
    def record_integration_operation(self, system: str, operation: str, duration_ms: float, success: bool):
        """Record a cross-system integration operation"""
        self.integration_stats[f'{system}_{operation}_times'].append(duration_ms)
        self.integration_stats['integration_success_rate'].append(1.0 if success else 0.0)
    
    def get_performance_summary(self) -> Dict[str, Any]:
        """Get comprehensive performance summary"""
        if not self.performance_history:
            return {"error": "No performance data available"}
        
        latest = self.performance_history[-1]
        
        # Calculate averages over recent history
        recent_snapshots = list(self.performance_history)[-60:]  # Last 10 minutes
        
        avg_overall_efficiency = np.mean([s.overall_efficiency_score for s in recent_snapshots])
        
        return {
            "timestamp": latest.timestamp.isoformat(),
            "overall_efficiency_score": latest.overall_efficiency_score,
            "avg_overall_efficiency_1h": avg_overall_efficiency,
            "tier_metrics": {name: asdict(metrics) for name, metrics in latest.tier_metrics.items()},
            "compression_metrics": asdict(latest.compression_metrics),
            "ml_metrics": asdict(latest.ml_metrics),
            "integration_metrics": asdict(latest.integration_metrics),
            "system_metrics": asdict(latest.system_metrics),
            "uptime_hours": latest.system_metrics.uptime_seconds / 3600,
            "performance_trends": self._get_performance_trends(recent_snapshots)
        }
    
    def _get_performance_trends(self, snapshots: List[PerformanceSnapshot]) -> Dict[str, str]:
        """Calculate performance trends"""
        if len(snapshots) < 2:
            return {"error": "Insufficient data for trends"}
        
        # Calculate trends for key metrics
        efficiency_scores = [s.overall_efficiency_score for s in snapshots]
        memory_usage = [s.system_metrics.memory_usage_percent for s in snapshots]
        cpu_usage = [s.system_metrics.cpu_usage_percent for s in snapshots]
        
        def trend_direction(values):
            if len(values) < 2:
                return "stable"
            recent_avg = np.mean(values[-5:])
            older_avg = np.mean(values[:5])
            diff = (recent_avg - older_avg) / max(older_avg, 0.01)
            
            if diff > 0.1:
                return "increasing"
            elif diff < -0.1:
                return "decreasing"
            else:
                return "stable"
        
        return {
            "overall_efficiency": trend_direction(efficiency_scores),
            "memory_usage": trend_direction(memory_usage),
            "cpu_usage": trend_direction(cpu_usage)
        }
    
    def export_metrics(self, filepath: str, format: str = "json"):
        """Export performance metrics to file"""
        try:
            data = {
                "export_timestamp": datetime.now().isoformat(),
                "config": self.config,
                "alert_thresholds": self.alert_thresholds,
                "performance_history": [
                    {
                        "timestamp": snapshot.timestamp.isoformat(),
                        "overall_efficiency_score": snapshot.overall_efficiency_score,
                        "tier_metrics": {name: asdict(metrics) for name, metrics in snapshot.tier_metrics.items()},
                        "compression_metrics": asdict(snapshot.compression_metrics),
                        "ml_metrics": asdict(snapshot.ml_metrics),
                        "integration_metrics": asdict(snapshot.integration_metrics),
                        "system_metrics": asdict(snapshot.system_metrics)
                    }
                    for snapshot in self.performance_history
                ]
            }
            
            if format.lower() == "json":
                with open(filepath, 'w') as f:
                    json.dump(data, f, indent=2, default=str)
            else:
                raise ValueError(f"Unsupported format: {format}")
            
            logger.info(f"Performance metrics exported to {filepath}")
            
        except Exception as e:
            logger.error(f"Failed to export metrics: {e}")
            raise


# Example usage and integration hooks
if __name__ == "__main__":
    # Example configuration
    config = {
        "monitoring_interval": 10,
        "history_retention": 1000,
        "alert_enabled": True
    }
    
    # Create and start monitor
    monitor = StoragePerformanceMonitor(config)
    monitor.start_monitoring()
    
    try:
        # Simulate some operations
        import time
        
        for i in range(10):
            # Simulate tier operations
            monitor.record_tier_operation("hot", "read", 45.5, True)
            monitor.record_tier_operation("warm", "write", 150.2, True)
            
            # Simulate compression operations
            monitor.record_compression_operation("zstd", 1000, 300, 25.5)
            monitor.record_compression_operation("gzip", 2000, 800, 45.2)
            
            # Simulate ML operations
            monitor.record_ml_operation("optimization", 50000, 2500, 0.85)
            monitor.record_ml_operation("routing", 10000, 150, 0.92)
            
            # Simulate integration operations
            monitor.record_integration_operation("ingest_service", "webhook", 250, True)
            monitor.record_integration_operation("analytics_service", "sync", 450, True)
            
            time.sleep(2)
        
        # Get summary
        summary = monitor.get_performance_summary()
        print(json.dumps(summary, indent=2, default=str))
        
    finally:
        monitor.stop_monitoring_system()
