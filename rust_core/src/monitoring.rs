// Monitoring interface for the storage engine.
// Provides lightweight monitoring hooks that integrate with the Python
// monitoring layer in monitoring/performance_monitor.py.

use crate::{StorageResult, StorageError};
use std::time::{Duration, Instant};
use std::sync::Arc;
use tokio::sync::mpsc;
use tracing::{debug, info, warn, instrument};
use serde::{Serialize, Deserialize};

/// Performance event for Rust components
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PerformanceEvent {
    pub timestamp: u64,
    pub event_type: String,
    pub component: String,
    pub operation: String,
    pub duration_ms: u64,
    pub success: bool,
    pub metadata: serde_json::Value,
}

/// Lightweight performance monitor for Rust components
pub struct RustPerformanceMonitor {
    event_sender: Option<mpsc::UnboundedSender<PerformanceEvent>>,
    enabled: bool,
}

impl RustPerformanceMonitor {
    /// Create new Rust performance monitor
    pub fn new() -> Self {
        let (sender, _receiver) = mpsc::unbounded_channel();
        
        Self {
            event_sender: Some(sender),
            enabled: true,
        }
    }
    
    /// Create disabled monitor (for testing or when monitoring is off)
    pub fn disabled() -> Self {
        Self {
            event_sender: None,
            enabled: false,
        }
    }
    
    /// Record a performance event
    #[instrument(skip(self, metadata))]
    pub fn record_event(
        &self,
        component: &str,
        operation: &str,
        duration: Duration,
        success: bool,
        metadata: serde_json::Value,
    ) {
        if !self.enabled || self.event_sender.is_none() {
            return;
        }
        
        let event = PerformanceEvent {
            timestamp: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs(),
            event_type: "rust_operation".to_string(),
            component: component.to_string(),
            operation: operation.to_string(),
            duration_ms: duration.as_millis() as u64,
            success,
            metadata,
        };
        
        if let Some(sender) = &self.event_sender {
            if let Err(_) = sender.send(event) {
                warn!("Failed to send performance event - channel closed");
            }
        }
        
        debug!(
            "Performance event: {} {} {}ms success={}",
            component, operation, duration.as_millis(), success
        );
    }
    
    /// Create a performance tracker for an operation
    pub fn start_operation(&self, component: &str, operation: &str) -> OperationTracker {
        OperationTracker::new(self, component, operation)
    }
}

impl Default for RustPerformanceMonitor {
    fn default() -> Self {
        Self::new()
    }
}

/// RAII performance tracker for operations
pub struct OperationTracker<'a> {
    monitor: &'a RustPerformanceMonitor,
    component: String,
    operation: String,
    start_time: Instant,
    metadata: serde_json::Value,
    completed: bool,
}

impl<'a> OperationTracker<'a> {
    fn new(monitor: &'a RustPerformanceMonitor, component: &str, operation: &str) -> Self {
        Self {
            monitor,
            component: component.to_string(),
            operation: operation.to_string(),
            start_time: Instant::now(),
            metadata: serde_json::Value::Null,
            completed: false,
        }
    }
    
    /// Add metadata to the operation
    pub fn with_metadata(mut self, metadata: serde_json::Value) -> Self {
        self.metadata = metadata;
        self
    }
    
    /// Complete the operation successfully
    pub fn complete(mut self) {
        self.completed = true;
        let duration = self.start_time.elapsed();
        
        self.monitor.record_event(
            &self.component,
            &self.operation,
            duration,
            true,
            std::mem::take(&mut self.metadata),
        );
    }
    
    /// Complete the operation with an error
    pub fn complete_with_error(mut self, error: &str) {
        self.completed = true;
        let duration = self.start_time.elapsed();
        
        let mut metadata = std::mem::take(&mut self.metadata);
        if let serde_json::Value::Object(ref mut map) = metadata {
            map.insert("error".to_string(), serde_json::Value::String(error.to_string()));
        } else {
            metadata = serde_json::json!({"error": error});
        }
        
        self.monitor.record_event(
            &self.component,
            &self.operation,
            duration,
            false,
            metadata,
        );
    }
}

impl<'a> Drop for OperationTracker<'a> {
    fn drop(&mut self) {
        if !self.completed {
            // Auto-complete as successful if not explicitly completed
            let duration = self.start_time.elapsed();
            
            self.monitor.record_event(
                &self.component,
                &self.operation,
                duration,
                true,
                self.metadata.clone(),
            );
        }
    }
}

/// Monitoring configuration for Rust components
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MonitoringConfig {
    pub enabled: bool,
    pub sample_rate: f32, // 0.0 to 1.0
    pub min_duration_ms: u64, // Only track operations longer than this
    pub component_filters: Vec<String>, // Only track these components
}

impl Default for MonitoringConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            sample_rate: 1.0,
            min_duration_ms: 0,
            component_filters: vec![],
        }
    }
}

/// Global monitoring instance
static mut GLOBAL_MONITOR: Option<Arc<RustPerformanceMonitor>> = None;
static INIT: std::sync::Once = std::sync::Once::new();

/// Initialize global monitoring
pub fn init_monitoring() -> Arc<RustPerformanceMonitor> {
    unsafe {
        INIT.call_once(|| {
            GLOBAL_MONITOR = Some(Arc::new(RustPerformanceMonitor::new()));
            info!("Rust performance monitoring initialized");
        });
        
        GLOBAL_MONITOR.as_ref().unwrap().clone()
    }
}

/// Get global monitoring instance
pub fn get_monitor() -> Option<Arc<RustPerformanceMonitor>> {
    unsafe { GLOBAL_MONITOR.as_ref().cloned() }
}

/// Macro for easy performance tracking
#[macro_export]
macro_rules! track_performance {
    ($component:expr, $operation:expr, $code:block) => {{
        // Keep the monitor alive for as long as the tracker that borrows it.
        let _monitor = $crate::monitoring::get_monitor();
        let _tracker = _monitor
            .as_ref()
            .map(|monitor| monitor.start_operation($component, $operation));
        
        let result = $code;
        
        if let Some(tracker) = _tracker {
            tracker.complete();
        }
        
        result
    }};
    
    ($component:expr, $operation:expr, $metadata:expr, $code:block) => {{
        let _monitor = $crate::monitoring::get_monitor();
        let _tracker = _monitor
            .as_ref()
            .map(|monitor| monitor.start_operation($component, $operation).with_metadata($metadata));
        
        let result = $code;
        
        if let Some(tracker) = _tracker {
            tracker.complete();
        }
        
        result
    }};
}

/// Async version of performance tracking macro
#[macro_export]
macro_rules! track_performance_async {
    ($component:expr, $operation:expr, $code:block) => {{
        // Keep the monitor alive for as long as the tracker that borrows it.
        let _monitor = $crate::monitoring::get_monitor();
        let _tracker = _monitor
            .as_ref()
            .map(|monitor| monitor.start_operation($component, $operation));
        
        let result = (async $code).await;
        
        if let Some(tracker) = _tracker {
            tracker.complete();
        }
        
        result
    }};
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;
    use std::time::Duration;
    
    #[test]
    fn test_performance_monitor() {
        let monitor = RustPerformanceMonitor::new();
        
        let tracker = monitor.start_operation("test", "operation");
        thread::sleep(Duration::from_millis(10));
        tracker.complete();
        
        // Should not panic
    }
    
    #[test]
    fn test_operation_tracker_auto_complete() {
        let monitor = RustPerformanceMonitor::new();
        
        {
            let _tracker = monitor.start_operation("test", "auto_complete");
            thread::sleep(Duration::from_millis(5));
            // Tracker will auto-complete on drop
        }
        
        // Should not panic
    }
    
    #[test]
    fn test_performance_tracking_macro() {
        init_monitoring();
        
        let result = track_performance!("test", "macro_test", {
            thread::sleep(Duration::from_millis(1));
            "success"
        });
        
        assert_eq!(result, "success");
    }
    
    #[tokio::test]
    async fn test_async_performance_tracking() {
        init_monitoring();
        
        let result = track_performance_async!("test", "async_test", {
            tokio::time::sleep(Duration::from_millis(1)).await;
            "async_success"
        });
        
        assert_eq!(result, "async_success");
    }
}
