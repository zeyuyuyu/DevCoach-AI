# Full code...
# Swarm-Forecast-Engine Observability Module
# Production-ready metrics, tracing, and alerting system

"""
Swarm-Forecast-Engine Observability Module

Comprehensive observability system providing:
- Prometheus-compatible metrics collection
- Distributed tracing for agent execution
- Cost tracking for LLM API calls
- Performance analytics and profiling
- Alerting system for anomalies
- Health checks and status reporting
"""

from __future__ import annotations

import asyncio
import functools
import hashlib
import json
import logging
import time
import traceback
import uuid
from collections import defaultdict
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from enum import Enum
from typing import Any, Callable, Dict, List, Optional, TypeVar, Generic
from threading import Lock
import weakref

logger = logging.getLogger(__name__)

T = TypeVar('T')


class MetricType(Enum):
    """Supported metric types."""
    COUNTER = "counter"
    GAUGE = "gauge"
    HISTOGRAM = "histogram"
    SUMMARY = "summary"


class AlertSeverity(Enum):
    """Alert severity levels."""
    INFO = "info"
    WARNING = "warning"
    ERROR = "error"
    CRITICAL = "critical"


class AlertCondition(Enum):
    """Conditions that can trigger alerts."""
    THRESHOLD_EXCEEDED = "threshold_exceeded"
    RATE_OF_CHANGE = "rate_of_change"
    ANOMALY_DETECTED = "anomaly_detected"
    STALE_DATA = "stale_data"
    ERROR_RATE = "error_rate"


@dataclass
class MetricLabel:
    """Labels for metrics."""
    name: str
    value: str
    
    def to_tuple(self) -> tuple:
        return (self.name, self.value)


@dataclass
class MetricPoint:
    """Single metric data point."""
    timestamp: datetime
    value: float
    labels: tuple[tuple[str, str], ...] = field(default_factory=tuple)
    
    def to_dict(self) -> dict:
        return {
            "timestamp": self.timestamp.isoformat(),
            "value": self.value,
            "labels": dict(self.labels)
        }


@dataclass
class AlertRule:
    """Rule for triggering alerts."""
    name: str
    metric_name: str
    condition: AlertCondition
    threshold: float
    severity: AlertSeverity
    window_seconds: int = 60
    evaluation_interval: int = 10
    cooldown_seconds: int = 300
    enabled: bool = True
    description: str = ""
    tags: Dict[str, str] = field(default_factory=dict)


@dataclass
class Alert:
    """Triggered alert instance."""
    id: str
    rule_name: str
    severity: AlertSeverity
    message: str
    metric_value: float
    threshold: float
    timestamp: datetime
    labels: Dict[str, str]
    resolved: bool = False
    resolved_at: Optional[datetime] = None


@dataclass
class TraceSpan:
    """Distributed trace span."""
    trace_id: str
    span_id: str
    parent_span_id: Optional[str]
    operation_name: str
    start_time: datetime
    end_time: Optional[datetime] = None
    duration_ms: Optional[float] = None
    labels: Dict[str, Any] = field(default_factory=dict)
    status: str = "running"  # running, completed, error
    error_message: Optional[str] = None
    service_name: str = "swarm-forecast-engine"
    
    def finish(self, status: str = "completed", error: Optional[str] = None):
        self.end_time = datetime.utcnow()
        self.duration_ms = (self.end_time - self.start_time).total_seconds() * 1000
        self.status = status
        self.error_message = error


class MetricsCollector:
    """
    Central metrics collection engine.
    Supports Prometheus-compatible metrics format.
    """
    
    def __init__(self, flush_interval: int = 10):
        self._counters: Dict[str, Dict[tuple, float]] = defaultdict(lambda: defaultdict(float))
        self._gauges: Dict[str, Dict[tuple, float]] = defaultdict(lambda: defaultdict(float))
        self._histograms: Dict[str, Dict[tuple, List[float]]] = defaultdict(lambda: defaultdict(list))
        self._histogram_buckets: Dict[str, List[float]] = {}
        self._lock = Lock()
        self._flush_interval = flush_interval
        self._last_flush = datetime.utcnow()
        
        # Metric metadata
        self._metric_help: Dict[str, str] = {}
        self._metric_types: Dict[str, MetricType] = {}
        
        # History for rate calculations
        self._history: Dict[str, List[MetricPoint]] = defaultdict(list)
        self._max_history_points = 10000
        
        self._setup_default_histogram_buckets()
    
    def _setup_default_histogram_buckets(self):
        """Setup default histogram bucket boundaries."""
        self._histogram_buckets["default"] = [
            0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0,
            10.0, 30.0, 60.0, 120.0, 300.0, float('inf')
        ]
    
    def describe_metric(self, name: str, help_text: str, metric_type: MetricType):
        """Register metric metadata."""
        self._metric_help[name] = help_text
        self._metric_types[name] = metric_type
    
    def _make_labels_tuple(self, labels: Optional[Dict[str, str]] = None) -> tuple:
        """Convert labels dict to sorted tuple."""
        if not labels:
            return ()
        return tuple(sorted(labels.items()))
    
    def counter(
        self, 
        name: str, 
        value: float = 1.0, 
        labels: Optional[Dict[str, str]] = None
    ) -> None:
        """Increment a counter metric."""
        with self._lock:
            labels_tuple = self._make_labels_tuple(labels)
            self._counters[name][labels_tuple] += value
            self._record_history(name, self._counters[name][labels_tuple], labels_tuple)
    
    def gauge(
        self, 
        name: str, 
        value: float, 
        labels: Optional[Dict[str, str]] = None
    ) -> None:
        """Set a gauge metric value."""
        with self._lock:
            labels_tuple = self._make_labels_tuple(labels)
            self._gauges[name][labels_tuple] = value
            self._record_history(name, value, labels_tuple)
    
    def histogram(
        self, 
        name: str, 
        value: float, 
        labels: Optional[Dict[str, str]] = None,
        buckets: Optional[List[float]] = None
    ) -> None:
        """Observe a value for histogram metric."""
        with self._lock:
            labels_tuple = self._make_labels_tuple(labels)
            self._histograms[name][labels_tuple].append(value)
            self._record_history(name, value, labels_tuple)
            
            if buckets:
                self._histogram_buckets[name] = buckets
    
    def _record_history(self, name: str, value: float, labels_tuple: tuple):
        """Record metric point in history for rate calculations."""
        point = MetricPoint(
            timestamp=datetime.utcnow(),
            value=value,
            labels=labels_tuple
        )
        self._history[name].append(point)
        
        # Trim history if needed
        if len(self._history[name]) > self._max_history_points:
            self._history[name] = self._history[name][-self._max_history_points:]
    
    def get_counter(self, name: str, labels: Optional[Dict[str, str]] = None) -> float:
        """Get current counter value."""
        with self._lock:
            labels_tuple = self._make_labels_tuple(labels)
            return self._counters[name].get(labels_tuple, 0.0)
    
    def get_gauge(self, name: str, labels: Optional[Dict[str, str]] = None) -> float:
        """Get current gauge value."""
        with self._lock:
            labels_tuple = self._make_labels_tuple(labels)
            return self._gauges[name].get(labels_tuple, 0.0)
    
    def get_histogram_stats(
        self, 
        name: str, 
        labels: Optional[Dict[str, str]] = None
    ) -> Dict[str, float]:
        """Get histogram statistics."""
        with self._lock:
            labels_tuple = self._make_labels_tuple(labels)
            values = self._histograms[name].get(labels_tuple, [])
            
            if not values:
                return {"count": 0, "sum": 0, "avg": 0, "min": 0, "max": 0, "p50": 0, "p95": 0, "p99": 0}
            
            sorted_values = sorted(values)
            n = len(sorted_values)
            
            return {
                "count": n,
                "sum": sum(sorted_values),
                "avg": sum(sorted_values) / n,
                "min": sorted_values[0],
                "max": sorted_values[-1],
                "p50": sorted_values[int(n * 0.5)],
                "p95": sorted_values[int(n * 0.95)] if n > 1 else sorted_values[0],
                "p99": sorted_values[int(n * 0.99)] if n > 1 else sorted_values[0],
            }
    
    def get_rate(
        self, 
        name: str, 
        window_seconds: int = 60, 
        labels: Optional[Dict[str, str]] = None
    ) -> float:
        """Calculate rate of change over window."""
        with self._lock:
            labels_tuple = self._make_labels_tuple(labels)
            history = self._history.get(name, [])
            
            if not history:
                return 0.0
            
            cutoff = datetime.utcnow() - timedelta(seconds=window_seconds)
            recent = [p for p in history if p.timestamp >= cutoff]
            
            if len(recent) < 2:
                return 0.0
            
            time_span = (recent[-1].timestamp - recent[0].timestamp).total_seconds()
            if time_span == 0:
                return 0.0
            
            value_diff = recent[-1].value - recent[0].value
            return value_diff / time_span
    
    def get_prometheus_format(self) -> str:
        """Export metrics in Prometheus text format."""
        lines = []
        
        with self._lock:
            # Export counters
            for name, values in self._counters.items():
                help_text = self._metric_help.get(name, f"Counter {name}")
                lines.append(f"# HELP {name} {help_text}")
                lines.append(f"# TYPE {name} counter")
                for labels_tuple, value in values.items():
                    labels_str = "" if not labels_tuple else f"{{{','.join(f'{k}=\"{v}\"' for k, v in labels_tuple)}}}"
                    lines.append(f"{name}{labels_str} {value}")
            
            # Export gauges
            for name, values in self._gauges.items():
                help_text = self._metric_help.get(name, f"Gauge {name}")
                lines.append(f"# HELP {name} {help_text}")
                lines.append(f"# TYPE {name} gauge")
                for labels_tuple, value in values.items():
                    labels_str = "" if not labels_tuple else f"{{{','.join(f'{k}=\"{v}\"' for k, v in labels_tuple)}}}"
                    lines.append(f"{name}{labels_str} {value}")
            
            # Export histograms
            for name, values in self._histograms.items():
                help_text = self._metric_help.get(name, f"Histogram {name}")
                lines.append(f"# HELP {name} {help_text}")
                lines.append(f"# TYPE {name} histogram")
                
                buckets = self._histogram_buckets.get(name, self._histogram_buckets["default"])
                
                for labels_tuple, obs_values in values.items():
                    labels_str = "" if not labels_tuple else f"{{{','.join(f'{k}=\"{v}\"' for k, v in labels_tuple)}}}"
                    
                    sorted_obs = sorted(obs_values)
                    n = len(sorted_obs)
                    
                    cumulative = 0
                    for bucket in buckets:
                        if bucket == float('inf'):
                            cumulative = n
                        else:
                            cumulative = sum(1 for v in sorted_obs if v <= bucket)
                        lines.append(f"{name}_bucket{{le=\"{bucket}\"{labels_str[1:] if labels_str else ''}}} {cumulative}")
                    
                    lines.append(f"{name}_sum{labels_str} {sum(sorted_obs)}")
                    lines.append(f"{name}_count{labels_str} {n}")
        
        return "\n".join(lines)
    
    def get_all_metrics(self) -> Dict[str, Any]:
        """Get all metrics as structured dict."""
        with self._lock:
            return {
                "timestamp": datetime.utcnow().isoformat(),
                "counters": {name: dict(values) for name, values in self._counters.items()},
                "gauges": {name: dict(values) for name, values in self._gauges.items()},
                "histograms": {
                    name: {
                        labels: list(values) 
                        for labels, values in label_groups.items()
                    }
                    for name, label_groups in self._histograms.items()
                }
            }
    
    def reset(self, name: Optional[str] = None):
        """Reset metrics."""
        with self._lock:
            if name:
                self._counters.pop(name, None)
                self._gauges.pop(name, None)
                self._histograms.pop(name, None)
                self._history.pop(name, None)
            else:
                self._counters.clear()
                self._gauges.clear()
                self._histograms.clear()
                self._history.clear()


class TracingManager:
    """
    Distributed tracing manager for tracking request flows.
    """
    
    def __init__(self, max_spans: int = 10000):
        self._spans: Dict[str, TraceSpan] = {}
        self._trace_trees: Dict[str, List[TraceSpan]] = defaultdict(list)
        self._lock = Lock()
        self._max_spans = max_spans
        self._sampling_rate = 1.0  # 100% sampling by default
    
    def set_sampling_rate(self, rate: float):
        """Set trace sampling rate (0.0 to 1.0)."""
        self._sampling_rate = max(0.0, min(1.0, rate))
    
    def _generate_id(self) -> str:
        """Generate unique ID."""
        return uuid.uuid4().hex
    
    def start_trace(self, operation_name: str, service_name: str = "swarm-forecast-engine") -> TraceSpan:
        """Start a new trace."""
        trace_id = self._generate_id()
        span = TraceSpan(
            trace_id=trace_id,
            span_id=self._generate_id(),
            parent_span_id=None,
            operation_name=operation_name,
            start_time=datetime.utcnow(),
            service_name=service_name
        )
        
        with self._lock:
            self._spans[span.span_id] = span
            self._trace_trees[trace_id].append(span)
            self._trim_spans()
        
        return span
    
    def start_span(
        self, 
        trace_id: str, 
        operation_name: str,
        parent_span_id: Optional[str] = None,
        service_name: str = "swarm-forecast-engine"
    ) -> TraceSpan:
        """Start a child span in existing trace."""
        span = TraceSpan(
            trace_id=trace_id,
            span_id=self._generate_id(),
            parent_span_id=parent_span_id,
            operation_name=operation_name,
            start_time=datetime.utcnow(),
            service_name=service_name
        )
        
        with self._lock:
            self._spans[span.span_id] = span
            self._trace_trees[trace_id].append(span)
            self._trim_spans()
        
        return span
    
    def finish_span(
        self, 
        span: TraceSpan, 
        status: str = "completed", 
        error: Optional[str] = None
    ):
        """Finish a span."""
        span.finish(status=status, error=error)
        
        with self._lock:
            if span.span_id in self._spans:
                self._spans[span.span_id] = span
    
    def _trim_spans(self):
        """Trim spans if exceeding max."""
        if len(self._spans) > self._max_spans:
            # Remove oldest completed spans
            completed = [s for s in self._spans.values() if s.status != "running"]
            completed.sort(key=lambda s: s.start_time)
            
            remove_count = len(self._spans) - self._max_spans
            for span in completed[:remove_count]:
                self._spans.pop(span.span_id, None)
    
    def get_trace(self, trace_id: str) -> List[TraceSpan]:
        """Get all spans for a trace."""
        with self._lock:
            return sorted(self._trace_trees.get(trace_id, []), key=lambda s: s.start_time)
    
    def get_span(self, span_id: str) -> Optional[TraceSpan]:
        """Get a specific span."""
        with self._lock:
            return self._spans.get(span_id)
    
    def get_trace_tree(self, trace_id: str) -> Dict[str, Any]:
        """Get trace as hierarchical tree structure."""
        spans = self.get_trace(trace_id)
        
        if not spans:
            return {}
        
        # Build tree
        span_dict = {s.span_id: s for s in spans}
        root_spans = [s for s in spans if s.parent_span_id is None]
        
        def build_tree(span: TraceSpan) -> Dict[str, Any]:
            children = [s for s in spans if s.parent_span_id == span.span_id]
            return {
                "span_id": span.span_id,
                "operation_name": span.operation_name,
                "start_time": span.start_time.isoformat(),
                "duration_ms": span.duration_ms,
                "status": span.status,
                "error_message": span.error_message,
                "labels": span.labels,
                "children": [build_tree(c) for c in children]
            }
        
        return {
            "trace_id": trace_id,
            "spans": [build_tree(r) for r in root_spans],
            "total_spans": len(spans)
        }
    
    def export_traces(self, format: str = "json") -> str:
        """Export all traces."""
        with self._lock:
            traces = {}
            for trace_id, spans in self._trace_trees.items():
                traces[trace_id] = [s.__dict__ for s in spans]
        
        if format == "json":
            # Convert datetime objects to strings
            for trace_id in traces:
                for span in traces[trace_id]:
                    if isinstance(span.get("start_time"), datetime):
                        span["start_time"] = span["start_time"].isoformat()
                    if isinstance(span.get("end_time"), datetime):
                        span["end_time"] = span["end_time"].isoformat()
            return json.dumps(traces, indent=2)
        return str(traces)


class CostTracker:
    """
    Track and estimate costs for LLM API calls.
    """
    
    # Default pricing (can be updated)
    DEFAULT_PRICING = {
        "gpt-4": {
            "input": 0.03,  # per 1K tokens
            "output": 0.06,  # per 1K tokens
            "currency": "USD"
        },
        "gpt-3.5-turbo": {
            "input": 0.0015,
            "output": 0.002,
            "currency": "USD"
        },
        "claude-3": {
            "input": 0.015,
            "output": 0.075,
            "currency": "USD"
        },
        "default": {
            "input": 0.01,
            "output": 0.03,
            "currency": "USD"
        }
    }
    
    def __init__(self):
        self._costs: Dict[str, float] = defaultdict(float)
        self._token_usage: Dict[str, Dict[str, int]] = defaultdict(lambda: defaultdict(int))
        self._lock = Lock()
        self._pricing = self.DEFAULT_PRICING.copy()
        self._currency = "USD"
    
    def update_pricing(self, model: str, input_price: float, output_price: float):
        """Update pricing for a model."""
        with self._lock:
            self._pricing[model] = {
                "input": input_price,
                "output": output_price,
                "currency": self._currency
            }
    
    def record_usage(
        self, 
        model: str, 
        input_tokens: int, 
        output_tokens: int,
        labels: Optional[Dict[str, str]] = None
    ):
        """Record token usage and calculate cost."""
        with self._lock:
            pricing = self._pricing.get(model, self._pricing["default"])
            
            input_cost = (input_tokens / 1000) * pricing["input"]
            output_cost = (output_tokens / 1000) * pricing["output"]
            total_cost = input_cost + output_cost
            
            key = model if not labels else f"{model}:{hashlib.md5(str(labels).encode()).hexdigest()[:8]}"
            self._costs[key] += total_cost
            
            self._token_usage[key]["input_tokens"] += input_tokens
            self._token_usage[key]["output_tokens"] += output_tokens
            self._token_usage[key]["total_tokens"] += input_tokens + output_tokens
            self._token_usage[key]["requests"] += 1
    
    def estimate_cost(
        self, 
        model: str, 
        input_tokens: int, 
        output_tokens: int
    ) -> float:
        """Estimate cost for given token counts."""
        with self._lock:
            pricing = self._pricing.get(model, self._pricing["default"])
            input_cost = (input_tokens / 1000) * pricing["input"]
            output_cost = (output_tokens / 1000) * pricing["output"]
            return input_cost + output_cost
    
    def get_total_cost(self, model: Optional[str] = None) -> float:
        """Get total cost, optionally for specific model."""
        with self._lock:
            if model:
                return self._costs.get(model, 0.0)
            return sum(self._costs.values())
    
    def get_usage_stats(self, model: Optional[str] = None) -> Dict[str, Any]:
        """Get detailed usage statistics."""
        with self._lock:
            if model:
                return {
                    "model": model,
                    "total_cost": self._costs.get(model, 0.0),
                    "currency": self._pricing.get(model, {}).get("currency", "USD"),
                    **dict(self._token_usage.get(model, {}))
                }
            
            return {
                "total_cost": sum(self._costs.values()),
                "currency": self._currency,
                "by_model": {
                    model: {
                        "cost": cost,
                        **dict(usage)
                    }
                    for model, cost in self._costs.items()
                    for usage in [self._token_usage[model]]
                }
            }
    
    def reset(self):
        """Reset all cost tracking."""
        with self._lock:
            self._costs.clear()
            self._token_usage.clear()


class AlertManager:
    """
    Alert management system for monitoring metrics.
    """
    
    def __init__(self, metrics_collector: MetricsCollector):
        self._rules: Dict[str, AlertRule] = {}
        self._alerts: Dict[str, Alert] = {}
        self._alert_history: List[Alert] = []
        self._max_history = 1000
        self._lock = Lock()
        self._metrics = metrics_collector
        self._handlers: List[Callable[[Alert], None]] = []
    
    def add_rule(self, rule: AlertRule):
        """Add an alert rule."""
        with self._lock:
            self._rules[rule.name] = rule
    
    def remove_rule(self, name: str):
        """Remove an alert rule."""
        with self._lock:
            self._rules.pop(name, None)
    
    def add_handler(self, handler: Callable[[Alert], None]):
        """Add alert notification handler."""
        self._handlers.append(handler)
    
    def _notify_handlers(self, alert: Alert):
        """Notify all handlers of new alert."""
        for handler in self._handlers:
            try:
                handler(alert)
            except Exception as e:
                logger.error(f"Alert handler error: {e}")
    
    def evaluate_rules(self) -> List[Alert]:
        """Evaluate all enabled rules and generate alerts."""
        new_alerts = []
        
        with self._lock:
            for name, rule in self._rules.items():
                if not rule.enabled:
                    continue
                
                # Check if alert is in cooldown
                recent_alert = any(
                    a.rule_name == name and not a.resolved
                    for a in list(self._alerts.values())[-10:]
                )
                if recent_alert:
                    continue
                
                # Get metric value based on type
                if rule.condition == AlertCondition.THRESHOLD_EXCEEDED:
                    value = self._metrics.get_gauge(rule.metric_name)
                    triggered = value >= rule.threshold
                elif rule.condition == AlertCondition.RATE_OF_CHANGE:
                    value = self._metrics.get_rate(rule.metric_name, rule.window_seconds)
                    triggered = value >= rule.threshold
                elif rule.condition == AlertCondition.ERROR_RATE:
                    error_rate = self._metrics.get_counter(
                        f"{rule.metric_name}_errors",
                        None
                    ) / max(1, self._metrics.get_counter(rule.metric_name, None))
                    value = error_rate * 100
                    triggered = value >= rule.threshold
                else:
                    value = self._metrics.get_gauge(rule.metric_name)
                    triggered = value >= rule.threshold
                
                if triggered:
                    alert = Alert(
                        id=self._generate_alert_id(),
                        rule_name=name,
                        severity=rule.severity,
                        message=f"{rule.description or name}: {value:.2f} exceeds threshold {rule.threshold}",
                        metric_value=value,
                        threshold=rule.threshold,
                        timestamp=datetime.utcnow(),
                        labels=rule.tags
                    )
                    
                    self._alerts[alert.id] = alert
                    self._alert_history.append(alert)
                    self._trim_history()
                    new_alerts.append(alert)
                    self._notify_handlers(alert)
        
        return new_alerts
    
    def _generate_alert_id(self) -> str:
        return f"alert_{uuid.uuid4().hex[:12]}"
    
    def _trim_history(self):
        if len(self._alert_history) > self._max_history:
            self._alert_history = self._alert_history[-self._max_history:]
    
    def resolve_alert(self, alert_id: str):
        """Mark alert as resolved."""
        with self._lock:
            if alert_id in self._alerts:
                self._alerts[alert_id].resolved = True
                self._alerts[alert_id].resolved_at = datetime.utcnow()
    
    def get_active_alerts(self) -> List[Alert]:
        """Get all unresolved alerts."""
        with self._lock:
            return [a for a in self._alerts.values() if not a.resolved]
    
    def get_alert_history(
        self, 
        limit: int = 100,
        severity: Optional[AlertSeverity] = None
    ) -> List[Alert]:
        """Get alert history."""
        with self._lock:
            history = self._alert_history[-limit:]
            if severity:
                history = [a for a in history if a.severity == severity]
            return history


class PerformanceProfiler:
    """
    Performance profiling utilities for agent operations.
    """
    
    def __init__(self, metrics: MetricsCollector):
        self._metrics = metrics
        self._profiles: Dict[str, List[float]] = defaultdict(list)
        self._max_samples = 1000
    
    @contextmanager
    def profile(self, operation_name: str, labels: Optional[Dict[str, str]] = None):
        """Context manager for profiling an operation."""
        start_time = time.perf_counter()
        error = None
        
        try:
            yield
        except Exception as e:
            error = e
            raise
        finally:
            duration = (time.perf_counter() - start_time) * 1000  # ms
            
            self._metrics.histogram(
                f"profile_{operation_name}",
                duration,
                labels=labels
            )
            
            self._profiles[operation_name].append(duration)
            if len(self._profiles[operation_name]) > self._max_samples:
                self._profiles[operation_name] = self._profiles[operation_name][-self._max_samples:]
            
            if error:
                self._metrics.counter(
                    f"profile_{operation_name}_errors",
                    labels=labels
                )
    
    async def aprofile(
        self, 
        operation_name: str, 
        labels: Optional[Dict[str, str]] = None
    ):
        """Async context manager for profiling."""
        return self.profile(operation_name, labels)
    
    def get_stats(self, operation_name: str) -> Dict[str, float]:
        """Get statistics for an operation."""
        samples = self._profiles.get(operation_name, [])
        
        if not samples:
            return {"count": 0}
        
        sorted_samples = sorted(samples)
        n = len(sorted_samples)
        
        return {
            "count": n,
            "min_ms": sorted_samples[0],
            "max_ms": sorted_samples[-1],
            "avg_ms": sum(sorted_samples) / n,
            "p50_ms": sorted_samples[int(n * 0.5)],
            "p95_ms": sorted_samples[int(n * 0.95)] if n > 1 else sorted_samples[0],
            "p99_ms": sorted_samples[int(n * 0.99)] if n > 1 else sorted_samples[0],
        }


class HealthCheck:
    """
    Health check system for swarm components.
    """
    
    def __init__(self, name: str):
        self.name = name
        self._checks: Dict[str, Callable[[], Dict[str, Any]]] = {}
        self._last_results: Dict[str, Dict[str, Any]] = {}
    
    def register_check(self, check_name: str, check_func: Callable[[], Dict[str, Any]]):
        """Register a health check function."""
        self._checks[check_name] = check_func
    
    def run_checks(self) -> Dict[str, Any]:
        """Run all health checks."""
        results = {
            "component": self.name,
            "timestamp": datetime.utcnow().isoformat(),
            "healthy": True,
            "checks": {}
        }
        
        for check_name, check_func in self._checks.items():
            try:
                result = check_func()
                self._last_results[check_name] = result
                
                status = result.get("status", "unknown")
                results["checks"][check_name] = {
                    "status": status,
                    **result
                }
                
                if status not in ("healthy", "ok"):
                    results["healthy"] = False
                    
            except Exception as e:
                results["checks"][check_name] = {
                    "status": "error",
                    "message": str(e)
                }
                results["healthy"] = False
        
        return results
    
    def is_healthy(self) -> bool:
        """Quick health check."""
        return self.run_checks()["healthy"]


class ObservabilityManager:
    """
    Main observability orchestrator combining all components.
    """
    
    def __init__(self):
        self.metrics = MetricsCollector()
        self.tracing = TracingManager()
        self.cost_tracker = CostTracker()
        self.alert_manager = AlertManager(self.metrics)
        self.profiler = PerformanceProfiler(self.metrics)
        
        self._health_checks: Dict[str, HealthCheck] = {}
        self._setup_default_metrics()
        self._setup_default_alerts()
        self._running = False
        self._evaluation_task: Optional[asyncio.Task] = None
    
    def _setup_default_metrics(self):
        """Register default metrics."""
        self.metrics.describe_metric(
            "swarm_agent_invocations_total",
            "Total number of agent invocations",
            MetricType.COUNTER
        )
        
        self.metrics.describe_metric(
            "swarm_agent_duration_seconds",
            "Agent execution duration in seconds",
            MetricType.HISTOGRAM
        )
        
        self.metrics.describe_metric(
            "swarm_llm_calls_total",
            "Total LLM API calls",
            MetricType.COUNTER
        )
        
        self.metrics.describe_metric(
            "swarm_llm_duration_seconds",
            "LLM API call duration in seconds",
            MetricType.HISTOGRAM
        )
        
        self.metrics.describe_metric(
            "swarm_tasks_pending",
            "Number of pending tasks",
            MetricType.GAUGE
        )
        
        self.metrics.describe_metric(
            "swarm_tasks_completed_total",
            "Total completed tasks",
            MetricType.COUNTER
        )
        
        self.metrics.describe_metric(
            "swarm_tasks_failed_total",
            "Total failed tasks",
            MetricType.COUNTER
        )
        
        self.metrics.describe_metric(
            "swarm_active_agents",
            "Number of active agents",
            MetricType.GAUGE
        )
        
        self.metrics.describe_metric(
            "swarm_cost_total",
            "Total LLM costs in USD",
            MetricType.COUNTER
        )
    
    def _setup_default_alerts(self):
        """Setup default alert rules."""
        # High error rate alert
        self.alert_manager.add_rule(AlertRule(
            name="high_error_rate",
            metric_name="swarm_tasks_failed_total",
            condition=AlertCondition.ERROR_RATE,
            threshold=10.0,  # 10% error rate
            severity=AlertSeverity.ERROR,
            description="Task error rate exceeds 10%",
            tags={"alert_type": "error_rate"}
        ))
        
        # High LLM latency alert
        self.alert_manager.add_rule(AlertRule(
            name="high_llm_latency",
            metric_name="swarm_llm_duration_seconds",
            condition=AlertCondition.THRESHOLD_EXCEEDED,
            threshold=30.0,  # 30 seconds
            severity=AlertSeverity.WARNING,
            description="LLM response time exceeds 30 seconds",
            tags={"alert_type": "latency"}
        ))
        
        # Cost threshold alert
        self.alert_manager.add_rule(AlertRule(
            name="cost_threshold",
            metric_name="swarm_cost_total",
            condition=AlertCondition.THRESHOLD_EXCEEDED,
            threshold=100.0,  # $100
            severity=AlertSeverity.WARNING,
            window_seconds=3600,
            description="Cost threshold exceeded",
            tags={"alert_type": "cost"}
        ))
    
    def register_health_check(self, name: str, health_check: HealthCheck):
        """Register a component health check."""
        self._health_checks[name] = health_check
    
    def get_health_status(self) -> Dict[str, Any]:
        """Get overall health status."""
        overall_healthy = True
        component_status = {}
        
        for name, health_check in self._health_checks.items():
            result = health_check.run_checks()
            component_status[name] = result
            if not result["healthy"]:
                overall_healthy = False
        
        return {
            "status": "healthy" if overall_healthy else "unhealthy",
            "timestamp": datetime.utcnow().isoformat(),
            "components": component_status,
            "active_alerts": len(self.alert_manager.get_active_alerts()),
        }
    
    @asynccontextmanager
    async def track_agent_execution(
        self, 
        agent_id: str, 
        operation: str,
        metadata: Optional[Dict[str, Any]] = None
    ):
        """Track agent execution with metrics and tracing."""
        trace = self.tracing.start_trace(f"agent_{operation}")
        
        labels = {
            "agent_id": agent_id,
            "operation": operation
        }
        if metadata:
            labels.update({k: str(v) for k, v in metadata.items()})
        
        start_time = time.perf_counter()
        error = None
        
        try:
            self.metrics.counter(
                "swarm_agent_invocations_total",
                labels=labels
            )
            self.metrics.gauge(
                "swarm_active_agents",
                1,
                labels={"agent_id": agent_id}
            )
            
            yield trace
            
        except Exception as e:
            error = e
            self.metrics.counter(
                "swarm_tasks_failed_total",
                labels=labels
            )
            raise
        
        finally:
            duration = time.perf_counter() - start_time
            
            self.metrics.histogram(
                "swarm_agent_duration_seconds",
                duration,
                labels=labels
            )
            
            self.metrics.gauge(
                "swarm_active_agents",
                0,
                labels={"agent_id": agent_id}
            )
            
            self.tracing.finish_span(
                trace,
                status="error" if error else "completed",
                error=str(error) if error else None
            )
    
    @asynccontextmanager
    async def track_llm_call(
        self, 
        model: str,
        input_tokens: int,
        metadata: Optional[Dict[str, Any]] = None
    ):
        """Track LLM API calls with cost and performance metrics."""
        labels = {
            "model": model
        }
        if metadata:
            labels.update({k: str(v) for k, v in metadata.items()})
        
        start_time = time.perf_counter()
        output_tokens = 0
        error = None
        
        try:
            self.metrics.counter(
                "swarm_llm_calls_total",
                labels=labels
            )
            
            yield
            
        except Exception as e:
            error = e
            raise
        
        finally:
            duration = time.perf_counter() - start_time
            output_tokens = metadata.get("output_tokens", 0) if metadata else 0
            
            self.metrics.histogram(
                "swarm_llm_duration_seconds",
                duration,
                labels=labels
            )
            
            # Track cost
            cost = self.cost_tracker.estimate_cost(model, input_tokens, output_tokens)
            self.metrics.counter(
                "swarm_cost_total",
                cost,
                labels={"model": model}
            )
            
            # Record usage
            self.cost_tracker.record_usage(
                model,
                input_tokens,
                output_tokens,
                labels=metadata
            )
            
            if error:
                self.metrics.counter(
                    "swarm_llm_errors_total",
                    labels=labels
                )
    
    async def start_alert_evaluation(self, interval: int = 10):
        """Start periodic alert evaluation."""
        self._running = True
        
        async def evaluate_loop():
            while self._running:
                try:
                    self.alert_manager.evaluate_rules()
                except Exception as e:
                    logger.error(f"Alert evaluation error: {e}")
                await asyncio.sleep(interval)
        
        self._evaluation_task = asyncio.create_task(evaluate_loop())
    
    async def stop_alert_evaluation(self):
        """Stop alert evaluation."""
        self._running = False
        if self._evaluation_task:
            self._evaluation_task.cancel()
            try:
                await self._evaluation_task
            except asyncio.CancelledError:
                pass
    
    def get_full_report(self) -> Dict[str, Any]:
        """Generate comprehensive observability report."""
        return {
            "timestamp": datetime.utcnow().isoformat(),
            "metrics": self.metrics.get_all_metrics(),
            "cost_summary": self.cost_tracker.get_usage_stats(),
            "health": self.get_health_status(),
            "active_alerts": [
                {
                    "id": a.id,
                    "rule": a.rule_name,
                    "severity": a.severity.value,
                    "message": a.message,
                    "timestamp": a.timestamp.isoformat()
                }
                for a in self.alert_manager.get_active_alerts()
            ],
            "prometheus_export": self.metrics.get_prometheus_format()
        }


# Decorator utilities
def traced(
    observability: ObservabilityManager,
    operation_name: str,
    service_name: str = "swarm-forecast-engine"
):
    """Decorator to add tracing to functions."""
    def decorator(func: Callable[..., T]) -> Callable[..., T]:
        @functools.wraps(func)
        async def async_wrapper(*args, **kwargs):
            span = observability.tracing.start_span(
                trace_id=uuid.uuid4().hex,
                operation_name=operation_name,
                service_name=service_name
            )
            try:
                result = await func(*args, **kwargs)
                observability.tracing.finish_span(span, status="completed")
                return result
            except Exception as e:
                observability.tracing.finish_span(span, status="error", error=str(e))
                raise
        
        @functools.wraps(func)
        def sync_wrapper(*args, **kwargs):
            span = observability.tracing.start_span(
                trace_id=uuid.uuid4().hex,
                operation_name=operation_name,
                service_name=service_name
            )
            try:
                result = func(*args, **kwargs)
                observability.tracing.finish_span(span, status="completed")
                return result
            except Exception as e:
                observability.tracing.finish_span(span, status="error", error=str(e))
                raise
        
        if asyncio.iscoroutinefunction(func):
            return async_wrapper
        return sync_wrapper
    return decorator


def monitored(
    observability: ObservabilityManager,
    metric_name: str,
    metric_type: MetricType = MetricType.COUNTER
):
    """Decorator to add metrics to functions."""
    def decorator(func: Callable[..., T]) -> Callable[..., T]:
        @functools.wraps(func)
        async def async_wrapper(*args, **kwargs):
            start_time = time.perf_counter()
            error = None
            try:
                result = await func(*args, **kwargs)
                return result
            except Exception as e:
                error = e
                raise
            finally:
                duration = time.perf_counter() - start_time
                if metric_type == MetricType.COUNTER:
                    observability.metrics.counter(metric_name, 1.0)
                elif metric_type == MetricType.HISTOGRAM:
                    observability.metrics.histogram(metric_name, duration)
                elif metric_type == MetricType.GAUGE:
                    observability.metrics.gauge(metric_name, duration)
                
                if error:
                    observability.metrics.counter(f"{metric_name}_errors", 1.0)
        
        @functools.wraps(func)
        def sync_wrapper(*args, **kwargs):
            start_time = time.perf_counter()
            error = None
            try:
                result = func(*args, **kwargs)
                return result
            except Exception as e:
                error = e
                raise
            finally:
                duration = time.perf_counter() - start_time
                if metric_type == MetricType.COUNTER:
                    observability.metrics.counter(metric_name, 1.0)
                elif metric_type == MetricType.HISTOGRAM:
                    observability.metrics.histogram(metric_name, duration)
                elif metric_type == MetricType.GAUGE:
                    observability.metrics.gauge(metric_name, duration)
                
                if error:
                    observability.metrics.counter(f"{metric_name}_errors", 1.0)
        
        if asyncio.iscoroutinefunction(func):
            return async_wrapper
        return sync_wrapper
    return decorator


# Global observability instance
_default_observability: Optional[ObservabilityManager] = None


def get_observability() -> ObservabilityManager:
    """Get or create global observability manager."""
    global _default_observability
    if _default_observability is None:
        _default_observability = ObservabilityManager()
    return _default_observability


def init_observability() -> ObservabilityManager:
    """Initialize global observability manager."""
    global _default_observability
    _default_observability = ObservabilityManager()
    return _default_observability
