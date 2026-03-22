import asyncio
from typing import Dict, List, Optional
from dataclasses import dataclass
import logging
from datetime import datetime, timedelta

@dataclass
class WorkerNode:
    id: str
    last_heartbeat: datetime
    current_load: float
    capabilities: List[str]
    status: str

class SwarmOrchestrator:
    def __init__(self):
        self.workers: Dict[str, WorkerNode] = {}
        self.task_queue = asyncio.Queue()
        self.health_check_interval = 30  # seconds
        self.logger = logging.getLogger(__name__)

    async def register_worker(self, worker_id: str, capabilities: List[str]) -> None:
        """Register a new worker node in the swarm"""
        self.workers[worker_id] = WorkerNode(
            id=worker_id,
            last_heartbeat=datetime.now(),
            current_load=0.0,
            capabilities=capabilities,
            status='active'
        )
        self.logger.info(f'Worker {worker_id} registered with capabilities: {capabilities}')

    async def heartbeat(self, worker_id: str, load: float) -> None:
        """Update worker heartbeat and load information"""
        if worker_id in self.workers:
            self.workers[worker_id].last_heartbeat = datetime.now()
            self.workers[worker_id].current_load = load

    async def get_optimal_worker(self, required_capabilities: List[str]) -> Optional[str]:
        """Find the best worker for a given task based on capabilities and load"""
        eligible_workers = [
            w for w in self.workers.values()
            if all(cap in w.capabilities for cap in required_capabilities)
            and w.status == 'active'
            and w.current_load < 0.8  # Load threshold
        ]

        if not eligible_workers:
            return None

        return min(eligible_workers, key=lambda w: w.current_load).id

    async def health_monitor(self) -> None:
        """Monitor worker health and mark inactive nodes"""
        while True:
            now = datetime.now()
            timeout_threshold = now - timedelta(seconds=self.health_check_interval * 2)

            for worker_id, worker in self.workers.items():
                if worker.last_heartbeat < timeout_threshold:
                    worker.status = 'inactive'
                    self.logger.warning(f'Worker {worker_id} marked as inactive')

            await asyncio.sleep(self.health_check_interval)

    async def distribute_task(self, task_id: str, required_capabilities: List[str]) -> Optional[str]:
        """Distribute a task to the optimal worker"""
        worker_id = await self.get_optimal_worker(required_capabilities)
        if not worker_id:
            self.logger.error(f'No eligible worker found for task {task_id}')
            return None

        await self.task_queue.put({
            'task_id': task_id,
            'worker_id': worker_id,
            'timestamp': datetime.now().isoformat()
        })

        self.logger.info(f'Task {task_id} assigned to worker {worker_id}')
        return worker_id

    async def start(self) -> None:
        """Start the orchestrator services"""
        self.logger.info('Starting SwarmOrchestrator')
        health_monitor_task = asyncio.create_task(self.health_monitor())
        try:
            await health_monitor_task
        except asyncio.CancelledError:
            self.logger.info('SwarmOrchestrator shutting down')

    async def shutdown(self) -> None:
        """Gracefully shutdown the orchestrator"""
        for worker_id in self.workers:
            self.workers[worker_id].status = 'inactive'
        self.logger.info('SwarmOrchestrator shutdown complete')
