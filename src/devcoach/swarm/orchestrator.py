"""
Decentralized Swarm Orchestrator with Governance Protocols

Implements a Byzantine-fault-tolerant multi-agent coordination system
for DevCoach-AI, featuring reputation-weighted consensus, dynamic task
routing, and decentralized governance for architectural decisions.
"""

import asyncio
import hashlib
import json
import logging
import time
from abc import ABC, abstractmethod
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from enum import Enum, auto
from typing import (
    Any,
    Callable,
    Coroutine,
    Dict,
    Generic,
    List,
    Optional,
    Set,
    TypeVar,
    Union,
)
from uuid import UUID, uuid4

import aiohttp
from pydantic import BaseModel, Field, validator

T = TypeVar('T')

# Configure structured logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("devcoach.swarm")


class AgentStatus(Enum):
    ACTIVE = auto()
    BUSY = auto()
    UNREACHABLE = auto()
    BYZANTINE = auto()  # Suspicious behavior detected


class ConsensusType(Enum):
    CODE_REVIEW = "code_review"
    ARCHITECTURE_DECISION = "architecture_decision"
    AGENT_SLASHING = "agent_slashing"
    PARAMETER_UPDATE = "parameter_update"


class VoteType(Enum):
    YES = 1
    NO = 0
    ABSTAIN = -1


@dataclass(frozen=True)
class AgentCapabilities:
    """Immutable capability descriptor for agent specialization."""
    languages: frozenset[str] = field(default_factory=frozenset)
    expertise: frozenset[str] = field(default_factory=frozenset)
    max_concurrent_tasks: int = 3
    latency_ms: float = 0.0
    
    def can_handle(self, requirements: 'TaskRequirements') -> bool:
        return (
            requirements.languages.issubset(self.languages) and
            requirements.expertise.issubset(self.expertise)
        )


@dataclass
class TaskRequirements:
    """Requirements specification for task routing."""
    languages: Set[str] = field(default_factory=set)
    expertise: Set[str] = field(default_factory=set)
    min_reputation: float = 0.0
    consensus_required: bool = False
    quorum_size: int = 3
    timeout_seconds: float = 30.0


class AgentReputation(BaseModel):
    """Reputation score with historical tracking."""
    agent_id: str
    score: float = Field(default=1.0, ge=0.0, le=5.0)
    total_tasks: int = 0
    successful_tasks: int = 0
    consensus_participations: int = 0
    last_updated: datetime = Field(default_factory=datetime.utcnow)
    
    def update_score(self, success: bool, consensus_delta: float = 0.0):
        """Update reputation using exponential moving average."""
        self.total_tasks += 1
        if success:
            self.successful_tasks += 1
        
        success_rate = self.successful_tasks / self.total_tasks
        consensus_bonus = min(consensus_delta * 0.1, 0.5)
        
        # EMA with 0.7 weight to historical score
        new_score = (0.7 * self.score) + (0.3 * (success_rate * 5 + consensus_bonus))
        self.score = min(max(new_score, 0.0), 5.0)
        self.last_updated = datetime.utcnow()


class ConsensusProposal(BaseModel):
    """Proposal for decentralized governance voting."""
    id: str = Field(default_factory=lambda: str(uuid4()))
    proposal_type: ConsensusType
    proposer_id: str
    payload: Dict[str, Any]
    timestamp: datetime = Field(default_factory=datetime.utcnow)
    quorum: int = Field(default=3, ge=2)
    deadline: datetime = Field(
        default_factory=lambda: datetime.utcnow() + timedelta(hours=24)
    )
    
    def is_expired(self) -> bool:
        return datetime.utcnow() > self.deadline


class Vote(BaseModel):
    """Individual vote with cryptographic signature placeholder."""
    proposal_id: str
    voter_id: str
    vote_type: VoteType
    stake: float = Field(default=1.0, ge=0.0)  # Reputation-weighted stake
    timestamp: datetime = Field(default_factory=datetime.utcnow)
    justification: Optional[str] = None
    signature: Optional[str] = None  # Placeholder for cryptographic verification


class SwarmTask(BaseModel):
    """Task unit for swarm distribution."""
    id: str = Field(default_factory=lambda: str(uuid4()))
    task_type: str
    payload: Dict[str, Any]
    requirements: TaskRequirements = Field(default_factory=TaskRequirements)
    created_at: datetime = Field(default_factory=datetime.utcnow)
    assigned_agents: List[str] = Field(default_factory=list)
    status: str = "pending"
    result: Optional[Dict[str, Any]] = None
    consensus_result: Optional[Dict[str, Any]] = None


class AgentNode(BaseModel):
    """Agent instance metadata and health tracking."""
    id: str
    endpoint: str
    capabilities: AgentCapabilities
    reputation: AgentReputation
    status: AgentStatus = AgentStatus.ACTIVE
    current_load: int = 0
    last_heartbeat: datetime = Field(default_factory=datetime.utcnow)
    circuit_breaker_failures: int = 0
    
    class Config:
        arbitrary_types_allowed = True
    
    def is_healthy(self) -> bool:
        timeout = timedelta(seconds=30)
        return (
            self.status != AgentStatus.BYZANTINE and
            datetime.utcnow() - self.last_heartbeat < timeout and
            self.circuit_breaker_failures < 3
        )
    
    def can_accept_task(self) -> bool:
        return (
            self.is_healthy() and
            self.current_load < self.capabilities.max_concurrent_tasks
        )


class ConsensusEngine:
    """Byzantine-fault-tolerant consensus mechanism."""
    
    def __init__(self, tolerance_ratio: float = 0.33):
        self.tolerance_ratio = tolerance_ratio
        self.proposals: Dict[str, ConsensusProposal] = {}
        self.votes: Dict[str, List[Vote]] = defaultdict(list)
        self.results: Dict[str, Dict[str, Any]] = {}
        self._lock = asyncio.Lock()
    
    async def submit_proposal(
        self,
        proposal: ConsensusProposal,
        reputation_scores: Dict[str, float]
    ) -> str:
        """Submit a new proposal for consensus."""
        async with self._lock:
            self.proposals[proposal.id] = proposal
            self.votes[proposal.id] = []
            
            logger.info(
                f"Proposal {proposal.id} submitted: {proposal.proposal_type.value}",
                extra={"quorum": proposal.quorum, "proposer": proposal.proposer_id}
            )
            return proposal.id
    
    async def cast_vote(
        self,
        vote: Vote,
        reputation_scores: Dict[str, float]
    ) -> Optional[Dict[str, Any]]:
        """Cast a vote and check if consensus is reached."""
        async with self._lock:
            if vote.proposal_id not in self.proposals:
                raise ValueError(f"Proposal {vote.proposal_id} not found")
            
            proposal = self.proposals[vote.proposal_id]
            
            if proposal.is_expired():
                raise ValueError("Proposal has expired")
            
            # Weight vote by reputation
            weighted_vote = Vote(
                **vote.dict(),
                stake=reputation_scores.get(vote.voter_id, 1.0)
            )
            
            self.votes[vote.proposal_id].append(weighted_vote)
            
            # Check consensus
            return await self._check_consensus(proposal)
    
    async def _check_consensus(
        self,
        proposal: ConsensusProposal
    ) -> Optional[Dict[str, Any]]:
        """Check if Byzantine consensus is reached."""
        votes = self.votes[proposal.id]
        
        if len(votes) < proposal.quorum:
            return None
        
        total_stake = sum(v.stake for v in votes)
        yes_stake = sum(v.stake for v in votes if v.vote_type == VoteType.YES)
        no_stake = sum(v.stake for v in votes if v.vote_type == VoteType.NO)
        
        # Byzantine fault tolerance: need > 2/3 majority
        threshold = (2.0 / 3.0) * total_stake
        
        result = {
            "proposal_id": proposal.id,
            "total_votes": len(votes),
            "total_stake": total_stake,
            "yes_stake": yes_stake,
            "no_stake": no_stake,
            "timestamp": datetime.utcnow().isoformat(),
            "consensus_reached": False,
            "decision": None
        }
        
        if yes_stake > threshold:
            result["consensus_reached"] = True
            result["decision"] = "approved"
        elif no_stake > threshold:
            result["consensus_reached"] = True
            result["decision"] = "rejected"
        
        if result["consensus_reached"]:
            self.results[proposal.id] = result
            logger.info(
                f"Consensus reached for {proposal.id}",
                extra={"decision": result["decision"], "stake": total_stake}
            )
        
        return result


class LoadBalancer:
    """Intelligent task routing with weighted round-robin."""
    
    def __init__(self):
        self.agent_queue: asyncio.Queue = asyncio.Queue()
        self.agent_scores: Dict[str, float] = {}
        self._lock = asyncio.Lock()
    
    async def select_agents(
        self,
        task: SwarmTask,
        available_agents: Dict[str, AgentNode],
        count: int = 1
    ) -> List[str]:
        """Select optimal agents based on capability, load, and reputation."""
        candidates = []
        
        for agent_id, agent in available_agents.items():
            if not agent.can_accept_task():
                continue
            if not agent.capabilities.can_handle(task.requirements):
                continue
            if agent.reputation.score < task.requirements.min_reputation:
                continue
            
            # Calculate composite score
            load_factor = 1.0 - (agent.current_load / agent.capabilities.max_concurrent_tasks)
            rep_factor = agent.reputation.score / 5.0
            latency_factor = 1.0 / (1.0 + agent.capabilities.latency_ms / 1000)
            
            score = (0.4 * load_factor) + (0.4 * rep_factor) + (0.2 * latency_factor)
            candidates.append((agent_id, score))
        
        # Sort by score descending
        candidates.sort(key=lambda x: x[1], reverse=True)
        
        selected = [agent_id for agent_id, _ in candidates[:count]]
        
        if len(selected) < count and task.requirements.consensus_required:
            raise ValueError(
                f"Insufficient agents for consensus. Required: {count}, Found: {len(selected)}"
            )
        
        return selected


class CircuitBreaker:
    """Fault tolerance circuit breaker pattern."""
    
    def __init__(
        self,
        failure_threshold: int = 3,
        recovery_timeout: float = 60.0
    ):
        self.failure_threshold = failure_threshold
        self.recovery_timeout = recovery_timeout
        self.failures: Dict[str, List[float]] = defaultdict(list)
        self.states: Dict[str, str] = defaultdict(lambda: "closed")
    
    def can_execute(self, agent_id: str) -> bool:
        if self.states[agent_id] == "open":
            last_failure = self.failures[agent_id][-1] if self.failures[agent_id] else 0
            if time.time() - last_failure > self.recovery_timeout:
                self.states[agent_id] = "half-open"
                return True
            return False
        return True
    
    def record_success(self, agent_id: str):
        self.failures[agent_id] = []
        self.states[agent_id] = "closed"
    
    def record_failure(self, agent_id: str):
        self.failures[agent_id].append(time.time())
        if len(self.failures[agent_id]) >= self.failure_threshold:
            self.states[agent_id] = "open"
            logger.warning(f"Circuit breaker opened for agent {agent_id}")


class SwarmOrchestrator:
    """
    Main orchestrator for DevCoach-AI multi-agent swarm.
    
    Features:
    - Decentralized governance via consensus
    - Reputation-weighted voting
    - Byzantine fault tolerance
    - Dynamic load balancing
    - Circuit breaker pattern for resilience
    """
    
    def __init__(
        self,
        consensus_tolerance: float = 0.33,
        heartbeat_interval: float = 10.0,
        enable_metrics: bool = True
    ):
        self.agents: Dict[str, AgentNode] = {}
        self.consensus_engine = ConsensusEngine(tolerance_ratio=consensus_tolerance)
        self.load_balancer = LoadBalancer()
        self.circuit_breaker = CircuitBreaker()
        self.heartbeat_interval = heartbeat_interval
        self.enable_metrics = enable_metrics
        
        self._task_history: List[SwarmTask] = []
        self._running = False
        self._tasks: Set[asyncio.Task] = set()
        self._lock = asyncio.Lock()
        
        # Metrics
        self.metrics = {
            "tasks_submitted": 0,
            "tasks_completed": 0,
            "consensus_votes": 0,
            "agent_failures": 0,
            "avg_consensus_time_ms": 0.0
        }
    
    async def register_agent(
        self,
        agent_id: str,
        endpoint: str,
        capabilities: AgentCapabilities
    ) -> AgentNode:
        """Register a new agent in the swarm."""
        async with self._lock:
            if agent_id in self.agents:
                raise ValueError(f"Agent {agent_id} already registered")
            
            agent = AgentNode(
                id=agent_id,
                endpoint=endpoint,
                capabilities=capabilities,
                reputation=AgentReputation(agent_id=agent_id)
            )
            
            self.agents[agent_id] = agent
            logger.info(f"Agent {agent_id} registered", extra={"endpoint": endpoint})
            return agent
    
    async def submit_task(self, task: SwarmTask) -> str:
        """Submit a task for swarm execution."""
        async with self._lock:
            self.metrics["tasks_submitted"] += 1
            
            if task.requirements.consensus_required:
                # Multi-agent consensus task
                agent_count = max(task.requirements.quorum_size, 3)
                selected = await self.load_balancer.select_agents(
                    task, self.agents, count=agent_count
                )
            else:
                # Single agent task with failover
                selected = await self.load_balancer.select_agents(
                    task, self.agents, count=1
                )
            
            task.assigned_agents = selected
            
            for agent_id in selected:
                self.agents[agent_id].current_load += 1
            
            # Execute asynchronously
            asyncio.create_task(self._execute_task(task))
            
            return task.id
    
    async def _execute_task(self, task: SwarmTask):
        """Execute task with retry logic and circuit breaker."""
        try:
            if task.requirements.consensus_required:
                result = await self._execute_consensus_task(task)
            else:
                result = await self._execute_single_task(task)
            
            task.result = result
            task.status = "completed"
            self.metrics["tasks_completed"] += 1
            
            # Update reputations
            await self._update_reputations(task, success=True)
            
        except Exception as e:
            logger.error(f"Task {task.id} failed: {e}")
            task.status = "failed"
            await self._update_reputations(task, success=False)
            
        finally:
            # Release load
            for agent_id in task.assigned_agents:
                if agent_id in self.agents:
                    self.agents[agent_id].current_load = max(
                        0, self.agents[agent_id].current_load - 1
                    )
            
            self._task_history.append(task)
    
    async def _execute_single_task(
        self,
        task: SwarmTask,
        max_retries: int = 3
    ) -> Dict[str, Any]:
        """Execute task with a single agent and failover."""
        primary_agent = task.assigned_agents[0]
        
        for attempt in range(max_retries):
            if not self.circuit_breaker.can_execute(primary_agent):
                # Find alternative
                alternatives = await self.load_balancer.select_agents(
                    task, self.agents, count=1
                )
                if not alternatives:
                    raise RuntimeError("No available agents for failover")
                primary_agent = alternatives[0]
            
            try:
                result = await self._call_agent(primary_agent, task)
                self.circuit_breaker.record_success(primary_agent)
                return result
                
            except Exception as e:
                self.circuit_breaker.record_failure(primary_agent)
                if attempt == max_retries - 1:
                    raise
                await asyncio.sleep(2 ** attempt)  # Exponential backoff
        
        raise RuntimeError("Max retries exceeded")
    
    async def _execute_consensus_task(self, task: SwarmTask) -> Dict[str, Any]:
        """Execute task requiring multi-agent consensus."""
        proposal = ConsensusProposal(
            proposal_type=ConsensusType.CODE_REVIEW,
            proposer_id="orchestrator",
            payload=task.payload,
            quorum=task.requirements.quorum_size
        )
        
        reputation_scores = {
            aid: a.reputation.score for aid, a in self.agents.items()
        }
        
        await self.consensus_engine.submit_proposal(proposal, reputation_scores)
        
        # Collect votes from assigned agents
        votes = await asyncio.gather(*[
            self._request_vote(agent_id, proposal)
            for agent_id in task.assigned_agents
        ], return_exceptions=True)
        
        consensus_result = None
        for vote in votes:
            if isinstance(vote, Exception):
                continue
            result = await self.consensus_engine.cast_vote(vote, reputation_scores)
            if result and result.get("consensus_reached"):
                consensus_result = result
                break
        
        if not consensus_result:
            raise RuntimeError("Consensus could not be reached")
        
        task.consensus_result = consensus_result
        return {
            "consensus": consensus_result,
            "participating_agents": task.assigned_agents
        }
    
    async def _request_vote(
        self,
        agent_id: str,
        proposal: ConsensusProposal
    ) -> Vote:
        """Request a vote from an agent."""
        # In production, this would make HTTP/gRPC call to agent
        # Simulated here with random vote for demonstration
        await asyncio.sleep(0.1)  # Simulate network latency
        
        return Vote(
            proposal_id=proposal.id,
            voter_id=agent_id,
            vote_type=VoteType.YES,  # Simplified
            justification="LGTM"
        )
    
    async def _call_agent(
        self,
        agent_id: str,
        task: SwarmTask
    ) -> Dict[str, Any]:
        """Make RPC call to agent endpoint."""
        agent = self.agents[agent_id]
        
        timeout = aiohttp.ClientTimeout(total=task.requirements.timeout_seconds)
        
        async with aiohttp.ClientSession(timeout=timeout) as session:
            try:
                async with session.post(
                    f"{agent.endpoint}/execute",
                    json=task.payload,
                    headers={"X-Task-ID": task.id}
                ) as resp:
                    if resp.status != 200:
                        raise RuntimeError(f"Agent returned {resp.status}")
                    return await resp.json()
                    
            except asyncio.TimeoutError:
                raise RuntimeError(f"Timeout calling agent {agent_id}")
    
    async def _update_reputations(self, task: SwarmTask, success: bool):
        """Update agent reputations based on task outcome."""
        consensus_bonus = 0.0
        if task.consensus_result and task.consensus_result.get("consensus_reached"):
            consensus_bonus = 1.0
        
        for agent_id in task.assigned_agents:
            if agent_id in self.agents:
                self.agents[agent_id].reputation.update_score(success, consensus_bonus)
    
    async def start(self):
        """Start orchestrator background tasks."""
        self._running = True
        heartbeat_task = asyncio.create_task(self._heartbeat_loop())
        cleanup_task = asyncio.create_task(self._cleanup_loop())
        self._tasks.add(heartbeat_task)
        self._tasks.add(cleanup_task)
        
        logger.info("SwarmOrchestrator started")
    
    async def stop(self):
        """Graceful shutdown."""
        self._running = False
        for task in self._tasks:
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        logger.info("SwarmOrchestrator stopped")
    
    async def _heartbeat_loop(self):
        """Monitor agent health."""
        while self._running:
            await asyncio.sleep(self.heartbeat_interval)
            
            for agent_id, agent in list(self.agents.items()):
                try:
                    # Ping agent
                    async with aiohttp.ClientSession() as session:
                        async with session.get(
                            f"{agent.endpoint}/health",
                            timeout=aiohttp.ClientTimeout(total=5)
                        ) as resp:
                            if resp.status == 200:
                                agent.last_heartbeat = datetime.utcnow()
                                agent.status = AgentStatus.ACTIVE
                            else:
                                agent.status = AgentStatus.UNREACHABLE
                                
                except Exception:
                    agent.status = AgentStatus.UNREACHABLE
                    self.metrics["agent_failures"] += 1
    
    async def _cleanup_loop(self):
        """Cleanup expired proposals and old tasks."""
        while self._running:
            await asyncio.sleep(300)  # Every 5 minutes
            
            # Cleanup old tasks
            cutoff = datetime.utcnow() - timedelta(hours=24)
            self._task_history = [
                t for t in self._task_history
                if datetime.fromisoformat(t.created_at) > cutoff
            ]
    
    def get_metrics(self) -> Dict[str, Any]:
        """Get current swarm metrics."""
        return {
            **self.metrics,
            "active_agents": sum(1 for a in self.agents.values() if a.is_healthy()),
            "total_agents": len(self.agents),
            "pending_tasks": len([t for t in self._task_history if t.status == "pending"])
        }
    
    async def slash_agent(self, agent_id: str, reason: str):
        """Governance action to slash malicious agent."""
        if agent_id not in self.agents:
            raise ValueError(f"Agent {agent_id} not found")
        
        self.agents[agent_id].status = AgentStatus.BYZANTINE
        self.agents[agent_id].reputation.score = 0.0
        
        logger.warning(f"Agent {agent_id} slashed", extra={"reason": reason})
        
        # Create slashing proposal for record
        proposal = ConsensusProposal(
            proposal_type=ConsensusType.AGENT_SLASHING,
            proposer_id="orchestrator",
            payload={"target": agent_id, "reason": reason}
        )
        
        return proposal.id


# Factory function for dependency injection
def create_orchestrator(
    consensus_tolerance: float = 0.33,
    enable_metrics: bool = True
) -> SwarmOrchestrator:
    """Factory for creating configured orchestrator instances."""
    return SwarmOrchestrator(
        consensus_tolerance=consensus_tolerance,
        enable_metrics=enable_metrics
    )
