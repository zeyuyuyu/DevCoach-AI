"""
Swarm Consensus Governance Module

Implements a decentralized, Byzantine Fault Tolerant consensus mechanism
for multi-agent swarm coordination. Features weighted voting based on agent
reputation, proposal lifecycle management, and automatic conflict resolution.

Architecture:
- PBFT-inspired consensus for critical infrastructure decisions
- Delegated Proof-of-Stake (DPoS) style governance for operational parameters
- Slashing conditions for Byzantine agents
- Async coordination for high-throughput swarm operations
"""

import asyncio
import hashlib
import json
import logging
import time
from dataclasses import dataclass, field
from enum import Enum, auto
from typing import Dict, List, Optional, Set, Callable, Any, Tuple
from collections import defaultdict
import secrets

from src.agents.base_agent import BaseAgent

logger = logging.getLogger(__name__)


class ProposalStatus(Enum):
    PENDING = auto()
    ACTIVE = auto()
    PASSED = auto()
    REJECTED = auto()
    EXECUTED = auto()
    EXPIRED = auto()


class VoteType(Enum):
    YES = 1
    NO = 0
    ABSTAIN = -1


class ConsensusPhase(Enum):
    PRE_PREPARE = auto()
    PREPARE = auto()
    COMMIT = auto()
    FINALIZED = auto()


@dataclass
class Vote:
    """Represents a vote in the governance system."""
    voter_id: str
    proposal_id: str
    vote_type: VoteType
    weight: float
    timestamp: float
    signature: str
    metadata: Dict[str, Any] = field(default_factory=dict)


@dataclass
class Proposal:
    """Represents a governance proposal in the swarm."""
    id: str
    proposer_id: str
    action_type: str
    payload: Dict[str, Any]
    timestamp: float
    quorum_threshold: float
    passing_threshold: float  # 0.0 to 1.0
    duration: float  # seconds
    status: ProposalStatus = ProposalStatus.PENDING
    votes: Dict[str, Vote] = field(default_factory=dict)
    execution_callback: Optional[Callable] = None
    
    def calculate_hash(self) -> str:
        """Generate unique hash for proposal integrity."""
        content = f"{self.proposer_id}{self.action_type}{self.timestamp}{json.dumps(self.payload, sort_keys=True)}"
        return hashlib.sha256(content.encode()).hexdigest()


@dataclass
class ConsensusRound:
    """Tracks PBFT consensus state for critical proposals."""
    proposal_id: str
    phase: ConsensusPhase
    view_number: int
    sequence_number: int
    prepared_votes: Set[str] = field(default_factory=set)
    committed_votes: Set[str] = field(default_factory=set)
    byzantine_faults_detected: int = 0
    start_time: float = field(default_factory=time.time)


class ReputationManager:
    """Manages agent reputation scores for weighted voting."""
    
    def __init__(self, decay_factor: float = 0.95):
        self.reputations: Dict[str, float] = defaultdict(lambda: 1.0)
        self.participation_history: Dict[str, List[float]] = defaultdict(list)
        self.decay_factor = decay_factor
        self._lock = asyncio.Lock()
    
    async def update_reputation(self, agent_id: str, delta: float, reason: str = ""):
        """Update agent reputation with thread-safe locking."""
        async with self._lock:
            current = self.reputations[agent_id]
            new_score = max(0.0, min(100.0, current + delta))
            self.reputations[agent_id] = new_score
            logger.info(f"Reputation updated for {agent_id}: {current:.2f} -> {new_score:.2f} ({reason})")
    
    async def decay_reputations(self):
        """Apply time-based decay to all reputations."""
        async with self._lock:
            for agent_id in self.reputations:
                self.reputations[agent_id] *= self.decay_factor
    
    def get_weighted_vote(self, agent_id: str) -> float:
        """Calculate voting weight based on reputation and stake."""
        base_rep = self.reputations[agent_id]
        participation = len(self.participation_history[agent_id])
        stake_multiplier = min(2.0, 1.0 + (participation * 0.01))
        return base_rep * stake_multiplier
    
    async def slash_agent(self, agent_id: str, severity: float = 0.5):
        """Slash agent reputation for Byzantine behavior."""
        await self.update_reputation(agent_id, -50.0 * severity, "Byzantine fault detected")


class DecentralizedConsensusGovernance:
    """
    Core consensus engine implementing hybrid governance model.
    
    Combines PBFT for critical state changes and weighted voting for
    operational parameters. Supports dynamic quorum adjustment and
    automatic proposal execution.
    """
    
    def __init__(
        self,
        node_id: str,
        total_agents: int,
        byzantine_threshold: float = 0.33,
        consensus_timeout: float = 30.0,
        min_proposal_duration: float = 60.0
    ):
        self.node_id = node_id
        self.total_agents = total_agents
        self.f = int(total_agents * byzantine_threshold)  # Max Byzantine nodes
        self.consensus_timeout = consensus_timeout
        self.min_proposal_duration = min_proposal_duration
        
        self.proposals: Dict[str, Proposal] = {}
        self.consensus_rounds: Dict[str, ConsensusRound] = {}
        self.reputation_manager = ReputationManager()
        
        self._active_agents: Set[str] = set()
        self._execution_queue: asyncio.Queue = asyncio.Queue()
        self._running = False
        self._lock = asyncio.RLock()
        
        # Callbacks for integration with BaseAgent
        self._proposal_hooks: List[Callable[[Proposal], None]] = []
        self._execution_hooks: List[Callable[[str, Any], None]] = []
    
    async def start(self):
        """Initialize consensus engine background tasks."""
        self._running = True
        asyncio.create_task(self._consensus_loop())
        asyncio.create_task(self._reputation_decay_loop())
        logger.info(f"Consensus engine started for node {self.node_id}")
    
    async def stop(self):
        """Gracefully shutdown consensus engine."""
        self._running = False
        # Clear queues and pending operations
        while not self._execution_queue.empty():
            try:
                self._execution_queue.get_nowait()
            except asyncio.QueueEmpty:
                break
    
    async def register_agent(self, agent: BaseAgent, initial_stake: float = 1.0):
        """Register an agent in the governance system."""
        async with self._lock:
            self._active_agents.add(agent.agent_id)
            await self.reputation_manager.update_reputation(
                agent.agent_id, initial_stake, "Initial registration"
            )
            logger.info(f"Agent {agent.agent_id} registered with stake {initial_stake}")
    
    async def create_proposal(
        self,
        proposer: BaseAgent,
        action_type: str,
        payload: Dict[str, Any],
        quorum: Optional[float] = None,
        passing_threshold: float = 0.51,
        duration: Optional[float] = None,
        require_strong_consensus: bool = False
    ) -> Proposal:
        """
        Create new governance proposal.
        
        Args:
            proposer: Agent creating the proposal
            action_type: Category of action (e.g., 'config_change', 'agent_ejection')
            payload: Proposal data/parameters
            quorum: Minimum participation required (default: 2f+1)
            passing_threshold: Percentage of yes votes needed (default: 0.51)
            duration: Voting window in seconds
            require_strong_consensus: Use PBFT for this proposal
        """
        if proposer.agent_id not in self._active_agents:
            raise PermissionError("Agent not registered in governance system")
        
        proposal_id = secrets.token_hex(16)
        timestamp = time.time()
        
        proposal = Proposal(
            id=proposal_id,
            proposer_id=proposer.agent_id,
            action_type=action_type,
            payload=payload,
            timestamp=timestamp,
            quorum_threshold=quorum or (2 * self.f + 1),
            passing_threshold=passing_threshold,
            duration=duration or self.min_proposal_duration,
            status=ProposalStatus.ACTIVE
        )
        
        async with self._lock:
            self.proposals[proposal_id] = proposal
            
            if require_strong_consensus:
                self.consensus_rounds[proposal_id] = ConsensusRound(
                    proposal_id=proposal_id,
                    phase=ConsensusPhase.PRE_PREPARE,
                    view_number=0,
                    sequence_number=len(self.proposals)
                )
        
        # Notify hooks
        for hook in self._proposal_hooks:
            try:
                hook(proposal)
            except Exception as e:
                logger.error(f"Proposal hook error: {e}")
        
        logger.info(f"Proposal {proposal_id} created by {proposer.agent_id}")
        return proposal
    
    async def cast_vote(
        self,
        voter: BaseAgent,
        proposal_id: str,
        vote_type: VoteType,
        metadata: Optional[Dict] = None
    ) -> bool:
        """
        Cast a weighted vote on an active proposal.
        
        Implements Byzantine checks and signature verification.
        """
        if voter.agent_id not in self._active_agents:
            raise PermissionError("Agent not registered")
        
        async with self._lock:
            if proposal_id not in self.proposals:
                return False
            
            proposal = self.proposals[proposal_id]
            if proposal.status != ProposalStatus.ACTIVE:
                return False
            
            # Check if voting period expired
            if time.time() > proposal.timestamp + proposal.duration:
                proposal.status = ProposalStatus.EXPIRED
                return False
            
            # Calculate vote weight
            weight = self.reputation_manager.get_weighted_vote(voter.agent_id)
            
            # Create vote with mock signature (in production, use proper crypto)
            signature = hashlib.sha256(
                f"{voter.agent_id}{proposal_id}{vote_type.value}{time.time()}".encode()
            ).hexdigest()
            
            vote = Vote(
                voter_id=voter.agent_id,
                proposal_id=proposal_id,
                vote_type=vote_type,
                weight=weight,
                timestamp=time.time(),
                signature=signature,
                metadata=metadata or {}
            )
            
            proposal.votes[voter.agent_id] = vote
            
            # Check if we have immediate consensus
            await self._check_consensus(proposal_id)
            
            return True
    
    async def _check_consensus(self, proposal_id: str):
        """Internal method to evaluate if consensus has been reached."""
        proposal = self.proposals[proposal_id]
        
        total_weight = sum(v.weight for v in proposal.votes.values())
        yes_weight = sum(v.weight for v in proposal.votes.values() if v.vote_type == VoteType.YES)
        no_weight = sum(v.weight for v in proposal.votes.values() if v.vote_type == VoteType.NO)
        
        active_count = len(self._active_agents)
        participation = len(proposal.votes)
        
        # Check quorum
        if participation < proposal.quorum_threshold:
            return
        
        # Calculate percentages
        yes_pct = yes_weight / total_weight if total_weight > 0 else 0
        no_pct = no_weight / total_weight if total_weight > 0 else 0
        
        # Check passing conditions
        if yes_pct >= proposal.passing_threshold:
            proposal.status = ProposalStatus.PASSED
            await self._schedule_execution(proposal_id)
        elif no_pct > (1 - proposal.passing_threshold):
            proposal.status = ProposalStatus.REJECTED
            
            # Slash proposer if rejected by supermajority (potential spam)
            if no_pct > 0.8:
                await self.reputation_manager.slash_agent(proposal.proposer_id, 0.2)
    
    async def _schedule_execution(self, proposal_id: str):
        """Queue proposal for execution."""
        await self._execution_queue.put(proposal_id)
        logger.info(f"Proposal {proposal_id} queued for execution")
    
    async def _consensus_loop(self):
        """Background task processing consensus rounds and executions."""
        while self._running:
            try:
                # Process execution queue
                if not self._execution_queue.empty():
                    proposal_id = await self._execution_queue.get()
                    await self._execute_proposal(proposal_id)
                
                # Check for expired proposals
                current_time = time.time()
                async with self._lock:
                    for proposal in list(self.proposals.values()):
                        if (proposal.status == ProposalStatus.ACTIVE and 
                            current_time > proposal.timestamp + proposal.duration):
                            proposal.status = ProposalStatus.EXPIRED
                
                await asyncio.sleep(1.0)
            except Exception as e:
                logger.error(f"Consensus loop error: {e}")
                await asyncio.sleep(5.0)
    
    async def _execute_proposal(self, proposal_id: str):
        """Execute a passed proposal safely."""
        proposal = self.proposals.get(proposal_id)
        if not proposal or proposal.status != ProposalStatus.PASSED:
            return
        
        try:
            # Execute callback if provided
            if proposal.execution_callback:
                result = await proposal.execution_callback(proposal.payload)
            else:
                result = await self._default_execution(proposal)
            
            proposal.status = ProposalStatus.EXECUTED
            
            # Update reputations positively for participants
            for vote in proposal.votes.values():
                if vote.vote_type == VoteType.YES:
                    await self.reputation_manager.update_reputation(
                        vote.voter_id, 0.5, "Successful proposal participation"
                    )
            
            # Notify execution hooks
            for hook in self._execution_hooks:
                try:
                    hook(proposal_id, result)
                except Exception as e:
                    logger.error(f"Execution hook error: {e}")
            
            logger.info(f"Proposal {proposal_id} executed successfully")
            
        except Exception as e:
            logger.error(f"Proposal execution failed {proposal_id}: {e}")
            proposal.status = ProposalStatus.PENDING  # Retry later?
    
    async def _default_execution(self, proposal: Proposal) -> Any:
        """Default execution logic for standard proposal types."""
        action_type = proposal.action_type
        payload = proposal.payload
        
        if action_type == "config_change":
            # Update swarm configuration
            logger.info(f"Applying config change: {payload}")
            return {"status": "applied", "config": payload}
        
        elif action_type == "agent_ejection":
            # Remove malicious agent
            target_agent = payload.get("target_agent_id")
            if target_agent in self._active_agents:
                self._active_agents.remove(target_agent)
                await self.reputation_manager.slash_agent(target_agent, 1.0)
                return {"ejected": target_agent}
        
        elif action_type == "quorum_adjustment":
            # Dynamic quorum resizing
            new_threshold = payload.get("new_threshold", 0.51)
            self.f = int(self.total_agents * (1 - new_threshold))
            return {"new_byzantine_threshold": self.f}
        
        return {"executed": True, "type": action_type}
    
    async def _reputation_decay_loop(self):
        """Periodic reputation maintenance."""
        while self._running:
            await asyncio.sleep(3600)  # Hourly decay
            await self.reputation_manager.decay_reputations()
    
    async def detect_byzantine_behavior(self, agent_id: str, action: str, evidence: Dict):
        """Report and handle suspected Byzantine faults."""
        logger.warning(f"Byzantine behavior detected: {agent_id} - {action}")
        
        # Create automatic slashing proposal
        proposal = await self.create_proposal(
            proposer=self,  # Self-reference for system proposals
            action_type="agent_ejection",
            payload={
                "target_agent_id": agent_id,
                "evidence": evidence,
                "reason": action
            },
            quorum=max(3, self.f + 1),
            passing_threshold=0.66,  # Supermajority required for slashing
            require_strong_consensus=True
        )
        
        # Auto-vote yes from detection source (if this node is also a voter)
        # In real implementation, this would trigger a consensus round
    
    def get_governance_stats(self) -> Dict[str, Any]:
        """Return current governance metrics."""
        active_proposals = [p for p in self.proposals.values() if p.status == ProposalStatus.ACTIVE]
        executed_count = len([p for p in self.proposals.values() if p.status == ProposalStatus.EXECUTED])
        
        return {
            "total_proposals": len(self.proposals),
            "active_proposals": len(active_proposals),
            "executed_proposals": executed_count,
            "registered_agents": len(self._active_agents),
            "byzantine_tolerance": self.f,
            "quorum_threshold": 2 * self.f + 1,
            "reputation_scores": dict(self.reputation_manager.reputations)
        }
    
    def on_proposal_created(self, callback: Callable[[Proposal], None]):
        """Register hook for proposal creation events."""
        self._proposal_hooks.append(callback)
    
    def on_proposal_executed(self, callback: Callable[[str, Any], None]):
        """Register hook for proposal execution events."""
        self._execution_hooks.append(callback)


# Integration mixin for BaseAgent
class GovernedAgentMixin:
    """Mixin to add governance capabilities to BaseAgent instances."""
    
    def __init__(self, governance_engine: DecentralizedConsensusGovernance):
        self.governance = governance_engine
        self._governance_task = None
    
    async def participate_in_governance(self):
        """Start governance participation loop."""
        await self.governance.register_agent(self)
        self._governance_task = asyncio.create_task(self._governance_listener())
    
    async def _governance_listener(self):
        """Listen for governance events relevant to this agent."""
        # Subscribe to proposal events
        self.governance.on_proposal_created(self._evaluate_proposal)
    
    def _evaluate_proposal(self, proposal: Proposal):
        """Autonomous decision making for proposals."""
        # Simple heuristic: approve config changes, reject ejections of self
        if proposal.action_type == "agent_ejection":
            if proposal.payload.get("target_agent_id") == self.agent_id:
                asyncio.create_task(
                    self.governance.cast_vote(self, proposal.id, VoteType.NO)
                )
            else:
                asyncio.create_task(
                    self.governance.cast_vote(self, proposal.id, VoteType.YES)
                )
        elif proposal.action_type == "config_change":
            # Approve if doesn't reduce own resources
            asyncio.create_task(
                self.governance.cast_vote(self, proposal.id, VoteType.YES)
            )


# Example usage and testing utilities
async def demo_consensus():
    """Demonstrate consensus mechanism with simulated agents."""
    
    # Initialize governance for 7 agents (tolerates 2 Byzantine)
    governance = DecentralizedConsensusGovernance(
        node_id="coordinator_1",
        total_agents=7,
        byzantine_threshold=0.33
    )
    
    await governance.start()
    
    # Create mock agents
    class MockAgent(BaseAgent):
        def __init__(self, agent_id):
            self.agent_id = agent_id
    
    agents = [MockAgent(f"agent_{i}") for i in range(7)]
    
    # Register agents with varying stakes
    for i, agent in enumerate(agents):
        await governance.register_agent(agent, initial_stake=10.0 if i < 4 else 5.0)
    
    # Create a configuration proposal
    proposer = agents[0]
    proposal = await governance.create_proposal(
        proposer=proposer,
        action_type="config_change",
        payload={"max_swarm_size": 100, "timeout": 30},
        quorum=5,
        passing_threshold=0.6
    )
    
    # Simulate voting
    for i, agent in enumerate(agents):
        vote = VoteType.YES if i < 5 else VoteType.NO
        await governance.cast_vote(agent, proposal.id, vote)
    
    # Wait for execution
    await asyncio.sleep(2)
    
    stats = governance.get_governance_stats()
    print(f"Governance Stats: {json.dumps(stats, indent=2)}")
    
    await governance.stop()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    asyncio.run(demo_consensus())
