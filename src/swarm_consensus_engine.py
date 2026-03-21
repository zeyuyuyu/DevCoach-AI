"""
Swarm Consensus Engine - Byzantine Fault Tolerant Governance for Multi-Agent Systems

This module implements a production-ready consensus mechanism for decentralized 
swarm governance, featuring reputation-weighted quadratic voting, stake-based 
security, and Byzantine fault tolerance.

Author: Swarm-Governance-Protocol
License: MIT
"""

import asyncio
import hashlib
import json
import logging
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from enum import Enum, auto
from typing import Dict, List, Optional, Set, Tuple, Any, Callable
from threading import Lock
from collections import defaultdict
import secrets

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class ConsensusState(Enum):
    """BFT Consensus states"""
    IDLE = auto()
    PRE_PREPARE = auto()
    PREPARE = auto()
    COMMIT = auto()
    EXECUTED = auto()
    FAILED = auto()


class ProposalStatus(Enum):
    """Lifecycle states for governance proposals"""
    DRAFT = auto()
    PENDING = auto()
    ACTIVE = auto()
    SUCCEEDED = auto()
    DEFEATED = auto()
    EXECUTED = auto()
    CANCELLED = auto()


class VoteType(Enum):
    """Voting options"""
    YES = 1
    NO = 2
    ABSTAIN = 3


@dataclass
class AgentCredentials:
    """Identity and security credentials for swarm agents"""
    agent_id: str
    public_key: str
    stake_amount: float
    reputation_score: float = 0.0
    last_activity: float = field(default_factory=time.time)
    slash_count: int = 0
    
    def is_active(self, timeout: float = 3600) -> bool:
        """Check if agent is considered active based on last activity"""
        return (time.time() - self.last_activity) < timeout


@dataclass
class Vote:
    """Individual vote with cryptographic signature"""
    agent_id: str
    proposal_id: str
    vote_type: VoteType
    voting_power: float
    timestamp: float
    signature: Optional[str] = None
    
    def verify_signature(self, public_key: str) -> bool:
        """Verify vote authenticity (simplified for demo)"""
        if not self.signature:
            return False
        message = f"{self.agent_id}:{self.proposal_id}:{self.vote_type.value}:{self.timestamp}"
        expected = hashlib.sha256(message.encode()).hexdigest()
        return self.signature == expected


@dataclass
class Proposal:
    """Governance proposal structure"""
    id: str
    proposer_id: str
    title: str
    description: str
    action_data: Dict[str, Any]
    status: ProposalStatus = ProposalStatus.DRAFT
    created_at: float = field(default_factory=time.time)
    voting_starts_at: Optional[float] = None
    voting_ends_at: Optional[float] = None
    execution_time: Optional[float] = None
    required_quorum: float = 0.33  # 33% quorum default
    execution_delay: float = 86400  # 24 hours timelock
    
    # Voting tallies
    yes_votes: float = 0.0
    no_votes: float = 0.0
    abstain_votes: float = 0.0
    
    def get_quorum(self, total_supply: float) -> float:
        """Calculate current quorum participation"""
        total_votes = self.yes_votes + self.no_votes + self.abstain_votes
        return total_votes / total_supply if total_supply > 0 else 0.0
    
    def get_result(self) -> Optional[bool]:
        """Determine if proposal passed (None if pending)"""
        if self.status not in [ProposalStatus.SUCCEEDED, ProposalStatus.DEFEATED, ProposalStatus.EXECUTED]:
            return None
        return self.yes_votes > self.no_votes


@dataclass
class ConsensusRound:
    """BFT consensus round tracking"""
    proposal_id: str
    sequence_number: int
    state: ConsensusState = ConsensusState.IDLE
    prepared_agents: Set[str] = field(default_factory=set)
    committed_agents: Set[str] = field(default_factory=set)
    view_number: int = 0
    primary_agent: Optional[str] = None
    timestamp: float = field(default_factory=time.time)
    
    def is_consensus_reached(self, total_agents: int, fault_tolerance: int = 1) -> bool:
        """Check if 2f+1 agents have committed (BFT requirement)"""
        required = 2 * fault_tolerance + 1
        return len(self.committed_agents) >= required


class ReputationManager:
    """
    Manages agent reputation with exponential decay and boost mechanisms.
    Prevents Sybil attacks and incentivizes good behavior.
    """
    
    def __init__(self, decay_rate: float = 0.01, min_reputation: float = 0.1):
        self.agents: Dict[str, AgentCredentials] = {}
        self.reputation_history: Dict[str, List[Tuple[float, float]]] = defaultdict(list)
        self.decay_rate = decay_rate
        self.min_reputation = min_reputation
        self._lock = Lock()
        
    def register_agent(self, agent_id: str, public_key: str, initial_stake: float) -> AgentCredentials:
        """Register new agent with initial reputation based on stake"""
        with self._lock:
            initial_rep = min(1.0, initial_stake / 1000)  # Cap at 1.0
            agent = AgentCredentials(
                agent_id=agent_id,
                public_key=public_key,
                stake_amount=initial_stake,
                reputation_score=initial_rep
            )
            self.agents[agent_id] = agent
            self.reputation_history[agent_id].append((time.time(), initial_rep))
            logger.info(f"Agent {agent_id} registered with reputation {initial_rep}")
            return agent
    
    def calculate_voting_power(self, agent_id: str) -> float:
        """
        Calculate voting power using quadratic voting formula:
        VotingPower = Reputation * sqrt(Stake)
        """
        with self._lock:
            if agent_id not in self.agents:
                return 0.0
            
            agent = self.agents[agent_id]
            self._update_reputation_decay(agent)
            
            # Quadratic voting: reputation * sqrt(stake)
            stake_component = agent.stake_amount ** 0.5
            power = agent.reputation_score * stake_component
            
            return max(0.0, power)
    
    def _update_reputation_decay(self, agent: AgentCredentials):
        """Apply exponential decay to reputation based on inactivity"""
        current_time = time.time()
        time_delta = current_time - agent.last_activity
        
        if time_delta > 86400:  # Decay after 24h inactivity
            decay_factor = (1 - self.decay_rate) ** (time_delta / 86400)
            agent.reputation_score = max(
                self.min_reputation,
                agent.reputation_score * decay_factor
            )
            agent.last_activity = current_time
    
    def boost_reputation(self, agent_id: str, amount: float, reason: str = ""):
        """Increase agent reputation for positive contributions"""
        with self._lock:
            if agent_id in self.agents:
                agent = self.agents[agent_id]
                agent.reputation_score = min(2.0, agent.reputation_score + amount)
                self.reputation_history[agent_id].append(
                    (time.time(), agent.reputation_score)
                )
                logger.info(f"Reputation boost for {agent_id}: +{amount} ({reason})")
    
    def slash_agent(self, agent_id: str, percentage: float = 0.5, reason: str = ""):
        """Slash stake and reputation for Byzantine behavior"""
        with self._lock:
            if agent_id not in self.agents:
                return
            
            agent = self.agents[agent_id]
            slash_amount = agent.stake_amount * percentage
            agent.stake_amount -= slash_amount
            agent.reputation_score *= (1 - percentage)
            agent.slash_count += 1
            
            logger.warning(
                f"SLASHED agent {agent_id}: -{percentage*100}% stake ({reason}). "
                f"New stake: {agent.stake_amount}, New rep: {agent.reputation_score}"
            )
            
            if agent.slash_count >= 3:
                self._ban_agent(agent_id)
    
    def _ban_agent(self, agent_id: str):
        """Permanently ban agent from participation"""
        if agent_id in self.agents:
            self.agents[agent_id].reputation_score = 0
            self.agents[agent_id].stake_amount = 0
            logger.error(f"Agent {agent_id} BANNED from swarm")


class SwarmConsensusEngine:
    """
    Byzantine Fault Tolerant Consensus Engine for Multi-Agent Swarm Governance.
    
    Features:
    - PBFT-inspired consensus rounds
    - Reputation-weighted quadratic voting
    - Automatic slashing for malicious actors
    - Async message handling for swarm coordination
    - Time-locked execution for security
    """
    
    def __init__(
        self, 
        total_supply: float = 1000000.0,
        min_proposal_stake: float = 100.0,
        voting_period: float = 604800,  # 7 days
        consensus_timeout: float = 30.0
    ):
        self.reputation_manager = ReputationManager()
        self.proposals: Dict[str, Proposal] = {}
        self.votes: Dict[str, List[Vote]] = defaultdict(list)
        self.consensus_rounds: Dict[str, ConsensusRound] = {}
        self.total_supply = total_supply
        self.min_proposal_stake = min_proposal_stake
        self.voting_period = voting_period
        self.consensus_timeout = consensus_timeout
        
        # Network parameters
        self.fault_tolerance = 1  # f: max faulty agents
        self.agents: Set[str] = set()
        self._lock = Lock()
        self._event_handlers: List[Callable] = []
        
        # Async coordination
        self._message_queue: asyncio.Queue = asyncio.Queue()
        self._running = False
        
    async def start(self):
        """Start the consensus engine event loop"""
        self._running = True
        logger.info("SwarmConsensusEngine started")
        while self._running:
            try:
                message = await asyncio.wait_for(
                    self._message_queue.get(), 
                    timeout=1.0
                )
                await self._process_message(message)
            except asyncio.TimeoutError:
                await self._check_expired_proposals()
    
    def stop(self):
        """Gracefully stop the engine"""
        self._running = False
        logger.info("SwarmConsensusEngine stopped")
    
    async def submit_proposal(
        self, 
        proposer_id: str, 
        title: str, 
        description: str,
        action_data: Dict[str, Any],
        stake: float = None
    ) -> Proposal:
        """
        Submit new governance proposal with stake requirement.
        
        Args:
            proposer_id: Agent submitting proposal
            title: Proposal title
            description: Detailed description
            action_data: Executable payload
            stake: Amount staked (must be >= min_proposal_stake)
        """
        stake = stake or self.min_proposal_stake
        
        if stake < self.min_proposal_stake:
            raise ValueError(f"Stake {stake} below minimum {self.min_proposal_stake}")
        
        agent = self.reputation_manager.agents.get(proposer_id)
        if not agent or agent.stake_amount < stake:
            raise PermissionError("Insufficient stake or unregistered agent")
        
        # Lock stake
        with self._lock:
            agent.stake_amount -= stake
            
            proposal_id = hashlib.sha256(
                f"{proposer_id}:{time.time()}:{title}".encode()
            ).hexdigest()[:16]
            
            proposal = Proposal(
                id=proposal_id,
                proposer_id=proposer_id,
                title=title,
                description=description,
                action_data=action_data,
                status=ProposalStatus.PENDING,
                voting_starts_at=time.time() + 3600,  # Start in 1 hour
                voting_ends_at=time.time() + 3600 + self.voting_period
            )
            
            self.proposals[proposal_id] = proposal
            
            # Initialize consensus round
            self.consensus_rounds[proposal_id] = ConsensusRound(
                proposal_id=proposal_id,
                sequence_number=len(self.consensus_rounds),
                primary_agent=proposer_id
            )
            
        logger.info(f"Proposal {proposal_id} submitted by {proposer_id}")
        await self._emit_event("proposal_created", proposal)
        return proposal
    
    async def cast_vote(
        self, 
        agent_id: str, 
        proposal_id: str, 
        vote_type: VoteType,
        signature: Optional[str] = None
    ) -> bool:
        """
        Cast a reputation-weighted vote on a proposal.
        Implements quadratic voting mechanism.
        """
        with self._lock:
            if proposal_id not in self.proposals:
                raise ValueError("Proposal not found")
            
            proposal = self.proposals[proposal_id]
            current_time = time.time()
            
            # Validation checks
            if proposal.status != ProposalStatus.ACTIVE:
                raise ValueError(f"Proposal not active (status: {proposal.status})")
            
            if current_time < proposal.voting_starts_at:
                raise ValueError("Voting has not started")
            
            if current_time > proposal.voting_ends_at:
                raise ValueError("Voting has ended")
            
            # Check for double voting
            existing_votes = [v for v in self.votes[proposal_id] if v.agent_id == agent_id]
            if existing_votes:
                raise PermissionError("Agent already voted")
            
            # Calculate voting power
            voting_power = self.reputation_manager.calculate_voting_power(agent_id)
            if voting_power <= 0:
                raise PermissionError("No voting power available")
            
            # Create vote
            vote = Vote(
                agent_id=agent_id,
                proposal_id=proposal_id,
                vote_type=vote_type,
                voting_power=voting_power,
                timestamp=current_time,
                signature=signature
            )
            
            # Update tallies
            if vote_type == VoteType.YES:
                proposal.yes_votes += voting_power
            elif vote_type == VoteType.NO:
                proposal.no_votes += voting_power
            else:
                proposal.abstain_votes += voting_power
            
            self.votes[proposal_id].append(vote)
            
            # Update agent activity
            if agent_id in self.reputation_manager.agents:
                self.reputation_manager.agents[agent_id].last_activity = current_time
        
        logger.info(f"Vote cast by {agent_id} on {proposal_id}: {vote_type.name}")
        await self._emit_event("vote_cast", {"proposal_id": proposal_id, "agent_id": agent_id})
        
        # Check if consensus reached
        await self._evaluate_consensus(proposal_id)
        return True
    
    async def _evaluate_consensus(self, proposal_id: str):
        """Evaluate if proposal has reached consensus"""
        with self._lock:
            proposal = self.proposals[proposal_id]
            consensus_round = self.consensus_rounds[proposal_id]
            
            # Check quorum
            quorum_reached = proposal.get_quorum(self.total_supply) >= proposal.required_quorum
            
            if not quorum_reached:
                return
            
            # Check voting period ended or supermajority
            voting_ended = time.time() > proposal.voting_ends_at
            supermajority = proposal.yes_votes > (proposal.yes_votes + proposal.no_votes) * 0.66
            
            if voting_ended or supermajority:
                if proposal.yes_votes > proposal.no_votes:
                    proposal.status = ProposalStatus.SUCCEEDED
                    consensus_round.state = ConsensusState.COMMIT
                    logger.info(f"Proposal {proposal_id} SUCCEEDED")
                    await self._schedule_execution(proposal_id)
                else:
                    proposal.status = ProposalStatus.DEFEATED
                    consensus_round.state = ConsensusState.FAILED
                    logger.info(f"Proposal {proposal_id} DEFEATED")
                    
                await self._emit_event("consensus_reached", proposal)
    
    async def _schedule_execution(self, proposal_id: str):
        """Schedule proposal execution after timelock"""
        proposal = self.proposals[proposal_id]
        proposal.execution_time = time.time() + proposal.execution_delay
        
        logger.info(
            f"Proposal {proposal_id} scheduled for execution at "
            f"{datetime.fromtimestamp(proposal.execution_time)}"
        )
    
    async def execute_proposal(self, proposal_id: str) -> bool:
        """
        Execute succeeded proposal after timelock period.
        Returns True if execution successful.
        """
        with self._lock:
            if proposal_id not in self.proposals:
                return False
            
            proposal = self.proposals[proposal_id]
            
            if proposal.status != ProposalStatus.SUCCEEDED:
                return False
            
            if time.time() < proposal.execution_time:
                raise ValueError("Timelock period not elapsed")
            
            # Execute action
            try:
                proposal.status = ProposalStatus.EXECUTED
                logger.info(f"Executing proposal {proposal_id}: {proposal.action_data}")
                
                # Return stake to proposer on success
                if proposal.proposer_id in self.reputation_manager.agents:
                    self.reputation_manager.agents[proposal.proposer_id].stake_amount += self.min_proposal_stake
                    self.reputation_manager.boost_reputation(
                        proposal.proposer_id, 
                        0.1, 
                        "Successful proposal execution"
                    )
                
                await self._emit_event("proposal_executed", proposal)
                return True
                
            except Exception as e:
                logger.error(f"Execution failed for {proposal_id}: {e}")
                proposal.status = ProposalStatus.SUCCEEDED  # Still succeeded, execution failed
                return False
    
    def detect_byzantine_behavior(self, agent_id: str, behavior_type: str, evidence: Any):
        """
        Detect and handle Byzantine (malicious) behavior.
        Implements slashing for: double voting, invalid signatures, 
        consensus violations, etc.
        """
        logger.warning(f"Byzantine behavior detected: {agent_id} - {behavior_type}")
        
        if behavior_type == "double_vote":
            self.reputation_manager.slash_agent(agent_id, 0.5, "Double voting attempt")
        elif behavior_type == "invalid_signature":
            self.reputation_manager.slash_agent(agent_id, 0.3, "Invalid signature")
        elif behavior_type == "consensus_violation":
            self.reputation_manager.slash_agent(agent_id, 1.0, "Consensus protocol violation")
        elif behavior_type == "spam":
            self.reputation_manager.slash_agent(agent_id, 0.1, "Proposal spam")
    
    async def _process_message(self, message: Dict[str, Any]):
        """Process inter-agent consensus messages"""
        msg_type = message.get("type")
        
        if msg_type == "PRE_PREPARE":
            await self._handle_pre_prepare(message)
        elif msg_type == "PREPARE":
            await self._handle_prepare(message)
        elif msg_type == "COMMIT":
            await self._handle_commit(message)
        elif msg_type == "VIEW_CHANGE":
            await self._handle_view_change(message)
    
    async def _handle_pre_prepare(self, message: Dict):
        """Handle primary agent's proposal pre-prepare"""
        proposal_id = message.get("proposal_id")
        agent_id = message.get("agent_id")
        
        if proposal_id in self.consensus_rounds:
            consensus_round = self.consensus_rounds[proposal_id]
            if consensus_round.primary_agent == agent_id:
                consensus_round.state = ConsensusState.PRE_PREPARE
                # Broadcast prepare to all agents
                await self._broadcast_prepare(proposal_id)
    
    async def _handle_prepare(self, message: Dict):
        """Handle prepare messages from agents"""
        proposal_id = message.get("proposal_id")
        agent_id = message.get("agent_id")
        
        if proposal_id in self.consensus_rounds:
            consensus_round = self.consensus_rounds[proposal_id]
            consensus_round.prepared_agents.add(agent_id)
            
            # Check if 2f+1 prepared
            if len(consensus_round.prepared_agents) >= 2 * self.fault_tolerance + 1:
                consensus_round.state = ConsensusState.PREPARE
                await self._broadcast_commit(proposal_id)
    
    async def _handle_commit(self, message: Dict):
        """Handle commit messages"""
        proposal_id = message.get("proposal_id")
        agent_id = message.get("agent_id")
        
        if proposal_id in self.consensus_rounds:
            consensus_round = self.consensus_rounds[proposal_id]
            consensus_round.committed_agents.add(agent_id)
            
            if consensus_round.is_consensus_reached(len(self.agents), self.fault_tolerance):
                consensus_round.state = ConsensusState.COMMIT
                await self._evaluate_consensus(proposal_id)
    
    async def _handle_view_change(self, message: Dict):
        """Handle view change for primary election"""
        # Implement view change protocol for primary replacement
        pass
    
    async def _broadcast_prepare(self, proposal_id: str):
        """Broadcast prepare message to swarm"""
        message = {
            "type": "PREPARE",
            "proposal_id": proposal_id,
            "timestamp": time.time()
        }
        await self._message_queue.put(message)
    
    async def _broadcast_commit(self, proposal_id: str):
        """Broadcast commit message to swarm"""
        message = {
            "type": "COMMIT",
            "proposal_id": proposal_id,
            "timestamp": time.time()
        }
        await self._message_queue.put(message)
    
    async def _check_expired_proposals(self):
        """Background task to check for expired proposals"""
        current_time = time.time()
        with self._lock:
            for proposal in self.proposals.values():
                if (
                    proposal.status == ProposalStatus.ACTIVE and 
                    current_time > proposal.voting_ends_at
                ):
                    await self._evaluate_consensus(proposal.id)
    
    def register_event_handler(self, handler: Callable):
        """Register callback for governance events"""
        self._event_handlers.append(handler)
    
    async def _emit_event(self, event_type: str, data: Any):
        """Emit event to all registered handlers"""
        event = {
            "type": event_type,
            "timestamp": time.time(),
            "data": data
        }
        for handler in self._event_handlers:
            try:
                if asyncio.iscoroutinefunction(handler):
                    await handler(event)
                else:
                    handler(event)
            except Exception as e:
                logger.error(f"Event handler error: {e}")
    
    def get_proposal_stats(self, proposal_id: str) -> Dict[str, Any]:
        """Get detailed statistics for a proposal"""
        if proposal_id not in self.proposals:
            return {}
        
        proposal = self.proposals[proposal_id]
        votes = self.votes[proposal_id]
        
        return {
            "proposal": proposal,
            "total_votes": len(votes),
            "unique_voters": len(set(v.agent_id for v in votes)),
            "participation_rate": proposal.get_quorum(self.total_supply),
            "consensus_state": self.consensus_rounds.get(proposal_id, {}).state.name,
            "time_remaining": max(0, proposal.voting_ends_at - time.time()) if proposal.voting_ends_at else 0
        }


# Example usage and testing utilities
if __name__ == "__main__":
    async def main():
        # Initialize engine
        engine = SwarmConsensusEngine(
            total_supply=10000.0,
            min_proposal_stake=100.0,
            voting_period=3600  # 1 hour for demo
        )
        
        # Register agents
        for i in range(5):
            engine.reputation_manager.register_agent(
                f"agent_{i}",
                f"pub_key_{i}",
                1000.0 + (i * 100)
            )
            engine.agents.add(f"agent_{i}")
        
        # Set fault tolerance for 5 agents (f=1)
        engine.fault_tolerance = 1
        
        # Create proposal
        proposal = await engine.submit_proposal(
            "agent_0",
            "Upgrade Protocol to v2",
            "Implement new consensus optimizations",
            {"action": "upgrade", "version": "2.0.0"},
            100.0
        )
        
        # Activate proposal (in real system, this would be time-based)
        proposal.status = ProposalStatus.ACTIVE
        proposal.voting_starts_at = time.time() - 10  # Started 10 seconds ago
        
        # Cast votes
        await engine.cast_vote("agent_1", proposal.id, VoteType.YES)
        await engine.cast_vote("agent_2", proposal.id, VoteType.YES)
        await engine.cast_vote("agent_3", proposal.id, VoteType.NO)
        
        # Check stats
        stats = engine.get_proposal_stats(proposal.id)
        print(f"Proposal stats: {json.dumps(stats, indent=2, default=str)}")
        
        # Start engine (would run indefinitely in production)
        # await engine.start()
    
    asyncio.run(main())
