"""
Decentralized Governance Consensus Engine for Swarm Intelligence Orchestrator.

Implements Byzantine Fault Tolerant consensus mechanisms for distributed
agent decision making, proposal voting, and governance rule enforcement.
Supports PBFT, Proof-of-Stake, and Reputation-Weighted algorithms.
"""

import asyncio
import hashlib
import json
import logging
import time
import uuid
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from enum import Enum, auto
from typing import Dict, List, Optional, Set, Callable, Any, Union
from collections import defaultdict
import secrets

try:
    from pydantic import BaseModel, Field, validator
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import padding, rsa
    from cryptography.exceptions import InvalidSignature
except ImportError:
    raise ImportError("Required dependencies: pip install pydantic cryptography")

# Configure module-level logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class ProposalStatus(str, Enum):
    """Lifecycle states for governance proposals."""
    PENDING = "pending"
    ACTIVE = "active"
    PASSED = "passed"
    REJECTED = "rejected"
    EXPIRED = "expired"
    EXECUTED = "executed"


class VoteType(str, Enum):
    """Voting options for agents."""
    YES = "yes"
    NO = "no"
    ABSTAIN = "abstain"


class ConsensusAlgorithm(str, Enum):
    """Supported consensus mechanisms."""
    PBFT = "practical_byzantine_fault_tolerance"
    RAFT = "raft"
    POS = "proof_of_stake"
    REPUTATION = "reputation_weighted"


class GovernanceError(Exception):
    """Base exception for governance operation failures."""
    pass


class QuorumNotReachedError(GovernanceError):
    """Raised when voting quorum is not achieved."""
    pass


class InvalidSignatureError(GovernanceError):
    """Raised when vote signature verification fails."""
    pass


class ProposalExpiredError(GovernanceError):
    """Raised when operating on an expired proposal."""
    pass


class AgentReputation(BaseModel):
    """Reputation and stake tracking for swarm agents."""
    agent_id: str
    score: float = Field(default=10.0, ge=0.0, le=100.0, description="Reputation score 0-100")
    stake_amount: float = Field(default=0.0, ge=0.0, description="Staked tokens/resources")
    successful_proposals: int = Field(default=0, ge=0)
    failed_proposals: int = Field(default=0, ge=0)
    voting_power_multiplier: float = Field(default=1.0, ge=0.1, description="Bonus multiplier")
    last_updated: datetime = Field(default_factory=datetime.utcnow)
    
    class Config:
        json_encoders = {datetime: lambda v: v.isoformat()}


class Proposal(BaseModel):
    """Governance proposal with validation and state management."""
    id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    proposer_id: str
    title: str = Field(..., min_length=5, max_length=200)
    description: str = Field(..., min_length=20)
    action: Dict[str, Any] = Field(..., description="Executable action payload")
    status: ProposalStatus = ProposalStatus.PENDING
    created_at: datetime = Field(default_factory=datetime.utcnow)
    expires_at: datetime
    min_quorum: float = Field(default=0.51, ge=0.0, le=1.0, description="Minimum participation ratio")
    required_majority: float = Field(default=0.66, ge=0.5, le=1.0, description="Required yes votes ratio")
    execution_delay: int = Field(default=86400, ge=0, description="Seconds before execution after passing")
    
    # Vote tracking
    votes: Dict[str, 'Vote'] = Field(default_factory=dict)
    vote_weights: Dict[VoteType, float] = Field(default_factory=lambda: defaultdict(float))
    
    @validator('expires_at')
    def validate_expiration(cls, v, values):
        if 'created_at' in values and v <= values['created_at']:
            raise ValueError('Expiration must be after creation time')
        return v
    
    def is_expired(self) -> bool:
        """Check if proposal voting period has ended."""
        return datetime.utcnow() > self.expires_at
    
    def get_total_weight(self) -> float:
        """Sum of all vote weights."""
        return sum(self.vote_weights.values())
    
    def get_yes_ratio(self) -> float:
        """Percentage of yes votes by weight."""
        total = self.get_total_weight()
        if total == 0:
            return 0.0
        return self.vote_weights[VoteType.YES] / total
    
    def get_participation_rate(self, total_eligible_weight: float) -> float:
        """Current participation vs eligible voters."""
        if total_eligible_weight == 0:
            return 0.0
        return self.get_total_weight() / total_eligible_weight


class Vote(BaseModel):
    """Cryptographically verifiable vote record."""
    voter_id: str
    proposal_id: str
    vote_type: VoteType
    weight: float = Field(..., gt=0)
    timestamp: datetime = Field(default_factory=datetime.utcnow)
    signature: Optional[str] = None  # Hex-encoded ECDSA/RSA signature
    nonce: str = Field(default_factory=lambda: secrets.token_hex(16))
    
    def generate_payload(self) -> str:
        """Generate deterministic signable payload."""
        data = {
            "voter_id": self.voter_id,
            "proposal_id": self.proposal_id,
            "vote_type": self.vote_type,
            "weight": round(self.weight, 8),
            "nonce": self.nonce
        }
        return json.dumps(data, sort_keys=True, separators=(',', ':'))
    
    def compute_hash(self) -> str:
        """Compute unique vote hash for blockchain anchoring."""
        return hashlib.sha256(self.generate_payload().encode()).hexdigest()


class ConsensusStrategy(ABC):
    """Abstract strategy for consensus evaluation."""
    
    @abstractmethod
    async def evaluate_consensus(self, proposal: Proposal, 
                                eligible_voters: Dict[str, AgentReputation]) -> bool:
        """Determine if consensus has been reached for proposal."""
        pass
    
    @abstractmethod
    def calculate_weight(self, agent: AgentReputation, 
                        algorithm: ConsensusAlgorithm) -> float:
        """Calculate voting weight for an agent based on strategy."""
        pass


class PBFTStrategy(ConsensusStrategy):
    """
    Practical Byzantine Fault Tolerance implementation.
    Tolerates f faulty nodes among 3f+1 total nodes.
    """
    
    def __init__(self, max_faulty_nodes: int = 1):
        self.f = max_faulty_nodes
        self.min_nodes = 3 * max_faulty_nodes + 1
    
    async def evaluate_consensus(self, proposal: Proposal, 
                                eligible_voters: Dict[str, AgentReputation]) -> bool:
        total_nodes = len(eligible_voters)
        if total_nodes < self.min_nodes:
            logger.warning(f"PBFT: Insufficient nodes ({total_nodes} < {self.min_nodes})")
            return False
        
        # PBFT requires 2f+1 matching votes for consensus
        required_matches = 2 * self.f + 1
        yes_votes = sum(1 for v in proposal.votes.values() if v.vote_type == VoteType.YES)
        
        if yes_votes >= required_matches:
            logger.info(f"PBFT consensus reached: {yes_votes} >= {required_matches} votes")
            return True
        return False
    
    def calculate_weight(self, agent: AgentReputation, 
                        algorithm: ConsensusAlgorithm) -> float:
        # PBFT uses equal weighting (one node, one vote)
        return 1.0


class ReputationWeightedStrategy(ConsensusStrategy):
    """
    Hybrid reputation and stake-based voting power.
    Resistant to Sybil attacks via stake requirements.
    """
    
    def __init__(self, reputation_coefficient: float = 0.6, 
                 stake_coefficient: float = 0.4,
                 min_stake_for_reputation: float = 1.0):
        self.reputation_coefficient = reputation_coefficient
        self.stake_coefficient = stake_coefficient
        self.min_stake = min_stake_for_reputation
    
    async def evaluate_consensus(self, proposal: Proposal,
                                eligible_voters: Dict[str, AgentReputation]) -> bool:
        # Calculate total eligible weight
        total_eligible = sum(
            self.calculate_weight(a, ConsensusAlgorithm.REPUTATION) 
            for a in eligible_voters.values()
        )
        
        if total_eligible == 0:
            return False
        
        current_participation = proposal.get_participation_rate(total_eligible)
        yes_ratio = proposal.get_yes_ratio()
        
        quorum_met = current_participation >= proposal.min_quorum
        majority_met = yes_ratio >= proposal.required_majority
        
        logger.debug(f"Proposal {proposal.id}: participation={current_participation:.2%}, "
                    f"yes_ratio={yes_ratio:.2%}, quorum={quorum_met}, majority={majority_met}")
        
        return quorum_met and majority_met
    
    def calculate_weight(self, agent: AgentReputation, 
                        algorithm: ConsensusAlgorithm) -> float:
        if algorithm == ConsensusAlgorithm.REPUTATION:
            # Weighted combination of reputation and stake
            rep_factor = (agent.score / 100.0) * self.reputation_coefficient
            stake_factor = min(agent.stake_amount / 1000.0, 5.0) * self.stake_coefficient
            base_weight = (rep_factor + stake_factor) * agent.voting_power_multiplier
            return max(base_weight, 0.01)  # Minimum weight to prevent zero
        
        elif algorithm == ConsensusAlgorithm.POS:
            return max(agent.stake_amount, 0.01)
        
        return 1.0


class CryptographicVerifier:
    """RSA-based cryptographic verification for vote authenticity."""
    
    def __init__(self):
        self.public_keys: Dict[str, rsa.RSAPublicKey] = {}
        self._lock = asyncio.Lock()
    
    async def register_agent_key(self, agent_id: str, public_key_pem: str):
        """Register an agent's public key for verification."""
        async with self._lock:
            try:
                public_key = serialization.load_pem_public_key(
                    public_key_pem.encode()
                )
                if not isinstance(public_key, rsa.RSAPublicKey):
                    raise ValueError("Only RSA keys supported")
                self.public_keys[agent_id] = public_key
                logger.info(f"Registered cryptographic key for agent {agent_id}")
            except Exception as e:
                raise ValueError(f"Invalid public key for {agent_id}: {e}")
    
    async def verify_vote(self, vote: Vote) -> bool:
        """Verify vote signature authenticity."""
        async with self._lock:
            if vote.voter_id not in self.public_keys:
                logger.error(f"No public key registered for {vote.voter_id}")
                return False
            
            if not vote.signature:
                logger.error(f"Missing signature from {vote.voter_id}")
                return False
            
            try:
                public_key = self.public_keys[vote.voter_id]
                payload = vote.generate_payload().encode()
                signature = bytes.fromhex(vote.signature)
                
                public_key.verify(
                    signature,
                    payload,
                    padding.PSS(
                        mgf=padding.MGF1(hashes.SHA256()),
                        salt_length=padding.PSS.MAX_LENGTH
                    ),
                    hashes.SHA256()
                )
                return True
            except InvalidSignature:
                logger.warning(f"Invalid signature for vote from {vote.voter_id}")
                return False
            except Exception as e:
                logger.error(f"Verification error: {e}")
                return False


class ConsensusEngine:
    """
    Core engine for decentralized governance and Byzantine consensus.
    
    Features:
    - Multi-algorithm consensus support (PBFT, Reputation, PoS)
    - Cryptographic vote verification
    - Async proposal lifecycle management
    - Reputation-based Sybil resistance
    - Event-driven architecture for Swarm integration
    """
    
    def __init__(self, 
                 algorithm: ConsensusAlgorithm = ConsensusAlgorithm.REPUTATION,
                 strategy: Optional[ConsensusStrategy] = None,
                 enable_crypto: bool = True,
                 auto_execution: bool = True):
        self.algorithm = algorithm
        self.strategy = strategy or self._get_default_strategy(algorithm)
        self.crypto = CryptographicVerifier() if enable_crypto else None
        self.auto_execution = auto_execution
        
        # State storage
        self.proposals: Dict[str, Proposal] = {}
        self.agents: Dict[str, AgentReputation] = {}
        self.vote_history: List[Vote] = []
        
        # Event subscribers
        self._event_callbacks: Dict[str, List[Callable]] = {
            'consensus_reached': [],
            'vote_cast': [],
            'proposal_expired': [],
            'proposal_executed': []
        }
        
        # Background task management
        self._maintenance_task: Optional[asyncio.Task] = None
        self._running = False
        self._shutdown_event = asyncio.Event()
    
    def _get_default_strategy(self, algorithm: ConsensusAlgorithm) -> ConsensusStrategy:
        if algorithm == ConsensusAlgorithm.PBFT:
            return PBFTStrategy()
        return ReputationWeightedStrategy()
    
    def subscribe(self, event: str, callback: Callable):
        """Subscribe to governance events."""
        if event in self._event_callbacks:
            self._event_callbacks[event].append(callback)
    
    async def emit(self, event: str, data: Any):
        """Emit event to all subscribers."""
        if event not in self._event_callbacks:
            return
        for callback in self._event_callbacks[event]:
            try:
                if asyncio.iscoroutinefunction(callback):
                    await callback(data)
                else:
                    callback(data)
            except Exception as e:
                logger.error(f"Event callback error ({event}): {e}")
    
    async def start(self):
        """Start background maintenance tasks."""
        self._running = True
        self._maintenance_task = asyncio.create_task(self._maintenance_loop())
        logger.info(f"ConsensusEngine started with {self.algorithm} algorithm")
    
    async def stop(self):
        """Graceful shutdown with cleanup."""
        self._running = False
        self._shutdown_event.set()
        if self._maintenance_task:
            self._maintenance_task.cancel()
            try:
                await self._maintenance_task
            except asyncio.CancelledError:
                pass
        logger.info("ConsensusEngine stopped")
    
    async def _maintenance_loop(self):
        """Background loop for expiration checks and finalizations."""
        while self._running:
            try:
                await self._process_expired_proposals()
                await asyncio.wait_for(
                    self._shutdown_event.wait(), 
                    timeout=30.0
                )
            except asyncio.TimeoutError:
                continue
            except Exception as e:
                logger.error(f"Maintenance error: {e}")
                await asyncio.sleep(5)
    
    async def _process_expired_proposals(self):
        """Mark expired proposals and trigger rejections."""
        now = datetime.utcnow()
        expired = []
        
        for proposal in self.proposals.values():
            if proposal.status == ProposalStatus.ACTIVE and proposal.is_expired():
                proposal.status = ProposalStatus.EXPIRED
                expired.append(proposal)
                
                # Penalize proposer for failed proposal
                if proposal.proposer_id in self.agents:
                    self.update_reputation(proposal.proposer_id, -2.0)
        
        for prop in expired:
            await self.emit('proposal_expired', prop)
    
    def register_agent(self, agent_id: str, 
                      public_key_pem: Optional[str] = None,
                      initial_reputation: float = 10.0,
                      stake: float = 0.0) -> AgentReputation:
        """
        Register an agent in the governance system.
        
        Args:
            agent_id: Unique identifier
            public_key_pem: RSA public key for vote verification
            initial_reputation: Starting reputation score
            stake: Initial stake amount
        """
        if agent_id in self.agents:
            raise ValueError(f"Agent {agent_id} already registered")
        
        agent = AgentReputation(
            agent_id=agent_id,
            score=initial_reputation,
            stake_amount=stake
        )
        self.agents[agent_id] = agent
        
        if public_key_pem and self.crypto:
            asyncio.create_task(
                self.crypto.register_agent_key(agent_id, public_key_pem)
            )
        
        logger.info(f"Registered agent {agent_id} (rep: {initial_reputation}, stake: {stake})")
        return agent
    
    def update_reputation(self, agent_id: str, delta: float):
        """Atomically update agent reputation with bounds checking."""
        if agent_id not in self.agents:
            raise KeyError(f"Agent {agent_id} not found")
        
        agent = self.agents[agent_id]
        old_score = agent.score
        agent.score = max(0.0, min(100.0, agent.score + delta))
        agent.last_updated = datetime.utcnow()
        
        logger.info(f"Reputation update: {agent_id} {old_score:.2f} -> {agent.score:.2f}")
    
    async def create_proposal(self, 
                             proposer_id: str,
                             title: str,
                             description: str,
                             action: Dict[str, Any],
                             duration_seconds: int = 604800,
                             min_quorum: float = 0.51,
                             required_majority: float = 0.66) -> Proposal:
        """
        Create a new governance proposal.
        
        Args:
            proposer_id: Agent ID creating the proposal
            title: Short descriptive title
            description: Detailed markdown description
            action: Dict with 'type' and 'payload' for execution
            duration_seconds: Voting window duration
            min_quorum: Minimum participation (0.0-1.0)
            required_majority: Required yes votes (0.5-1.0)
        """
        if proposer_id not in self.agents:
            raise KeyError(f"Proposer {proposer_id} not registered")
        
        if self.agents[proposer_id].score < 5.0:
            raise GovernanceError("Insufficient reputation to create proposal")
        
        now = datetime.utcnow()
        proposal = Proposal(
            proposer_id=proposer_id,
            title=title,
            description=description,
            action=action,
            created_at=now,
            expires_at=now + timedelta(seconds=duration_seconds),
            min_quorum=min_quorum,
            required_majority=required_majority
        )
        
        # Auto-activate if sufficient reputation
        if self.agents[proposer_id].score >= 20.0:
            proposal.status = ProposalStatus.ACTIVE
        
        self.proposals[proposal.id] = proposal
        logger.info(f"Created proposal {proposal.id} by {proposer_id}")
        return proposal
    
    async def cast_vote(self, 
                       voter_id: str,
                       proposal_id: str,
                       vote_type: VoteType,
                       signature: Optional[str] = None) -> Vote:
        """
        Cast a weighted vote on a proposal.
        
        Args:
            voter_id: Agent casting vote
            proposal_id: Target proposal
            vote_type: YES, NO, or ABSTAIN
            signature: RSA signature of vote payload (required if crypto enabled)
        """
        if voter_id not in self.agents:
            raise KeyError(f"Voter {voter_id} not registered")
        
        if proposal_id not in self.proposals:
            raise KeyError(f"Proposal {proposal_id} not found")
        
        proposal = self.proposals[proposal_id]
        
        if proposal.status != ProposalStatus.ACTIVE:
            raise GovernanceError(f"Proposal not active (status: {proposal.status})")
        
        if proposal.is_expired():
            raise ProposalExpiredError(f"Proposal {proposal_id} expired")
        
        if voter_id in proposal.votes:
            raise GovernanceError(f"Agent {voter_id} already voted")
        
        # Calculate voting power
        weight = self.strategy.calculate_weight(self.agents[voter_id], self.algorithm)
        
        vote = Vote(
            voter_id=voter_id,
            proposal_id=proposal_id,
            vote_type=vote_type,
            weight=weight,
            signature=signature
        )
        
        # Cryptographic verification
        if self.crypto:
            if not signature:
                raise InvalidSignatureError("Cryptographic signature required")
            if not await self.crypto.verify_vote(vote):
                raise InvalidSignatureError("Signature verification failed")
        
        # Record vote atomically
        proposal.votes[voter_id] = vote
        proposal.vote_weights[vote_type] += weight
        self.vote_history.append(vote)
        
        await self.emit('vote_cast', vote)
        logger.info(f"Vote recorded: {voter_id} -> {proposal_id} ({vote_type}, weight: {weight:.4f})")
        
        # Async consensus evaluation
        asyncio.create_task(self._evaluate_consensus(proposal))
        
        return vote
    
    async def _evaluate_consensus(self, proposal: Proposal):
        """Evaluate and finalize proposal if consensus reached."""
        if proposal.status != ProposalStatus.ACTIVE:
            return
        
        try:
            consensus_reached = await self.strategy.evaluate_consensus(
                proposal, self.agents
            )
            
            if consensus_reached:
                await self._finalize_proposal(proposal)
        except Exception as e:
            logger.error(f"Consensus evaluation error: {e}")
    
    async def _finalize_proposal(self, proposal: Proposal):
        """Finalize proposal and schedule execution if passed."""
        yes_ratio = proposal.get_yes_ratio()
        
        if yes_ratio >= proposal.required_majority:
            proposal.status = ProposalStatus.PASSED
            logger.info(f"Proposal {proposal.id} PASSED ({yes_ratio:.2%} yes)")
            
            # Reward proposer
            self.update_reputation(proposal.proposer_id, 5.0)
            self.agents[proposal.proposer_id].successful_proposals += 1
            
            await self.emit('consensus_reached', proposal)
            
            if self.auto_execution:
                asyncio.create_task(self._delayed_execution(proposal))
        else:
            proposal.status = ProposalStatus.REJECTED
            logger.info(f"Proposal {proposal.id} REJECTED ({yes_ratio:.2%} yes)")
            
            # Penalize proposer
            self.update_reputation(proposal.proposer_id, -5.0)
            self.agents[proposal.proposer_id].failed_proposals += 1
    
    async def _delayed_execution(self, proposal: Proposal):
        """Execute proposal action after delay period."""
        if proposal.execution_delay > 0:
            await asyncio.sleep(proposal.execution_delay)
        
        if proposal.status != ProposalStatus.PASSED:
            return
        
        proposal.status = ProposalStatus.EXECUTED
        logger.info(f"Executing proposal {proposal.id}: {proposal.action}")
        
        # Integration point with Swarm Orchestrator
        try:
            await self._execute_action(proposal.action)
            
            # Reward participating voters
            for vote in proposal.votes.values():
                if vote.vote_type == VoteType.YES:
                    self.update_reputation(vote.voter_id, 0.5)
                    
            await self.emit('proposal_executed', proposal)
        except Exception as e:
            logger.error(f"Execution failed for {proposal.id}: {e}")
            proposal.status = ProposalStatus.PASSED  # Revert to passed for retry
    
    async def _execute_action(self, action: Dict[str, Any]):
        """
        Execute governance action.
        Integrates with SwarmOrchestrator from swarm_orchestrator.py
        """
        action_type = action.get("type")
        payload = action.get("payload", {})
        
        # Placeholder for actual execution logic
        # In production, this would call:
        # await swarm_orchestrator.execute_governance_action(action_type, payload)
        logger.info(f"[EXECUTION] Type: {action_type}, Payload: {json.dumps(payload)}")
    
    def get_proposal_state(self, proposal_id: str) -> Dict[str, Any]:
        """Get comprehensive proposal state for API exposure."""
        if proposal_id not in self.proposals:
            raise KeyError(f"Proposal {proposal_id} not found")
        
        proposal = self.proposals[proposal_id]
        total_eligible = sum(
            self.strategy.calculate_weight(a, self.algorithm) 
            for a in self.agents.values()
        )
        
        return {
            "proposal": proposal.dict(),
            "metrics": {
                "participation_rate": proposal.get_participation_rate(total_eligible),
                "yes_ratio": proposal.get_yes_ratio(),
                "total_votes": len(proposal.votes),
                "total_weight": proposal.get_total_weight()
            },
            "voters": [
                {"agent_id": v.voter_id, "type": v.vote_type, "weight": v.weight}
                for v in proposal.votes.values()
            ],
            "can_execute": proposal.status == ProposalStatus.PASSED,
            "is_expired": proposal.is_expired()
        }
    
    def get_leaderboard(self, limit: int = 10) -> List[Dict[str, Any]]:
        """Get top agents by governance participation and reputation."""
        sorted_agents = sorted(
            self.agents.values(),
            key=lambda x: (x.score, x.successful_proposals),
            reverse=True
        )
        return [
            {
                "agent_id": a.agent_id,
                "reputation": a.score,
                "stake": a.stake_amount,
                "success_rate": (
                    a.successful_proposals / (a.successful_proposals + a.failed_proposals)
                    if (a.successful_proposals + a.failed_proposals) > 0 else 0
                )
            }
            for a in sorted_agents[:limit]
        ]


# Factory function for easy instantiation
async def create_consensus_engine(
    algorithm: ConsensusAlgorithm = ConsensusAlgorithm.REPUTATION,
    **kwargs
) -> ConsensusEngine:
    """Factory for creating configured ConsensusEngine instances."""
    engine = ConsensusEngine(algorithm=algorithm, **kwargs)
    await engine.start()
    return engine
