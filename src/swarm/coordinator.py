# src/swarm/coordinator.py
import logging
import time
import random
from typing import List, Tuple

class SwarmCoordinator:
    """Coordinates the behavior of a swarm of autonomous agents."""
    
    def __init__(self, num_agents: int, swarm_size_target: int):
        self.num_agents = num_agents
        self.swarm_size_target = swarm_size_target
        self.agents = [Agent(i) for i in range(num_agents)]
        self.task_queue = []
        self.logger = logging.getLogger(__name__)
        
    def assign_tasks(self, tasks: List[Tuple[str, float]]) -> None:
        """Assigns tasks to the swarm of agents."""
        self.task_queue.extend(tasks)
        self.logger.info(f'Assigned {len(tasks)} tasks to the swarm.')
        
    def coordinate_swarm(self) -> None:
        """Coordinates the behavior of the swarm of agents."""
        while True:
            if len(self.agents) < self.swarm_size_target:
                self.spawn_new_agent()
            elif len(self.agents) > self.swarm_size_target:
                self.retire_agent()
            
            for agent in self.agents:
                if not agent.is_busy():
                    if self.task_queue:
                        task = self.task_queue.pop(0)
                        agent.execute_task(task)
                    else:
                        agent.idle()
            
            time.sleep(1)
            
    def spawn_new_agent(self) -> None:
        """Spawns a new agent and adds it to the swarm."""
        new_agent = Agent(len(self.agents))
        self.agents.append(new_agent)
        self.logger.info(f'Spawned new agent {new_agent.id}.')
        
    def retire_agent(self) -> None:
        """Retires an agent from the swarm."""
        agent_to_retire = random.choice(self.agents)
        self.agents.remove(agent_to_retire)
        self.logger.info(f'Retired agent {agent_to_retire.id}.')
        
        
class Agent:
    """Represents an autonomous agent in the swarm."""
    
    def __init__(self, agent_id: int):
        self.id = agent_id
        self.is_busy = False
        self.current_task = None
        
    def execute_task(self, task: Tuple[str, float]) -> None:
        """Executes a task assigned by the SwarmCoordinator."""
        self.is_busy = True
        self.current_task = task
        # Perform the task logic here
        time.sleep(task[1])
        self.is_busy = False
        self.current_task = None
        
    def idle(self) -> None:
        """Sets the agent to an idle state."""
        self.is_busy = False
        self.current_task = None
