import openai
from typing import Dict, List, Optional
import ast
import re

class DevCoach:
    def __init__(self, api_key: str):
        self.api_key = api_key
        openai.api_key = api_key

    def analyze_code(self, code: str) -> Dict[str, List[str]]:
        """Analyzes code and provides intelligent feedback on multiple dimensions."""
        feedback = {
            'best_practices': [],
            'security': [],
            'performance': [],
            'readability': []
        }

        # Static Analysis
        try:
            tree = ast.parse(code)
            feedback.update(self._analyze_ast(tree))
        except SyntaxError:
            feedback['readability'].append('Code contains syntax errors')

        # AI-Powered Analysis
        ai_feedback = self._get_ai_feedback(code)
        self._merge_feedback(feedback, ai_feedback)

        return feedback

    def _analyze_ast(self, tree: ast.AST) -> Dict[str, List[str]]:
        """Performs static code analysis using AST."""
        feedback = {
            'best_practices': [],
            'security': [],
            'performance': [],
            'readability': []
        }

        # Check for common anti-patterns
        for node in ast.walk(tree):
            if isinstance(node, ast.Except) and isinstance(node.type, ast.Name) and node.type.id == 'Exception':
                feedback['best_practices'].append('Avoid bare except clauses - catch specific exceptions')
            
            if isinstance(node, ast.Global):
                feedback['best_practices'].append('Consider avoiding global variables for better code maintainability')

            if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == 'eval':
                feedback['security'].append('Avoid using eval() as it can be a security risk')

        return feedback

    def _get_ai_feedback(self, code: str) -> Dict[str, List[str]]:
        """Gets AI-powered feedback using OpenAI's API."""
        prompt = f"""Analyze this Python code and provide specific feedback in these categories:
        - Best practices
        - Security considerations
        - Performance optimization
        - Code readability

Code:
{code}

Provide concise, actionable feedback points."""

        try:
            response = openai.ChatCompletion.create(
                model="gpt-4",
                messages=[
                    {"role": "system", "content": "You are an expert code reviewer. Provide specific, actionable feedback."},
                    {"role": "user", "content": prompt}
                ]
            )

            feedback = self._parse_ai_response(response.choices[0].message['content'])
            return feedback

        except Exception as e:
            return {
                'best_practices': [f'AI feedback generation failed: {str(e)}'],
                'security': [],
                'performance': [],
                'readability': []
            }

    def _parse_ai_response(self, response: str) -> Dict[str, List[str]]:
        """Parses AI response into structured feedback."""
        categories = {
            'best_practices': [],
            'security': [],
            'performance': [],
            'readability': []
        }

        current_category = None
        for line in response.split('\n'):
            line = line.strip()
            if not line:
                continue

            for category in categories.keys():
                if category.lower() in line.lower():
                    current_category = category
                    break

            if current_category and line.startswith('-'):
                categories[current_category].append(line[1:].strip())

        return categories

    def _merge_feedback(self, base_feedback: Dict[str, List[str]], new_feedback: Dict[str, List[str]]):
        """Merges new feedback into base feedback, avoiding duplicates."""
        for category in base_feedback:
            if category in new_feedback:
                existing_feedback = set(base_feedback[category])
                for item in new_feedback[category]:
                    if item not in existing_feedback:
                        base_feedback[category].append(item)

    def suggest_improvements(self, code: str) -> str:
        """Generates specific code improvement suggestions."""
        feedback = self.analyze_code(code)
        
        suggestions = ["Code Review Feedback:"]
        for category, items in feedback.items():
            if items:
                suggestions.append(f"\n{category.title()}:")
                for item in items:
                    suggestions.append(f"- {item}")

        return '\n'.join(suggestions)
