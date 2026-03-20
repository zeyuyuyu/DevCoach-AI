"""DevCoach core functionality for analyzing and improving code."""

from dataclasses import dataclass
from typing import List, Dict, Optional
import ast
import re

@dataclass
class CodeSuggestion:
    """Represents a specific suggestion for code improvement."""
    line_number: int
    suggestion: str
    severity: str  # 'high', 'medium', 'low'
    category: str  # 'style', 'performance', 'security', 'maintainability'
    original_code: str
    improved_code: Optional[str] = None

class CodeAnalyzer:
    """Core analyzer for providing intelligent code improvement suggestions."""

    def __init__(self):
        self.patterns = {
            'security': [
                (r'eval\(', 'Avoid using eval() as it can execute arbitrary code'),
                (r'exec\(', 'Avoid using exec() for security reasons'),
                (r'(?<!\w)input\(', 'Consider validating user input for security')
            ],
            'performance': [
                (r'for\s+\w+\s+in\s+range\(len\(', 'Use enumerate() instead of range(len())'),
                (r'\.\w+\(\)\s*\.\w+\(\)', 'Chain method calls may indicate opportunity for optimization')
            ],
            'style': [
                (r'\s{2,}#', 'Maintain single space before inline comments'),
                (r'(?<!\w)print\(', 'Consider using logging for better debugging')
            ]
        }

    def analyze_code(self, code: str) -> List[CodeSuggestion]:
        """Analyze code and return a list of suggestions for improvement."""
        suggestions = []
        lines = code.split('\n')

        # Basic pattern matching
        for line_num, line in enumerate(lines, 1):
            for category, patterns in self.patterns.items():
                for pattern, message in patterns:
                    if re.search(pattern, line):
                        suggestions.append(
                            CodeSuggestion(
                                line_number=line_num,
                                suggestion=message,
                                severity='medium',
                                category=category,
                                original_code=line.strip()
                            )
                        )

        # AST-based analysis
        try:
            tree = ast.parse(code)
            suggestions.extend(self._analyze_ast(tree, lines))
        except SyntaxError:
            pass  # Skip AST analysis for invalid syntax

        return suggestions

    def _analyze_ast(self, tree: ast.AST, lines: List[str]) -> List[CodeSuggestion]:
        """Perform deeper analysis using AST."""
        suggestions = []
        for node in ast.walk(tree):
            # Check for complex functions
            if isinstance(node, ast.FunctionDef):
                if len(node.body) > 20:
                    suggestions.append(
                        CodeSuggestion(
                            line_number=node.lineno,
                            suggestion='Consider breaking down complex function into smaller ones',
                            severity='high',
                            category='maintainability',
                            original_code=lines[node.lineno-1].strip()
                        )
                    )

            # Check for nested loops
            if isinstance(node, (ast.For, ast.While)):
                for child in ast.walk(node):
                    if isinstance(child, (ast.For, ast.While)) and child is not node:
                        suggestions.append(
                            CodeSuggestion(
                                line_number=child.lineno,
                                suggestion='Nested loops detected. Consider refactoring for better performance',
                                severity='medium',
                                category='performance',
                                original_code=lines[child.lineno-1].strip()
                            )
                        )
                        break

        return suggestions

    def suggest_improvements(self, code: str) -> Dict[str, List[CodeSuggestion]]:
        """Analyze code and return categorized suggestions."""
        suggestions = self.analyze_code(code)
        categorized = {}
        
        for suggestion in suggestions:
            if suggestion.category not in categorized:
                categorized[suggestion.category] = []
            categorized[suggestion.category].append(suggestion)

        return categorized
