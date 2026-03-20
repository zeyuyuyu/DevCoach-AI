"""DevCoach AI core functionality for code review and improvement suggestions."""

import ast
import typing
from dataclasses import dataclass
from enum import Enum

class CodeIssueType(Enum):
    STYLE = "style"
    COMPLEXITY = "complexity" 
    SECURITY = "security"
    PERFORMANCE = "performance"
    MAINTAINABILITY = "maintainability"

@dataclass
class CodeIssue:
    """Represents a detected code issue with location and suggested fix."""
    issue_type: CodeIssueType
    line_number: int
    message: str
    suggestion: str

class CodeAnalyzer:
    """Analyzes Python code for potential improvements and best practices."""

    def __init__(self):
        self.issues: typing.List[CodeIssue] = []

    def analyze_code(self, code: str) -> typing.List[CodeIssue]:
        """Analyze provided code and return list of detected issues."""
        self.issues = []
        try:
            tree = ast.parse(code)
            self._check_complexity(tree)
            self._check_naming_conventions(tree)
            self._check_security_patterns(tree)
            return self.issues
        except SyntaxError:
            self.issues.append(
                CodeIssue(
                    CodeIssueType.STYLE,
                    0,
                    "Invalid Python syntax",
                    "Please fix syntax errors before analysis"
                )
            )
            return self.issues

    def _check_complexity(self, tree: ast.AST) -> None:
        """Analyze code complexity metrics."""
        for node in ast.walk(tree):
            if isinstance(node, ast.FunctionDef):
                if len(node.body) > 20:
                    self.issues.append(
                        CodeIssue(
                            CodeIssueType.COMPLEXITY,
                            node.lineno,
                            f"Function '{node.name}' is too long",
                            "Consider breaking down into smaller functions"
                        )
                    )

    def _check_naming_conventions(self, tree: ast.AST) -> None:
        """Check Python naming convention compliance."""
        for node in ast.walk(tree):
            if isinstance(node, ast.ClassDef) and not node.name[0].isupper():
                self.issues.append(
                    CodeIssue(
                        CodeIssueType.STYLE,
                        node.lineno,
                        f"Class '{node.name}' should use CapWords convention",
                        f"Rename to '{node.name[0].upper() + node.name[1:]}'"
                    )
                )

    def _check_security_patterns(self, tree: ast.AST) -> None:
        """Identify potential security issues."""
        for node in ast.walk(tree):
            if isinstance(node, ast.Call):
                if getattr(node.func, 'id', '') == 'eval':
                    self.issues.append(
                        CodeIssue(
                            CodeIssueType.SECURITY,
                            node.lineno,
                            "Use of eval() is potentially dangerous",
                            "Consider using ast.literal_eval() or json.loads()"
                        )
                    )

class DevCoach:
    """Main interface for the DevCoach AI code improvement system."""

    def __init__(self):
        self.analyzer = CodeAnalyzer()

    def review_code(self, code: str) -> typing.List[dict]:
        """Review code and provide improvement suggestions.
        
        Args:
            code: String containing Python source code
            
        Returns:
            List of dictionaries containing issue details
        """
        issues = self.analyzer.analyze_code(code)
        return [
            {
                "type": issue.issue_type.value,
                "line": issue.line_number,
                "message": issue.message,
                "suggestion": issue.suggestion
            }
            for issue in issues
        ]
