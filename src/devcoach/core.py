"""DevCoach AI - Intelligent Code Review and Development Assistant"""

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
    type: CodeIssueType
    line_number: int
    message: str
    severity: int  # 1-5 scale
    suggestion: str

class DevCoach:
    def __init__(self):
        self.issues = []
    
    def analyze_code(self, code: str) -> typing.List[CodeIssue]:
        """Analyze code and return list of identified issues with suggestions."""
        self.issues = []
        try:
            tree = ast.parse(code)
            self._check_complexity(tree)
            self._check_style(code)
            self._check_security(tree)
            return self.issues
        except SyntaxError:
            self.issues.append(
                CodeIssue(
                    type=CodeIssueType.STYLE,
                    line_number=1,
                    message="Invalid Python syntax",
                    severity=5,
                    suggestion="Fix syntax errors before continuing analysis"
                )
            )
            return self.issues

    def _check_complexity(self, tree: ast.AST) -> None:
        """Analyze code complexity metrics."""
        for node in ast.walk(tree):
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                # Check function length
                if len(node.body) > 20:
                    self.issues.append(
                        CodeIssue(
                            type=CodeIssueType.COMPLEXITY,
                            line_number=node.lineno,
                            message=f"Function '{node.name}' is too long",
                            severity=3,
                            suggestion="Consider breaking into smaller functions"
                        )
                    )

    def _check_style(self, code: str) -> None:
        """Check code style and formatting."""
        lines = code.split('\n')
        for i, line in enumerate(lines, 1):
            if len(line.strip()) > 88:
                self.issues.append(
                    CodeIssue(
                        type=CodeIssueType.STYLE,
                        line_number=i,
                        message="Line too long",
                        severity=1,
                        suggestion="Keep lines under 88 characters"
                    )
                )

    def _check_security(self, tree: ast.AST) -> None:
        """Check for common security issues."""
        for node in ast.walk(tree):
            if isinstance(node, ast.Call):
                if getattr(node.func, 'id', '') == 'eval':
                    self.issues.append(
                        CodeIssue(
                            type=CodeIssueType.SECURITY,
                            line_number=node.lineno,
                            message="Use of eval() detected",
                            severity=5,
                            suggestion="Avoid using eval() as it can execute arbitrary code"
                        )
                    )

    def get_summary(self) -> str:
        """Get a summary of all issues found."""
        if not self.issues:
            return "No issues found. Great job!"
        
        summary = ["Code Analysis Summary:"]
        for issue_type in CodeIssueType:
            type_issues = [i for i in self.issues if i.type == issue_type]
            if type_issues:
                summary.append(f"\n{issue_type.value.title()} Issues: {len(type_issues)}")
        
        return '\n'.join(summary)

    def suggest_improvements(self) -> str:
        """Provide actionable suggestions for improvement."""
        if not self.issues:
            return "Code looks good! No improvements suggested."
        
        suggestions = ["Suggested Improvements:"]
        for issue in sorted(self.issues, key=lambda x: x.severity, reverse=True):
            suggestions.append(
                f"\n[Line {issue.line_number}] {issue.message}\n"
                f"Suggestion: {issue.suggestion}"
            )
        
        return '\n'.join(suggestions)
