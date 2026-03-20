"""DevCoach AI - Intelligent code review and improvement suggestions."""

from typing import List, Dict, Optional
import ast
import re

class DevCoach:
    def __init__(self):
        self.patterns = {
            'magic_numbers': r'\b\d+\b',
            'long_functions': None,  # Handled by AST
            'complex_conditions': r'if.*and.*or|if.*or.*and'
        }
        
    def analyze_code(self, code: str) -> List[Dict]:
        """Analyze code and return improvement suggestions with examples."""
        suggestions = []
        
        # Parse code into AST
        try:
            tree = ast.parse(code)
        except SyntaxError:
            return [{"type": "error", "message": "Invalid Python syntax"}]
            
        # Check for magic numbers
        magic_numbers = self._find_magic_numbers(code)
        if magic_numbers:
            suggestions.append({
                "type": "magic_numbers",
                "message": "Consider replacing magic numbers with named constants",
                "locations": magic_numbers,
                "example": "# Before:\nif count > 42:\n\n# After:\nMAX_COUNT = 42\nif count > MAX_COUNT:"
            })
            
        # Check function lengths
        long_funcs = self._find_long_functions(tree)
        if long_funcs:
            suggestions.append({
                "type": "long_functions",
                "message": "Consider breaking down long functions",
                "functions": long_funcs,
                "example": "# Before:\ndef long_function():\n    # 50+ lines\n\n# After:\ndef long_function():\n    step_one()\n    step_two()\n    step_three()"
            })
            
        # Check complex conditions
        complex_conds = self._find_complex_conditions(code)
        if complex_conds:
            suggestions.append({
                "type": "complex_conditions",
                "message": "Consider simplifying complex conditions",
                "locations": complex_conds,
                "example": "# Before:\nif a and b or c and d:\n\n# After:\nis_first_valid = a and b\nis_second_valid = c and d\nif is_first_valid or is_second_valid:"
            })
            
        return suggestions
    
    def _find_magic_numbers(self, code: str) -> List[str]:
        """Find magic numbers in code."""
        matches = re.finditer(self.patterns['magic_numbers'], code)
        return [match.group() for match in matches if match.group().isdigit()]
    
    def _find_long_functions(self, tree: ast.AST, threshold: int = 50) -> List[str]:
        """Find functions longer than threshold lines."""
        long_functions = []
        for node in ast.walk(tree):
            if isinstance(node, ast.FunctionDef):
                if len(node.body) > threshold:
                    long_functions.append(node.name)
        return long_functions
    
    def _find_complex_conditions(self, code: str) -> List[str]:
        """Find complex conditional statements."""
        matches = re.finditer(self.patterns['complex_conditions'], code)
        return [match.group() for match in matches]
    
    def suggest_improvements(self, code: str) -> str:
        """Generate human-readable improvement suggestions."""
        suggestions = self.analyze_code(code)
        if not suggestions:
            return "No immediate improvements suggested."
            
        output = []
        for suggestion in suggestions:
            output.append(f"\n=== {suggestion['type'].replace('_', ' ').title()} ===\n")
            output.append(suggestion['message'])
            if 'example' in suggestion:
                output.append(f"\nExample:\n{suggestion['example']}")
            output.append("\n")
            
        return '\n'.join(output)
