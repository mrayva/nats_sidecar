#!/usr/bin/env python3
"""Fail if any C++ source binds a co_await result directly with a structured binding.

GCC 15 miscompiles `auto [a, b] = co_await f();`: in a loop body that can `continue`
past it the bound objects are never destroyed, and destroying a coroutine suspended
there (at -O0) runs destructors on objects that were never constructed. GCC 13/14 and
clang are fine, so CI's own builds would not notice. Write it as

    auto r = co_await f();
    auto& [a, b] = r;

Usage: check_co_await_bindings.py [ROOT]   (default: current directory; scans git-tracked files)
"""
import re
import subprocess
import sys

PATTERN = re.compile(r'auto\s*&{0,2}\s*\[[^\]]*\]\s*=\s*co_await\b')


def strip_comments(src):
    # Blank out comments and string literals, keeping newlines so line numbers survive.
    def blank(m):
        return re.sub(r'[^\n]', ' ', m.group(0))
    return re.sub(r'//[^\n]*|/\*.*?\*/|"(?:\\.|[^"\\\n])*"', blank, src, flags=re.S)


def main():
    root = sys.argv[1] if len(sys.argv) > 1 else '.'
    files = subprocess.run(
        ['git', 'ls-files', '*.cpp', '*.hpp', '*.h', '*.cc', '*.ipp'],
        cwd=root, capture_output=True, text=True, check=True).stdout.split()
    found = 0
    for path in files:
        try:
            src = open(f'{root}/{path}', encoding='utf-8', errors='replace').read()
        except FileNotFoundError:
            continue
        for m in PATTERN.finditer(strip_comments(src)):
            line = src.count('\n', 0, m.start()) + 1
            print(f'{path}:{line}: structured binding initialized by co_await '
                  f'(GCC 15 miscompiles this; bind the result to a variable first)')
            found += 1
    if found:
        print(f'\n{found} occurrence(s). Rewrite as:\n'
              '    auto r = co_await f();\n    auto& [a, b] = r;')
        return 1
    print('ok: no structured bindings initialized by co_await')
    return 0


if __name__ == '__main__':
    sys.exit(main())
