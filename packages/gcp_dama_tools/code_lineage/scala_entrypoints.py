# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Top-level Scala classes and objects that a JAR task can name as main class.

`declared_classes` lists the fully qualified names of the `object`, `class`
and `case class` definitions at the top level of a Scala file or of its
package blocks. S0 uses them to link a `spark_jar_task.main_class_name` to the
exported `.scala` source that declares it. It reads `scala_syntax` tokens, so
names in comments and strings are ignored.
"""

import dataclasses

from . import scala_syntax

_Kind = scala_syntax.TokenKind
# Keywords that start a definition S0 indexes; `case class` ends in `class`.
_DEFINITION_KEYWORDS = frozenset({"object", "class"})


def declared_classes(code: str) -> frozenset[str]:
  """Returns the fully qualified top-level classes and objects of Scala code.

  `package a.b` clauses chain (`package a` then `package b` is `a.b`), and a
  `package c { ... }` block nests its package in the enclosing one. Only
  definitions at the top level of the file or of a package block count;
  nested definitions, traits and package objects do not. Bodies written with
  indentation instead of braces (Scala 3) are not tracked, so definitions
  nested in them count too.

  Args:
    code: The Scala code.

  Returns:
    Names such as `a.b.Main`, or `Main` without a package; empty if the code
    has an unterminated string or comment.
  """
  try:
    tokens = scala_syntax.tokenize(code)
  except scala_syntax.Error:
    return frozenset()
  return _Scanner(tokens).scan()


@dataclasses.dataclass
class _Scope:
  """The file, or a `package a.b { ... }` block.

  Attributes:
    package: The fully qualified package; empty for the default package.
    depth: The brace depth of the scope's top level.
  """

  package: str
  depth: int


class _Scanner:
  """Collects the top-level definitions of one token sequence."""

  def __init__(self, tokens: tuple[scala_syntax.Token, ...]) -> None:
    """Initializes the scanner at the first token."""
    self._tokens = tokens
    self._pos = 0
    self._depth = 0
    self._scopes = [_Scope("", 0)]
    self._names: set[str] = set()

  def scan(self) -> frozenset[str]:
    """Returns the fully qualified top-level definitions; see the module."""
    while self._pos < len(self._tokens):
      token = self._tokens[self._pos]
      self._pos += 1
      if token.kind is _Kind.KEYWORD and token.text == "package":
        self._package()
      elif token.kind is _Kind.PUNCT and token.text == "{":
        self._depth += 1
      elif token.kind is _Kind.PUNCT and token.text == "}":
        self._depth = max(self._depth - 1, 0)
        while self._scopes[-1].depth > self._depth:
          self._scopes.pop()
      elif token.kind is _Kind.KEYWORD and token.text in _DEFINITION_KEYWORDS:
        self._definition()
    return frozenset(self._names)

  def _package(self) -> None:
    """Reads the package clause or block after a `package` keyword."""
    if self._at(_Kind.KEYWORD, "object"):
      self._pos += 1  # A package object is not a class.
      return
    scope = self._scopes[-1]
    package = _qualify(scope.package, self._dotted_name())
    if self._at(_Kind.PUNCT, "{"):
      self._pos += 1
      self._depth += 1
      self._scopes.append(_Scope(package, self._depth))
    else:
      scope.package = package

  def _definition(self) -> None:
    """Adds the name after `object` or `class` if it is at a top level."""
    scope = self._scopes[-1]
    if self._depth == scope.depth and self._at(_Kind.IDENT):
      self._names.add(_qualify(scope.package, self._tokens[self._pos].value))

  def _dotted_name(self) -> str:
    """Reads a name such as `a.b.c`; returns it, or "" if there is none."""
    parts: list[str] = []
    while self._at(_Kind.IDENT):
      parts.append(self._tokens[self._pos].value)
      self._pos += 1
      if not self._at(_Kind.PUNCT, "."):
        break
      self._pos += 1
    return ".".join(parts)

  def _at(self, kind: _Kind, text: str | None = None) -> bool:
    """Returns whether the current token has `kind` (and `text`, if given)."""
    if self._pos >= len(self._tokens):
      return False
    token = self._tokens[self._pos]
    return token.kind is kind and (text is None or token.text == text)


def _qualify(package: str, name: str) -> str:
  """Returns `name` in `package`, e.g. `a.b` and `Main` give `a.b.Main`."""
  return ".".join(part for part in (package, name) if part)
