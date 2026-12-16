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

"""Tokenizes and parses Scala code into a small AST for the S1 extractor.

The S1 Scala extractor matches Spark calls in Scala cells and `.scala` files
without a Scala compiler. `tokenize` drops `//` and nested `/* */` comments and
keeps the parts of interpolated strings (`s"..."`, `f"..."`, `raw"..."`). It
emits a NEWLINE token only where a line break ends a statement, as Scala does:
line breaks inside `()` and `[]` are ignored, and a line break after an
operator, `.`, `,` or `(`, or before `.`, an infix operator, `{` or a keyword
such as `else`, continues the statement.

`parse` builds frozen dataclasses for statements (`ValDef`, `DefDef`,
`TemplateDef`, `Import`, `ExprStmt`) and for the expressions the extractor
folds (`Literal`, `Interp`, `Name`, `Select`, `Apply`, `NamedArg`, `Infix`,
`Tuple`, `New`, `Block`). An assignment `x = e` is an `Infix` with op `=`.
Lambdas, `if`, `match`, loops and `try` become `Unknown` nodes that keep their
sub-expressions, so calls nested in them are still found. A statement that
does not parse is skipped up to the next statement boundary; only an
unterminated string or comment raises `Error`.
"""

from collections.abc import Callable, Collection, Mapping, Sequence
import dataclasses
import enum
import re
import types

_KEYWORDS = frozenset(
    (
        "case catch class def do else extends finally for if import match new "
        "object package return throw trait try type val var while with yield"
    ).split()
)
# Reserved words that may come before a definition; the parser skips them.
_MODIFIERS = frozenset(
    "abstract final implicit lazy override private protected sealed".split()
)
# Keywords that start an expression parsed as `Unknown`, e.g. `if (c) a`.
_CONTROL_KEYWORDS = frozenset(
    {"do", "for", "if", "return", "throw", "try", "while"}
)
# Keywords that continue such an expression, e.g. `else b`.
_CONTINUATION_KEYWORDS = frozenset({"catch", "else", "finally", "yield"})
# Keywords that cannot start a statement: a line break before one continues.
_NON_STARTING_KEYWORDS = _CONTINUATION_KEYWORDS | {"extends", "match", "with"}
# Punctuation after which a line break continues the statement.
_NON_ENDING_PUNCTUATION = frozenset({".", ",", "(", "[", "{", "@"})
# Punctuation before which a line break continues the statement.
_NON_STARTING_PUNCTUATION = frozenset({".", ",", ")", "]", "}", "{"})
_PREFIX_OPERATORS = frozenset({"-", "+", "!", "~"})
# The only operators a statement starts with; a line break before any other
# operator continues the statement.
_STARTING_OPERATORS = frozenset({"!", "~"})
# Operators a statement can end with, e.g. `def f = ???`; they parse as names.
_ENDING_OPERATORS = frozenset({"???"})
# Keywords that start a definition: a line break before one always ends the
# statement, e.g. after `import a.b.*`.
_DEFINITION_KEYWORDS = frozenset({
    "class",
    "def",
    "import",
    "object",
    "package",
    "trait",
    "type",
    "val",
    "var",
})
_TOO_DEEP = "code nested too deeply"
_OPENERS = frozenset({"(", "[", "{"})
_CLOSERS = types.MappingProxyType({")": "(", "]": "[", "}": "{"})
# Operator precedence levels from 2 up, by an operator's first character
# (Scala spec 6.12.3). Other operators rank above them; operators that start
# with a letter have 1 and assignments 0.
_PRECEDENCE_LEVELS = ("|", "^", "&", "=!", "<>", ":", "+-", "*/%")
_IDENTIFIER = re.compile(r"(?:[^\W\d]|\$)(?:\w|\$)*")
# A `$name` hole in an interpolated string; the name cannot contain `$`.
_SPLICE_NAME = re.compile(r"[^\W\d]\w*")
_BACKTICKED = re.compile(r"`([^`\n]+)`")
_NUMBER = re.compile(
    r"0[xX][\da-fA-F][\da-fA-F_]*[lL]?"
    r"|\d[\d_]*(\.\d[\d_]*)?([eE][+-]?\d+)?([lLfFdD])?"
)
_STRING = re.compile(r'"((?:\\.|[^"\\\n])*)"')
_CHAR = re.compile(r"'(\\u[\da-fA-F]{4}|\\.|[^'\\\n])'")
_SYMBOL = re.compile(r"'[^\W\d]\w*")
_OPERATOR = re.compile(r"[!#%&*+\-/:<=>?\\^|~]+")
_COMMENT_START = re.compile(r"//|/\*")
_ESCAPE = re.compile(r"\\(u[\da-fA-F]{4}|.)", re.DOTALL)
_ESCAPES: Mapping[str, str] = types.MappingProxyType(
    dict(zip("btnfr\"'\\", "\b\t\n\f\r\"'\\"))
)


class Error(ValueError):
  """Raised for an unterminated string or comment.

  Attributes:
    line: The 1-based line the string or comment starts on.
  """

  def __init__(self, line: int, message: str):
    """Initializes the error.

    Args:
      line: The 1-based line the string or comment starts on.
      message: What is wrong.
    """
    super().__init__(f"line {line}: {message}")
    self.line = line


class TokenKind(enum.Enum):
  """The kind of a `Token`."""

  IDENT = enum.auto()  # Also backticked; `value` is the name.
  KEYWORD = enum.auto()
  INT = enum.auto()
  OTHER_LITERAL = enum.auto()  # A float or a symbol (`'name`); not folded.
  STRING = enum.auto()  # `value` is the decoded text.
  INTERP = enum.auto()  # `value` is the prefix; see `Token.parts`.
  CHAR = enum.auto()  # `value` is the decoded character.
  OP = enum.auto()
  PUNCT = enum.auto()
  NEWLINE = enum.auto()  # A line break that ends a statement.
  EOF = enum.auto()  # The end of the tokens; only the parser adds it.


@dataclasses.dataclass(frozen=True)
class Token:
  """A Scala token.

  Offsets refer to the code with CRLF and CR line endings read as LF.

  Attributes:
    kind: The kind of token.
    text: The source text; a line feed for a NEWLINE.
    line: The 1-based line the token starts on.
    start: The offset of the token's first character.
    end: The offset just past the token.
    value: The identifier name, the decoded string or char, or the prefix of an
      interpolated string; the text for other kinds.
    parts: For an INTERP token, its literal texts (as written, with `$$` and
      escapes kept) and holes in order. A hole (`$name` or `${...}`) is the
      tuple of tokens inside it.
  """

  kind: TokenKind
  text: str
  line: int
  start: int
  end: int
  value: str
  parts: tuple["str | tuple[Token, ...]", ...] = ()


@dataclasses.dataclass(frozen=True, kw_only=True)
class _Node:
  """The position every expression has.

  Attributes:
    line: The 1-based line of the expression's first token.
    text: The source text of the expression.
  """

  line: int
  text: str


@dataclasses.dataclass(frozen=True)
class Literal(_Node):
  """A string, char or integer literal.

  Attributes:
    value: The decoded string or char, or the integer.
  """

  value: str | int


@dataclasses.dataclass(frozen=True)
class Interp(_Node):
  """An interpolated string such as `s"${db}.t"`.

  Attributes:
    prefix: The interpolator, e.g. `s`, `f` or `raw`.
    parts: The literal texts (as written, with `$$` and escapes kept) and the
      hole expressions in order.
  """

  prefix: str
  parts: tuple["str | Expr", ...]


@dataclasses.dataclass(frozen=True)
class Name(_Node):
  """An identifier, e.g. `spark`, `_` or `this`.

  Attributes:
    name: The identifier, without backticks.
  """

  name: str


@dataclasses.dataclass(frozen=True)
class Select(_Node):
  """A member selection `qual.name`.

  Attributes:
    qual: The expression before the dot.
    name: The member name.
  """

  qual: "Expr"
  name: str


@dataclasses.dataclass(frozen=True)
class Apply(_Node):
  """A call `fun(args)`; `f(a)(b)` is an `Apply` of an `Apply`.

  Attributes:
    fun: The called expression.
    args: The arguments; a `name = value` argument is a `NamedArg`. A block
      argument (`f { ... }`) is a `Block`.
  """

  fun: "Expr"
  args: tuple["Expr", ...]


@dataclasses.dataclass(frozen=True)
class NamedArg(_Node):
  """A `name = value` argument of an `Apply`.

  Attributes:
    name: The parameter name.
    value: The argument.
  """

  name: str
  value: "Expr"


@dataclasses.dataclass(frozen=True)
class Infix(_Node):
  """An infix operation such as `a + b`, `k -> v`, `a max b` or `x = e`.

  Attributes:
    op: The operator or method name.
    left: The left operand.
    right: The right operand.
  """

  op: str
  left: "Expr"
  right: "Expr"


@dataclasses.dataclass(frozen=True)
class Tuple(_Node):
  """A tuple `(a, b)`; `()` is the empty tuple.

  Attributes:
    items: The elements in order.
  """

  items: tuple["Expr", ...]


@dataclasses.dataclass(frozen=True)
class New(_Node):
  """An instance creation `new C(args)`.

  Attributes:
    constructor: The class path, an `Apply` of it when it has arguments.
    body: The statements of an anonymous class body, if any.
  """

  constructor: "Expr"
  body: tuple["Stmt", ...]


@dataclasses.dataclass(frozen=True)
class Block(_Node):
  """A block `{ ... }`, or the body of a lambda or `case` clause.

  Attributes:
    stmts: The statements in order.
  """

  stmts: tuple["Stmt", ...]


@dataclasses.dataclass(frozen=True)
class Unknown(_Node):
  """An expression the extractor does not fold, e.g. a lambda or an `if`.

  Attributes:
    children: The sub-expressions found in it, so their calls can be walked.
  """

  children: tuple["Expr", ...]


Expr = (
    Literal
    | Interp
    | Name
    | Select
    | Apply
    | NamedArg
    | Infix
    | Tuple
    | New
    | Block
    | Unknown
)


@dataclasses.dataclass(frozen=True)
class Param:
  """A parameter of a `def` or a class.

  Attributes:
    name: The parameter name.
    type_text: The source text of its type, e.g. `Array[String]`; empty when it
      has none.
  """

  name: str
  type_text: str


@dataclasses.dataclass(frozen=True)
class ValDef:
  """A `val` or `var` definition.

  Attributes:
    names: The names bound, e.g. `("a", "b")` for `val (a, b) = e`.
    expr: The value, or None for an abstract `val x: T`.
    is_var: Whether it is a `var`.
    line: The 1-based line of the `val` or `var` keyword.
  """

  names: tuple[str, ...]
  expr: Expr | None
  is_var: bool
  line: int


@dataclasses.dataclass(frozen=True)
class DefDef:
  """A method definition.

  Attributes:
    name: The method name.
    params: The parameters of all its parameter lists, in order.
    body: The body, or None for an abstract method.
    line: The 1-based line of the `def` keyword.
  """

  name: str
  params: tuple[Param, ...]
  body: Expr | None
  line: int


@dataclasses.dataclass(frozen=True)
class TemplateDef:
  """An `object`, `class` or `trait` definition (also `case class`).

  Attributes:
    kind: `object`, `class` or `trait`.
    name: The defined name.
    params: The class parameters of all its parameter lists, in order.
    body: The statements of its body.
    line: The 1-based line of the `object`, `class` or `trait` keyword.
  """

  kind: str
  name: str
  params: tuple[Param, ...]
  body: tuple["Stmt", ...]
  line: int


@dataclasses.dataclass(frozen=True)
class Import:
  """An `import` statement.

  Attributes:
    path: The source text after `import`, e.g. `io.delta.tables._`.
    line: The 1-based line of the `import` keyword.
  """

  path: str
  line: int


@dataclasses.dataclass(frozen=True)
class ExprStmt:
  """An expression used as a statement.

  Attributes:
    expr: The expression.
    line: The 1-based line of its first token.
  """

  expr: Expr
  line: int


Stmt = ValDef | DefDef | TemplateDef | Import | ExprStmt


def tokenize(code: str) -> tuple[Token, ...]:
  """Splits Scala code into tokens, with NEWLINEs where statements end.

  Args:
    code: The Scala code; CRLF and CR line endings are read as LF.

  Returns:
    The tokens, without comments.

  Raises:
    Error: A string or comment is not terminated, or the code is nested too
      deeply.
  """
  try:
    return _Lexer(_normalize_newlines(code)).tokens()
  except RecursionError as err:
    raise Error(1, _TOO_DEEP) from err


def parse(code: str) -> tuple[Stmt, ...]:
  """Parses Scala code into statements.

  Args:
    code: The Scala code; CRLF and CR line endings are read as LF.

  Returns:
    The top-level statements that parse; the others are skipped.

  Raises:
    Error: A string or comment is not terminated, or the code is nested too
      deeply.
  """
  code = _normalize_newlines(code)
  tokens = tokenize(code)
  try:
    return _Parser(code, tokens).statements()
  except RecursionError as err:
    raise Error(1, _TOO_DEEP) from err


def decode_escapes(text: str) -> str:
  r"""Decodes the escapes of a string or char literal.

  Args:
    text: The literal's text as written, e.g. the literal parts of an `s"..."`
      string.

  Returns:
    The text with `\n`, `\"`, `\uXXXX` and the other escapes decoded; an
    unknown escape such as `\q` is kept as written.
  """
  return _ESCAPE.sub(_decode_escape, text)


class _Lexer:
  """Turns code into tokens; one instance per code string."""

  def __init__(self, code: str):
    """Initializes the lexer at the start of `code`."""
    self._code = code
    self._pos = 0
    self._line = 1

  def tokens(self, splice_line: int | None = None) -> tuple[Token, ...]:
    """Lexes up to the end of the code, or to the `}` that closes a splice.

    Args:
      splice_line: For the tokens of a `${...}` hole, the line its string starts
        on; None for the whole code.

    Returns:
      The tokens with the statement-ending NEWLINE tokens.

    Raises:
      Error: A string or comment is not terminated.
    """
    raw: list[tuple[Token, bool]] = []
    depth = 0
    while True:
      after_break = self._skip_trivia()
      if self._pos >= len(self._code):
        if splice_line is not None:
          raise Error(splice_line, "unterminated string")
        return _infer_newlines(raw)
      if splice_line is not None and not depth and self._code[self._pos] == "}":
        self._pos += 1
        return _infer_newlines(raw)
      token = self._next_token()
      if token.kind is TokenKind.PUNCT and token.text == "{":
        depth += 1
      elif token.kind is TokenKind.PUNCT and token.text == "}":
        depth -= 1
      raw.append((token, after_break))

  def _skip_trivia(self) -> bool:
    """Skips spaces and comments; returns whether a line break was skipped."""
    code = self._code
    start_line = self._line
    while self._pos < len(code):
      if code.startswith("//", self._pos):
        end = code.find("\n", self._pos)
        self._pos = len(code) if end < 0 else end
      elif code.startswith("/*", self._pos):
        self._skip_block_comment()
      elif code[self._pos].isspace():
        if code[self._pos] == "\n":
          self._line += 1
        self._pos += 1
      else:
        break
    return self._line > start_line

  def _skip_block_comment(self) -> None:
    """Skips a `/* */` comment, which may nest."""
    code = self._code
    start_line = self._line
    depth = 0
    while self._pos < len(code):
      if code.startswith("/*", self._pos):
        depth += 1
        self._pos += 2
      elif code.startswith("*/", self._pos):
        depth -= 1
        self._pos += 2
        if not depth:
          return
      else:
        if code[self._pos] == "\n":
          self._line += 1
        self._pos += 1
    raise Error(start_line, "unterminated comment")

  def _next_token(self) -> Token:
    """Lexes the token at the current position."""
    code, start, line = self._code, self._pos, self._line
    if match := _IDENTIFIER.match(code, start):
      if code.startswith('"', match.end()):
        return self._interpolated(match.group())
      self._pos = match.end()
      is_keyword = match.group() in _KEYWORDS
      kind = TokenKind.KEYWORD if is_keyword else TokenKind.IDENT
      return self._token(kind, start, line)
    if code.startswith('"', start):
      return self._string()
    if match := _NUMBER.match(code, start):
      self._pos = match.end()
      fraction, exponent, suffix = match.groups()
      is_int = not fraction and not exponent and suffix in (None, "l", "L")
      kind = TokenKind.INT if is_int else TokenKind.OTHER_LITERAL
      return self._token(kind, start, line)
    if match := _BACKTICKED.match(code, start):
      self._pos = match.end()
      return self._token(TokenKind.IDENT, start, line, value=match.group(1))
    if match := _CHAR.match(code, start):
      self._pos = match.end()
      value = decode_escapes(match.group(1))
      return self._token(TokenKind.CHAR, start, line, value=value)
    if match := _SYMBOL.match(code, start):
      self._pos = match.end()
      return self._token(TokenKind.OTHER_LITERAL, start, line)
    if match := _OPERATOR.match(code, start):
      # `a +// c` is `+` and a comment.
      self._pos = start + len(_COMMENT_START.split(match.group())[0])
      return self._token(TokenKind.OP, start, line)
    self._pos = start + 1
    return self._token(TokenKind.PUNCT, start, line)

  def _string(self) -> Token:
    """Lexes a plain or triple-quoted string literal."""
    code, start, line = self._code, self._pos, self._line
    if code.startswith('"""', start):
      end = code.find('"""', start + 3)
      if end < 0:
        raise Error(line, "unterminated string")
      while code.startswith('"', end + 3):  # `""""a""""` holds `"a"`.
        end += 1
      self._pos = end + 3
      self._line += code.count("\n", start, end)
      value = code[start + 3 : end]
      return self._token(TokenKind.STRING, start, line, value=value)
    match = _STRING.match(code, start)
    if not match:
      raise Error(line, "unterminated string")
    self._pos = match.end()
    value = decode_escapes(match.group(1))
    return self._token(TokenKind.STRING, start, line, value=value)

  def _interpolated(self, prefix: str) -> Token:
    """Lexes an interpolated string, plain or triple-quoted, at its prefix."""
    code, start, line = self._code, self._pos, self._line
    self._pos += len(prefix)
    quote = '"""' if code.startswith('"""', self._pos) else '"'
    self._pos += len(quote)
    parts: list[str | tuple[Token, ...]] = []
    text_start = self._pos
    while not self._at_closing_quote(quote, line):
      pair = code[self._pos : self._pos + 2]
      name = _SPLICE_NAME.match(code, self._pos + 1) if pair[0] == "$" else None
      if pair == "${":
        _add_text(parts, code[text_start : self._pos])
        self._pos += 2
        parts.append(self.tokens(splice_line=line))
        text_start = self._pos
      elif name:
        _add_text(parts, code[text_start : self._pos])
        self._pos = name.end()
        parts.append((self._token(TokenKind.IDENT, name.start(), self._line),))
        text_start = self._pos
      elif pair == "$$" or (
          quote == '"' and pair[0] == "\\" and pair[1:] not in ("", "\n")
      ):
        self._pos += 2  # Kept as written; `\"` does not end the string.
      else:
        if pair[0] == "\n":
          self._line += 1
        self._pos += 1
    _add_text(parts, code[text_start : self._pos])
    self._pos += len(quote)
    return self._token(
        TokenKind.INTERP, start, line, value=prefix, parts=tuple(parts)
    )

  def _at_closing_quote(self, quote: str, line: int) -> bool:
    """Returns whether the string ends here; raises if it is unterminated."""
    code, pos = self._code, self._pos
    if pos >= len(code) or (quote == '"' and code[pos] == "\n"):
      raise Error(line, "unterminated string")
    # In `s""""a""""` only the last three quotes close the string.
    return code.startswith(quote, pos) and not (
        quote == '"""' and code.startswith('""""', pos)
    )

  def _token(
      self,
      kind: TokenKind,
      start: int,
      line: int,
      *,
      value: str | None = None,
      parts: tuple[str | tuple[Token, ...], ...] = (),
  ) -> Token:
    """Returns the token from `start` to the current position."""
    text = self._code[start : self._pos]
    value = text if value is None else value
    return Token(kind, text, line, start, self._pos, value, parts)


class _ParseError(Exception):
  """A token run that does not parse; the statement is skipped."""


class _Parser:
  """A recursive-descent parser over the tokens of one code string."""

  def __init__(self, code: str, tokens: Sequence[Token]):
    """Initializes the parser.

    Args:
      code: The code the token offsets refer to.
      tokens: The tokens to parse; an EOF token is added after them.
    """
    self._code = code
    line = tokens[-1].line if tokens else 1
    end = Token(TokenKind.EOF, "", line, len(code), len(code), "")
    self._tokens = (*tokens, end)
    self._pos = 0

  def statements(
      self, *, in_block: bool = False, in_case: bool = False
  ) -> tuple[Stmt, ...]:
    """Parses statements up to the end of the tokens or of a block.

    Args:
      in_block: Whether to stop at the `}` that closes the block.
      in_case: Whether to also stop at the next `case` clause.

    Returns:
      The statements that parse; each other one is skipped.
    """
    stmts: list[Stmt] = []
    while True:
      while self._at_separator():
        self._advance()
      if (
          self._at(TokenKind.EOF)
          or (in_block and self._at(TokenKind.PUNCT, "}"))
          or (in_case and self._at_case_clause())
      ):
        return tuple(stmts)
      start = self._pos
      try:
        stmt = self._statement()
      except _ParseError:
        self._pos = start
        stmt = None
      if stmt is not None:
        stmts.append(stmt)
      if self._pos == start or not self._at_statement_end():
        self._skip_statement()

  def splice(self) -> Expr:
    """Parses the tokens of an interpolated string hole as one expression."""
    while self._at_separator():
      self._advance()
    expr = self.expr()
    while self._at_separator():
      self._advance()
    if not self._at(TokenKind.EOF):
      raise _ParseError()
    return expr

  def expr(self, *, block_lambda: bool = False) -> Expr:
    """Parses an expression, with `match` and lambdas as `Unknown`.

    Args:
      block_lambda: Whether a lambda body runs to the end of the enclosing
        block, as in `xs.foreach { x => ... }`.

    Returns:
      The expression.
    """
    start = self._pos
    expr = self._infix(0)
    while self._at(TokenKind.KEYWORD, "match"):
      self._advance()
      expr = self._unknown(start, expr, self._block())
    if not self._at(TokenKind.OP, "=>"):
      return expr
    self._advance()
    body = self._open_block() if block_lambda else self.expr()
    return self._unknown(start, expr, body)

  # Tokens.

  def _peek(self, offset: int = 0) -> Token:
    return self._tokens[min(self._pos + offset, len(self._tokens) - 1)]

  def _advance(self) -> Token:
    """Returns the current token and moves past it, staying at EOF."""
    token = self._peek()
    self._pos = min(self._pos + 1, len(self._tokens) - 1)
    return token

  def _at(self, kind: TokenKind, *texts: str) -> bool:
    """Returns whether the current token has `kind` and one of `texts`."""
    token = self._peek()
    return token.kind is kind and (not texts or token.text in texts)

  def _expect(self, kind: TokenKind, *texts: str) -> Token:
    """Returns the current token and moves past it; raises if it is not one."""
    if not self._at(kind, *texts):
      raise _ParseError()
    return self._advance()

  def _at_separator(self) -> bool:
    return self._at(TokenKind.NEWLINE) or self._at(TokenKind.PUNCT, ";")

  def _at_case_clause(self) -> bool:
    """Returns whether a `case` clause, not a `case class`, starts here."""
    after = self._peek(1)
    is_template = after.kind is TokenKind.KEYWORD and after.text in (
        "class",
        "object",
    )
    return self._at(TokenKind.KEYWORD, "case") and not is_template

  def _at_statement_end(self) -> bool:
    return (
        self._at_separator()
        or self._at(TokenKind.EOF)
        or self._at(TokenKind.PUNCT, "}")
        or self._at_case_clause()
    )

  def _line_of(self, start: int) -> int:
    return self._tokens[start].line

  def _text_from(self, start: int) -> str:
    """Returns the source text from token `start` to the last one consumed."""
    if self._pos <= start:
      return ""
    first, last = self._tokens[start], self._tokens[self._pos - 1]
    return self._code[first.start : last.end]

  def _unknown(self, start: int, *children: Expr) -> Unknown:
    return Unknown(
        children, line=self._line_of(start), text=self._text_from(start)
    )

  # Skipping.

  def _skip_statement(self) -> None:
    """Skips at least one token, then up to the next statement boundary."""
    depth = 0
    while True:
      token = self._advance()
      if token.kind is TokenKind.PUNCT and token.text in _OPENERS:
        depth += 1
      elif token.kind is TokenKind.PUNCT and token.text in _CLOSERS:
        depth = max(depth - 1, 0)
      if self._at(TokenKind.EOF) or (not depth and self._at_statement_end()):
        return

  def _skip_to(self, stop: Callable[[Token], bool]) -> str:
    """Skips tokens up to one at bracket depth 0 that ends the run.

    A separator, a closing bracket and a token that `stop` accepts end it.

    Args:
      stop: Whether a token ends the run.

    Returns:
      The source text of the skipped tokens.
    """
    start = self._pos
    depth = 0
    while not self._at(TokenKind.EOF):
      token = self._peek()
      is_closer = token.kind is TokenKind.PUNCT and token.text in _CLOSERS
      if not depth and (is_closer or self._at_separator() or stop(token)):
        break
      if token.kind is TokenKind.PUNCT and token.text in _OPENERS:
        depth += 1
      elif is_closer:
        depth -= 1
      self._advance()
    return self._text_from(start)

  def _skip_type(self, *stops: str) -> str:
    """Skips a type up to one of `stops`, `,` or `{`; returns its text."""
    return self._skip_to(lambda token: _ends_type(token, stops))

  def _skip_group(self) -> None:
    """Skips a bracketed group, e.g. type arguments, from its opener."""
    depth = 0
    while True:
      token = self._advance()
      if token.kind is TokenKind.EOF:
        raise _ParseError()
      if token.kind is TokenKind.PUNCT and token.text in _OPENERS:
        depth += 1
      elif token.kind is TokenKind.PUNCT and token.text in _CLOSERS:
        depth -= 1
        if not depth:
          return

  def _skip_modifiers(self) -> None:
    """Skips annotations and modifiers such as `private[x]` or `lazy`."""
    while True:
      if self._at(TokenKind.IDENT, *_MODIFIERS):
        self._advance()
        if self._at(TokenKind.PUNCT, "["):
          self._skip_group()
      elif self._at(TokenKind.PUNCT, "@"):
        self._advance()
        self._type_path()
        while self._at(TokenKind.PUNCT, "("):
          self._skip_group()
        if self._at(TokenKind.NEWLINE):
          self._advance()
      else:
        return

  # Statements.

  def _statement(self) -> Stmt | None:
    """Parses one statement; returns None for a type alias or package."""
    self._skip_modifiers()
    if self._at(TokenKind.KEYWORD, "case") and not self._at_case_clause():
      self._advance()  # `case class` or `case object`.
    token = self._peek()
    if token.kind is TokenKind.KEYWORD:
      if token.text in ("val", "var"):
        return self._val_def()
      if token.text == "def":
        return self._def_def()
      if token.text in ("object", "class", "trait"):
        return self._template_def()
      if token.text == "import":
        self._advance()
        return Import(self._skip_to(_never), token.line)
      if token.text == "package":
        return self._package()
      if token.text == "type":
        self._advance()
        return None
      if token.text == "case":
        return ExprStmt(self._case_clause(), token.line)
    return ExprStmt(self.expr(block_lambda=True), token.line)

  def _val_def(self) -> ValDef:
    """Parses `val`/`var` patterns, an optional type and a value."""
    keyword = self._advance()
    names = list(_bound_names(self._simple_expr()))
    while self._at(TokenKind.PUNCT, ","):
      self._advance()
      names.extend(_bound_names(self._simple_expr()))
    if self._at(TokenKind.OP, ":"):
      self._advance()
      self._skip_type("=")
    expr: Expr | None = None
    if self._at(TokenKind.OP, "="):
      self._advance()
      expr = self.expr()
    return ValDef(tuple(names), expr, keyword.text == "var", keyword.line)

  def _def_def(self) -> DefDef:
    """Parses a `def` with its parameter lists, result type and body."""
    keyword = self._advance()
    name = self._advance()
    if name.kind not in (TokenKind.IDENT, TokenKind.OP):
      raise _ParseError()
    while self._at(TokenKind.PUNCT, "["):
      self._skip_group()
    params: list[Param] = []
    while self._at(TokenKind.PUNCT, "("):
      params.extend(self._params())
    if self._at(TokenKind.OP, ":"):
      self._advance()
      self._skip_type("=")
    body: Expr | None = None
    if self._at(TokenKind.OP, "="):
      self._advance()
      body = self.expr()
    elif self._at(TokenKind.PUNCT, "{"):  # Procedure syntax: `def f() {...}`.
      body = self._block()
    return DefDef(name.value, tuple(params), body, keyword.line)

  def _params(self) -> list[Param]:
    """Parses one parameter list; default values are dropped."""
    self._advance()
    params: list[Param] = []
    while not self._at(TokenKind.PUNCT, ")"):
      self._skip_modifiers()
      if self._at(TokenKind.KEYWORD, "val", "var"):
        self._advance()
      name = self._expect(TokenKind.IDENT)
      type_text = ""
      if self._at(TokenKind.OP, ":"):
        self._advance()
        type_text = self._skip_type("=")
      if self._at(TokenKind.OP, "="):
        self._advance()
        self.expr()
      params.append(Param(name.value, type_text))
      if not self._at(TokenKind.PUNCT, ")"):
        self._expect(TokenKind.PUNCT, ",")
    self._advance()
    return params

  def _template_def(self) -> TemplateDef:
    """Parses an `object`, `class` or `trait`; its parents are skipped."""
    keyword = self._advance()
    name = self._expect(TokenKind.IDENT)
    while self._at(TokenKind.PUNCT, "["):
      self._skip_group()
    self._skip_modifiers()  # `class A private (x: Int)`.
    params: list[Param] = []
    while self._at(TokenKind.PUNCT, "("):
      params.extend(self._params())
    if self._at(TokenKind.KEYWORD, "extends"):
      self._skip_to(_is_open_brace)
    body: tuple[Stmt, ...] = ()
    if self._at(TokenKind.PUNCT, "{"):
      body = self._block().stmts
    return TemplateDef(
        keyword.text, name.value, tuple(params), body, keyword.line
    )

  def _package(self) -> Stmt | None:
    """Parses a package clause: a `package object`, a block, or nothing."""
    keyword = self._advance()
    if self._at(TokenKind.KEYWORD, "object"):
      return self._template_def()
    self._skip_to(_is_open_brace)
    if self._at(TokenKind.PUNCT, "{"):
      return ExprStmt(self._block(), keyword.line)
    return None

  def _case_clause(self) -> Unknown:
    """Parses `case <pattern> [if <guard>] => <body>` as an `Unknown`."""
    start = self._pos
    self._advance()
    children = [self._infix(0)]
    if self._at(TokenKind.KEYWORD, "if"):
      self._advance()
      children.append(self._infix(0))
    self._expect(TokenKind.OP, "=>")
    children.append(self._open_block(in_case=True))
    return self._unknown(start, *children)

  # Expressions.

  def _infix(self, min_precedence: int) -> Expr:
    """Parses operators of at least `min_precedence` by precedence climbing."""
    start = self._pos
    left = self._prefix()
    while True:
      if self._at(TokenKind.OP, ":"):  # A type ascription, e.g. `xs: _*`.
        self._advance()
        self._skip_type("=", "=>")
        continue
      op = self._infix_operator()
      if op is None or _precedence(op) < min_precedence:
        return left
      self._advance()
      right_associative = op.endswith(":") or _is_assignment(op)
      right = self._infix(_precedence(op) + (0 if right_associative else 1))
      line, text = self._line_of(start), self._text_from(start)
      left = Infix(op, left, right, line=line, text=text)

  def _infix_operator(self) -> str | None:
    """Returns the infix operator at the current token, or None."""
    token = self._peek()
    if token.kind is TokenKind.OP and token.text != "=>":
      return token.text
    if token.kind is TokenKind.IDENT and _starts_expression(self._peek(1)):
      return token.value
    return None

  def _prefix(self) -> Expr:
    """Parses a prefix operation such as `!a` as an `Unknown`."""
    start = self._pos
    if self._at(TokenKind.OP, *_PREFIX_OPERATORS):
      self._advance()
      return self._unknown(start, self._prefix())
    return self._simple_expr()

  def _simple_expr(self) -> Expr:
    """Parses a primary followed by selections, calls and type arguments."""
    start = self._pos
    expr = self._primary()
    while True:
      if self._at(TokenKind.PUNCT, "."):
        self._advance()
        name = self._expect(TokenKind.IDENT).value
        line, text = self._line_of(start), self._text_from(start)
        expr = Select(expr, name, line=line, text=text)
      elif self._at(TokenKind.PUNCT, "(", "{"):
        is_block = self._at(TokenKind.PUNCT, "{")
        args = (self._block(),) if is_block else self._args()
        line, text = self._line_of(start), self._text_from(start)
        expr = Apply(expr, args, line=line, text=text)
      elif self._at(TokenKind.PUNCT, "["):
        self._skip_group()
      else:
        return expr

  def _primary(self) -> Expr:
    """Parses a literal, name, group, block, `new` or control expression."""
    token = self._peek()
    line, text = token.line, token.text
    if token.kind is TokenKind.IDENT or self._at(
        TokenKind.OP, *_ENDING_OPERATORS
    ):
      self._advance()
      return Name(token.value, line=line, text=text)
    if token.kind is TokenKind.INT:
      self._advance()
      return Literal(_int_value(text), line=line, text=text)
    if token.kind in (TokenKind.STRING, TokenKind.CHAR):
      self._advance()
      return Literal(token.value, line=line, text=text)
    if token.kind is TokenKind.OTHER_LITERAL:
      self._advance()
      return Unknown((), line=line, text=text)
    if token.kind is TokenKind.INTERP:
      self._advance()
      parts = tuple(
          part
          if isinstance(part, str)
          else _parse_splice(self._code, part, line)
          for part in token.parts
      )
      return Interp(token.value, parts, line=line, text=text)
    if self._at(TokenKind.PUNCT, "("):
      return self._parenthesized()
    if self._at(TokenKind.PUNCT, "{"):
      return self._block()
    if self._at(TokenKind.KEYWORD, "new"):
      return self._new()
    if self._at(TokenKind.KEYWORD, *_CONTROL_KEYWORDS):
      return self._control()
    raise _ParseError()

  def _parenthesized(self) -> Expr:
    """Parses `(e)` as `e`, and `()` or `(a, b)` as a `Tuple`."""
    start = self._pos
    self._advance()
    items: list[Expr] = []
    separated = False
    while not self._at(TokenKind.PUNCT, ")"):
      items.append(self.expr())
      # `;` and `if` also separate items: `for (x <- xs if c; y <- ys)`.
      at_separator = self._at(TokenKind.PUNCT, ",", ";")
      if at_separator or self._at(TokenKind.KEYWORD, "if"):
        self._advance()
        separated = True
      elif not self._at(TokenKind.PUNCT, ")"):
        raise _ParseError()
    self._advance()
    if len(items) == 1 and not separated:
      return items[0]
    line, text = self._line_of(start), self._text_from(start)
    return Tuple(tuple(items), line=line, text=text)

  def _args(self) -> tuple[Expr, ...]:
    """Parses `(a, name = b)`; a `name = value` argument is a `NamedArg`."""
    self._advance()
    args: list[Expr] = []
    while not self._at(TokenKind.PUNCT, ")"):
      arg = self.expr()
      if (
          isinstance(arg, Infix)
          and arg.op == "="
          and isinstance(arg.left, Name)
      ):
        arg = NamedArg(arg.left.name, arg.right, line=arg.line, text=arg.text)
      args.append(arg)
      if not self._at(TokenKind.PUNCT, ")"):
        self._expect(TokenKind.PUNCT, ",")
    self._advance()
    return tuple(args)

  def _block(self) -> Block:
    """Parses `{ statements }`."""
    start = self._pos
    self._expect(TokenKind.PUNCT, "{")
    stmts = self.statements(in_block=True)
    self._expect(TokenKind.PUNCT, "}")
    return Block(stmts, line=self._line_of(start), text=self._text_from(start))

  def _open_block(self, *, in_case: bool = False) -> Block:
    """Parses the rest of the enclosing block, e.g. a lambda body."""
    start = self._pos
    stmts = self.statements(in_block=True, in_case=in_case)
    return Block(stmts, line=self._line_of(start), text=self._text_from(start))

  def _type_path(self) -> Expr:
    """Parses a path such as `a.b.C[T]`; type arguments are skipped."""
    start = self._pos
    token = self._expect(TokenKind.IDENT)
    path: Expr = Name(token.value, line=token.line, text=token.text)
    while self._at(TokenKind.PUNCT, "."):
      self._advance()
      name = self._expect(TokenKind.IDENT).value
      path = Select(
          path, name, line=self._line_of(start), text=self._text_from(start)
      )
    while self._at(TokenKind.PUNCT, "["):
      self._skip_group()
    return path

  def _new(self) -> New:
    """Parses `new C(args) with T { body }`; mixed-in traits are skipped."""
    start = self._pos
    self._advance()
    constructor = self._type_path()
    while self._at(TokenKind.PUNCT, "("):
      args = self._args()
      text = self._text_from(start + 1)
      constructor = Apply(constructor, args, line=constructor.line, text=text)
    while self._at(TokenKind.KEYWORD, "with"):
      self._advance()
      self._type_path()
    body: tuple[Stmt, ...] = ()
    if self._at(TokenKind.PUNCT, "{"):
      body = self._block().stmts
    line, text = self._line_of(start), self._text_from(start)
    return New(constructor, body, line=line, text=text)

  def _control(self) -> Unknown:
    """Parses `if`, loops, `try`, `throw` and `return` as an `Unknown`."""
    start = self._pos
    keyword = self._advance().text
    children: list[Expr] = []
    if keyword in ("if", "while", "for") and self._at(TokenKind.PUNCT, "("):
      children.append(self._parenthesized())
      if self._at(TokenKind.NEWLINE):  # The body is on the next line.
        self._advance()
    elif keyword == "for" and self._at(TokenKind.PUNCT, "{"):
      children.append(self._block())
    continuations = (
        _CONTINUATION_KEYWORDS | {"while"}
        if keyword == "do"
        else _CONTINUATION_KEYWORDS
    )
    if not (
        self._at_statement_end()
        or self._at(TokenKind.PUNCT, ")", ",")
        or self._at(TokenKind.KEYWORD, *continuations)
    ):
      children.append(self.expr())
    while self._at(TokenKind.KEYWORD, *continuations):
      self._advance()
      children.append(self.expr())
    return self._unknown(start, *children)


def _normalize_newlines(code: str) -> str:
  return code.replace("\r\n", "\n").replace("\r", "\n")


def _decode_escape(match: re.Match[str]) -> str:
  """Decodes one escape; an unknown escape is kept as written."""
  escape = match.group(1)
  if len(escape) == 5:  # `\uXXXX`.
    return chr(int(escape[1:], 16))
  return _ESCAPES.get(escape, match.group())


def _add_text(parts: list[str | tuple[Token, ...]], text: str) -> None:
  if text:
    parts.append(text)


def _infer_newlines(raw: Sequence[tuple[Token, bool]]) -> tuple[Token, ...]:
  """Inserts a NEWLINE at each line break that ends a statement.

  Args:
    raw: Each token, with whether a line break comes before it.

  Returns:
    The tokens with NEWLINE tokens. A NEWLINE takes the line and offset of the
    token after it.
  """
  tokens: list[Token] = []
  open_brackets: list[str] = []
  for token, after_break in raw:
    if (
        after_break
        and tokens
        and (not open_brackets or open_brackets[-1] == "{")
        and (_can_end_statement(tokens[-1]) or _starts_definition(token))
        and _can_start_statement(token)
    ):
      tokens.append(
          Token(
              TokenKind.NEWLINE,
              "\n",
              token.line,
              token.start,
              token.start,
              "\n",
          )
      )
    _track_bracket(open_brackets, token)
    tokens.append(token)
  return tuple(tokens)


def _track_bracket(open_brackets: list[str], token: Token) -> None:
  """Pushes an opening bracket; pops up to the opener of a closing one.

  A closing bracket without an open opener is ignored.

  Args:
    open_brackets: The open brackets, innermost last.
    token: The next token.
  """
  if token.kind is not TokenKind.PUNCT:
    return
  if token.text in _OPENERS:
    open_brackets.append(token.text)
  elif (opener := _CLOSERS.get(token.text)) and opener in open_brackets:
    while open_brackets.pop() != opener:
      continue


def _can_end_statement(token: Token) -> bool:
  """Returns whether a line break after `token` may end a statement."""
  if token.kind is TokenKind.OP:
    return token.text in _ENDING_OPERATORS
  if token.kind is TokenKind.PUNCT:
    return token.text not in _NON_ENDING_PUNCTUATION
  if token.kind is TokenKind.KEYWORD:
    return token.text == "return"
  return True


def _can_start_statement(token: Token) -> bool:
  """Returns whether a line break before `token` may end a statement."""
  if token.kind is TokenKind.OP:
    return token.text in _STARTING_OPERATORS
  if token.kind is TokenKind.PUNCT:
    return token.text not in _NON_STARTING_PUNCTUATION
  if token.kind is TokenKind.KEYWORD:
    return token.text not in _NON_STARTING_KEYWORDS
  return True


def _starts_definition(token: Token) -> bool:
  """Returns whether `token` is a keyword, e.g. `def`, starting a definition."""
  return token.kind is TokenKind.KEYWORD and token.text in _DEFINITION_KEYWORDS


def _starts_expression(token: Token) -> bool:
  """Returns whether `token` can start the right operand of an infix op."""
  if token.kind in (
      TokenKind.IDENT,
      TokenKind.INT,
      TokenKind.OTHER_LITERAL,
      TokenKind.STRING,
      TokenKind.INTERP,
      TokenKind.CHAR,
  ):
    return True
  if token.kind is TokenKind.PUNCT:
    return token.text in ("(", "{")
  if token.kind is TokenKind.KEYWORD:
    return token.text == "new" or token.text in _CONTROL_KEYWORDS
  return token.kind is TokenKind.OP and token.text in _PREFIX_OPERATORS


def _is_assignment(op: str) -> bool:
  """Returns whether `op` assigns, e.g. `=` or `+=` but not `==` or `<=`."""
  return op == "=" or (
      op.endswith("=")
      and not op.startswith("=")
      and op not in ("<=", ">=", "!=")
  )


def _precedence(op: str) -> int:
  """Returns the precedence of infix `op`, from 0 (assignment) to 10."""
  if _is_assignment(op):
    return 0
  if op[0].isalpha() or op[0] in "_$":
    return 1
  for level, first_chars in enumerate(_PRECEDENCE_LEVELS, start=2):
    if op[0] in first_chars:
      return level
  return len(_PRECEDENCE_LEVELS) + 2


def _ends_type(token: Token, stops: Collection[str]) -> bool:
  """Returns whether `token` ends a type that `stops` (or `,` or `{`) end."""
  if token.kind is TokenKind.KEYWORD:
    return token.text != "with"  # `A with B` is one type.
  if token.kind not in (TokenKind.OP, TokenKind.PUNCT):
    return False
  return token.text in stops or token.text in (",", "{")


def _is_open_brace(token: Token) -> bool:
  return token.kind is TokenKind.PUNCT and token.text == "{"


def _never(token: Token) -> bool:
  del token  # Unused.
  return False


def _int_value(text: str) -> int:
  """Returns the value of a decimal or hex integer literal."""
  digits = text.rstrip("lL").replace("_", "")
  return int(digits, 16) if digits.startswith(("0x", "0X")) else int(digits)


def _bound_names(pattern: Expr) -> tuple[str, ...]:
  """Returns the names a `val` pattern binds, like `a` in `Array(a, _)`."""
  match pattern:
    case Name(name="_"):
      return ()
    case Name(name=name):
      return (name,)
    case Tuple(items=items) | Apply(args=items):
      names: list[str] = []
      for item in items:
        names.extend(_bound_names(item))
      return tuple(names)
    case _:
      return ()


def _parse_splice(code: str, tokens: tuple[Token, ...], line: int) -> Expr:
  """Parses an interpolated string hole; `Unknown` if it does not parse.

  Args:
    code: The code the token offsets refer to.
    tokens: The tokens of the hole.
    line: The line of the string, for an empty hole.

  Returns:
    The hole's expression.
  """
  try:
    return _Parser(code, tokens).splice()
  except _ParseError:
    if not tokens:
      return Unknown((), line=line, text="")
    text = code[tokens[0].start : tokens[-1].end]
    return Unknown((), line=tokens[0].line, text=text)
