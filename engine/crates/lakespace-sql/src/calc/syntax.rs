//! Calculation formulas: tokens, syntax tree and parser.
//!
//! A formula is an expression over fields (`[Order Date]` or a bare
//! `profit`), literals (`12.5`, `'East'`, `#2024-01-31#`, `TRUE`, `NULL`),
//! operators, function calls, `IF`/`CASE` blocks and level-of-detail braces
//! (`{FIXED [Region] : SUM([Sales])}`). `//` and `/* */` comments are ignored.
//!
//! Every node records its source span in characters, so the editor can point
//! at the exact text in error. Nodes compare and hash structurally (spans
//! excluded): two identical sub-expressions are one node for planning.

use std::hash::{Hash, Hasher};

use super::CalcError;
use crate::semantic_compile::plan::repr;

pub const MAX_FORMULA_LENGTH: usize = 8000;
pub const MAX_DEPTH: usize = 64;

const KEYWORDS: &[&str] = &[
    "IF", "THEN", "ELSEIF", "ELSE", "END", "CASE", "WHEN", "AND", "OR", "NOT", "IN", "TRUE",
    "FALSE", "NULL", "FIXED", "INCLUDE", "EXCLUDE",
];

const OPERATORS: &[&str] = &[
    "==", "!=", "<>", "<=", ">=", "+", "-", "*", "/", "%", "^", "=", "<", ">", "(", ")", ",", "{",
    "}", ":",
];

const COMPARISONS: &[&str] = &["=", "==", "!=", "<>", "<", "<=", ">", ">="];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TokenKind {
    Number,
    String,
    Date,
    Field,
    Ident,
    Op,
    Eof,
}

#[derive(Clone, Debug)]
struct Token {
    kind: TokenKind,
    value: String,
    start: usize,
    end: usize,
}

/// One sub-expression and its source span (characters, half-open).
#[derive(Clone, Debug)]
pub struct Node {
    pub expr: Box<Expr>,
    pub start: usize,
    pub end: usize,
}

impl PartialEq for Node {
    fn eq(&self, other: &Self) -> bool {
        self.expr == other.expr
    }
}

impl Eq for Node {}

impl Hash for Node {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.expr.hash(state);
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Expr {
    /// A constant; `kind` is number, string, date, datetime, boolean or null.
    Literal {
        kind: String,
        value: String,
    },
    Field(String),
    Unary {
        op: String,
        operand: Node,
    },
    Binary {
        op: String,
        left: Node,
        right: Node,
    },
    InList {
        subject: Node,
        options: Vec<Node>,
    },
    Call {
        name: String,
        args: Vec<Node>,
    },
    If {
        branches: Vec<(Node, Node)>,
        otherwise: Option<Node>,
    },
    Case {
        subject: Node,
        whens: Vec<(Node, Node)>,
        otherwise: Option<Node>,
    },
    /// `{FIXED|INCLUDE|EXCLUDE dims : body}`; `table` is `{body}`.
    Lod {
        kind: String,
        dims: Vec<Node>,
        body: Node,
    },
}

impl Node {
    pub fn new(expr: Expr, start: usize, end: usize) -> Self {
        Node {
            expr: Box::new(expr),
            start,
            end,
        }
    }

    /// Direct sub-expressions, in source order.
    pub fn children(&self) -> Vec<&Node> {
        match self.expr.as_ref() {
            Expr::Literal { .. } | Expr::Field(_) => vec![],
            Expr::Unary { operand, .. } => vec![operand],
            Expr::Binary { left, right, .. } => vec![left, right],
            Expr::InList { subject, options } => {
                std::iter::once(subject).chain(options.iter()).collect()
            }
            Expr::Call { args, .. } => args.iter().collect(),
            Expr::If {
                branches,
                otherwise,
            } => branches
                .iter()
                .flat_map(|(c, v)| [c, v])
                .chain(otherwise.iter())
                .collect(),
            Expr::Case {
                subject,
                whens,
                otherwise,
            } => std::iter::once(subject)
                .chain(whens.iter().flat_map(|(m, v)| [m, v]))
                .chain(otherwise.iter())
                .collect(),
            Expr::Lod { dims, body, .. } => dims.iter().chain(std::iter::once(body)).collect(),
        }
    }

    /// A copy with its children replaced, in `children()` order.
    pub fn rebuild(&self, kids: Vec<Node>) -> Node {
        let mut kids = kids.into_iter();
        let mut next = || kids.next().expect("child");
        let expr = match self.expr.as_ref() {
            Expr::Literal { .. } | Expr::Field(_) => return self.clone(),
            Expr::Unary { op, .. } => Expr::Unary {
                op: op.clone(),
                operand: next(),
            },
            Expr::Binary { op, .. } => Expr::Binary {
                op: op.clone(),
                left: next(),
                right: next(),
            },
            Expr::InList { options, .. } => {
                let subject = next();
                Expr::InList {
                    subject,
                    options: options.iter().map(|_| next()).collect(),
                }
            }
            Expr::Call { name, args } => Expr::Call {
                name: name.clone(),
                args: args.iter().map(|_| next()).collect(),
            },
            Expr::If {
                branches,
                otherwise,
            } => Expr::If {
                branches: branches.iter().map(|_| (next(), next())).collect(),
                otherwise: otherwise.as_ref().map(|_| next()),
            },
            Expr::Case {
                whens, otherwise, ..
            } => {
                let subject = next();
                Expr::Case {
                    subject,
                    whens: whens.iter().map(|_| (next(), next())).collect(),
                    otherwise: otherwise.as_ref().map(|_| next()),
                }
            }
            Expr::Lod { kind, dims, .. } => Expr::Lod {
                kind: kind.clone(),
                dims: dims.iter().map(|_| next()).collect(),
                body: next(),
            },
        };
        Node::new(expr, self.start, self.end)
    }

    /// Pre-order traversal.
    pub fn walk(&self) -> Vec<&Node> {
        let mut out = vec![self];
        for child in self.children() {
            out.extend(child.walk());
        }
        out
    }

    pub fn contains_lod(&self) -> bool {
        self.walk()
            .iter()
            .any(|n| matches!(n.expr.as_ref(), Expr::Lod { .. }))
    }
}

fn is_space(c: char) -> bool {
    c.is_whitespace() || ('\u{1c}'..='\u{1f}').contains(&c)
}

fn starts(chars: &[char], at: usize, text: &str) -> bool {
    (at..)
        .zip(text.chars())
        .all(|(i, c)| chars.get(i) == Some(&c))
}

fn find(chars: &[char], from: usize, text: &str) -> Option<usize> {
    (from..chars.len()).find(|&i| starts(chars, i, text))
}

fn is_date(text: &str) -> bool {
    let b: Vec<char> = text.chars().collect();
    let digits = |r: std::ops::Range<usize>| {
        r.clone()
            .all(|i| b.get(i).is_some_and(char::is_ascii_digit))
    };
    if b.len() < 10
        || !digits(0..4)
        || b[4] != '-'
        || !digits(5..7)
        || b[7] != '-'
        || !digits(8..10)
    {
        return false;
    }
    match b.len() {
        10 => true,
        16 => matches!(b[10], ' ' | 'T') && digits(11..13) && b[13] == ':' && digits(14..16),
        19 => {
            matches!(b[10], ' ' | 'T')
                && digits(11..13)
                && b[13] == ':'
                && digits(14..16)
                && b[16] == ':'
                && digits(17..19)
        }
        _ => false,
    }
}

/// The length of a number token at `at`: `\d+\.\d*|\.\d+|\d+`, then an
/// optional exponent.
fn number_len(chars: &[char], at: usize) -> Option<usize> {
    let digits = |from: usize| {
        (from..chars.len())
            .take_while(|&i| chars[i].is_ascii_digit())
            .count()
    };
    let mut i = at;
    let lead = digits(i);
    i += lead;
    if chars.get(i) == Some(&'.') {
        let frac = digits(i + 1);
        if lead == 0 && frac == 0 {
            return None;
        }
        i += 1 + frac;
    } else if lead == 0 {
        return None;
    }
    if matches!(chars.get(i), Some('e' | 'E')) {
        let mut j = i + 1;
        if matches!(chars.get(j), Some('+' | '-')) {
            j += 1;
        }
        let exp = digits(j);
        if exp > 0 {
            i = j + exp;
        }
    }
    Some(i - at)
}

fn ident_len(chars: &[char], at: usize) -> usize {
    match chars.get(at) {
        Some(c) if c.is_ascii_alphabetic() || *c == '_' => {
            1 + (at + 1..chars.len())
                .take_while(|&i| chars[i].is_ascii_alphanumeric() || chars[i] == '_')
                .count()
        }
        _ => 0,
    }
}

/// Read `[name]` / `'text'`; a doubled closing character escapes it.
fn read_delimited(
    chars: &[char],
    start: usize,
    close: char,
    what: &str,
) -> Result<(String, usize), CalcError> {
    let mut out = String::new();
    let mut i = start + 1;
    while i < chars.len() {
        if chars[i] == close {
            if chars.get(i + 1) == Some(&close) {
                out.push(close);
                i += 2;
                continue;
            }
            return Ok((out, i + 1));
        }
        out.push(chars[i]);
        i += 1;
    }
    Err(CalcError::at(
        format!("This {what} is never closed with {close}."),
        start,
        chars.len(),
    ))
}

fn tokenize(formula: &str) -> Result<Vec<Token>, CalcError> {
    let chars: Vec<char> = formula.chars().collect();
    if chars.len() > MAX_FORMULA_LENGTH {
        return Err(CalcError::new(format!(
            "A formula can be at most {MAX_FORMULA_LENGTH} characters."
        )));
    }
    let mut tokens = vec![];
    let length = chars.len();
    let mut i = 0;
    let token = |kind, value: String, start, end| Token {
        kind,
        value,
        start,
        end,
    };
    while i < length {
        let c = chars[i];
        if is_space(c) {
            i += 1;
            continue;
        }
        if starts(&chars, i, "//") {
            i = find(&chars, i, "\n").map_or(length, |n| n + 1);
            continue;
        }
        if starts(&chars, i, "/*") {
            let Some(close) = find(&chars, i + 2, "*/") else {
                return Err(CalcError::at("This comment is never closed.", i, length));
            };
            i = close + 2;
            continue;
        }
        if c == '[' {
            let (name, after) = read_delimited(&chars, i, ']', "field name")?;
            if name.trim().is_empty() {
                return Err(CalcError::at("A field name cannot be empty.", i, after));
            }
            tokens.push(token(TokenKind::Field, name, i, after));
            i = after;
            continue;
        }
        if c == '\'' || c == '"' {
            let (text, after) = read_delimited(&chars, i, c, "text")?;
            tokens.push(token(TokenKind::String, text, i, after));
            i = after;
            continue;
        }
        if c == '#' {
            let Some(close) = (i + 1..length).find(|&j| chars[j] == '#') else {
                return Err(CalcError::at(
                    "This date literal is never closed with #.",
                    i,
                    length,
                ));
            };
            let text: String = chars[i + 1..close]
                .iter()
                .collect::<String>()
                .trim()
                .to_owned();
            if !is_date(&text) {
                return Err(CalcError::at(
                    "Write dates as #YYYY-MM-DD# or #YYYY-MM-DD HH:MM:SS#.",
                    i,
                    close + 1,
                ));
            }
            tokens.push(token(TokenKind::Date, text, i, close + 1));
            i = close + 1;
            continue;
        }
        if let Some(n) = (c.is_ascii_digit() || c == '.')
            .then(|| number_len(&chars, i))
            .flatten()
        {
            tokens.push(token(
                TokenKind::Number,
                chars[i..i + n].iter().collect(),
                i,
                i + n,
            ));
            i += n;
            continue;
        }
        let n = ident_len(&chars, i);
        if n > 0 {
            tokens.push(token(
                TokenKind::Ident,
                chars[i..i + n].iter().collect(),
                i,
                i + n,
            ));
            i += n;
            continue;
        }
        match OPERATORS.iter().find(|op| starts(&chars, i, op)) {
            Some(op) => {
                let n = op.chars().count();
                tokens.push(token(TokenKind::Op, (*op).to_owned(), i, i + n));
                i += n;
            }
            None => {
                return Err(CalcError::at(
                    format!("Unexpected character {}.", repr(&c.to_string())),
                    i,
                    i + 1,
                ));
            }
        }
    }
    tokens.push(token(TokenKind::Eof, String::new(), length, length));
    Ok(tokens)
}

struct Parser {
    tokens: Vec<Token>,
    position: usize,
    depth: usize,
}

type Parsed = Result<Node, CalcError>;

impl Parser {
    fn current(&self) -> &Token {
        &self.tokens[self.position]
    }

    fn advance(&mut self) -> Token {
        let token = self.tokens[self.position].clone();
        if token.kind != TokenKind::Eof {
            self.position += 1;
        }
        token
    }

    fn is_op(&self, values: &[&str]) -> bool {
        self.current().kind == TokenKind::Op && values.contains(&self.current().value.as_str())
    }

    fn is_keyword(&self, values: &[&str]) -> bool {
        self.current().kind == TokenKind::Ident
            && values.contains(&self.current().value.to_uppercase().as_str())
    }

    fn expect_op(&mut self, value: &str, context: &str) -> Result<Token, CalcError> {
        if !self.is_op(&[value]) {
            return Err(self.error(format!("Expected {} {context}.", repr(value))));
        }
        Ok(self.advance())
    }

    fn expect_keyword(&mut self, value: &str, context: &str) -> Result<Token, CalcError> {
        if !self.is_keyword(&[value]) {
            return Err(self.error(format!("Expected {value} {context}.")));
        }
        Ok(self.advance())
    }

    fn error(&self, message: impl Into<String>) -> CalcError {
        let message = message.into();
        let token = self.current();
        if token.kind == TokenKind::Eof {
            return CalcError::at(
                format!("{}, but the formula ended.", message.trim_end_matches('.')),
                token.start,
                token.end,
            );
        }
        CalcError::at(message, token.start, token.end)
    }

    fn parse(&mut self) -> Parsed {
        if self.current().kind == TokenKind::Eof {
            return Err(CalcError::new("The formula is empty."));
        }
        let node = self.expression()?;
        if self.current().kind != TokenKind::Eof {
            let value = repr(&self.current().value);
            return Err(self.error(format!("Unexpected {value}; is an operator missing?")));
        }
        Ok(node)
    }

    fn expression(&mut self) -> Parsed {
        self.depth += 1;
        if self.depth > MAX_DEPTH {
            let error = self.error("This formula is nested too deeply.");
            self.depth -= 1;
            return Err(error);
        }
        let result = self.disjunction();
        self.depth -= 1;
        result
    }

    fn binary(op: &str, left: Node, right: Node) -> Node {
        let (start, end) = (left.start, right.end);
        Node::new(
            Expr::Binary {
                op: op.to_owned(),
                left,
                right,
            },
            start,
            end,
        )
    }

    fn disjunction(&mut self) -> Parsed {
        let mut node = self.conjunction()?;
        while self.is_keyword(&["OR"]) {
            self.advance();
            let right = self.conjunction()?;
            node = Self::binary("OR", node, right);
        }
        Ok(node)
    }

    fn conjunction(&mut self) -> Parsed {
        let mut node = self.negation()?;
        while self.is_keyword(&["AND"]) {
            self.advance();
            let right = self.negation()?;
            node = Self::binary("AND", node, right);
        }
        Ok(node)
    }

    fn negation(&mut self) -> Parsed {
        if self.is_keyword(&["NOT"]) {
            let token = self.advance();
            let operand = self.negation()?;
            let end = operand.end;
            return Ok(Node::new(
                Expr::Unary {
                    op: "NOT".into(),
                    operand,
                },
                token.start,
                end,
            ));
        }
        self.comparison()
    }

    fn comparison(&mut self) -> Parsed {
        let mut node = self.additive()?;
        if self.is_op(COMPARISONS) {
            let op = self.advance().value;
            let op = match op.as_str() {
                "==" => "=",
                "!=" => "<>",
                other => other,
            }
            .to_owned();
            let right = self.additive()?;
            node = Self::binary(&op, node, right);
        } else if self.is_keyword(&["IN"]) {
            self.advance();
            self.expect_op("(", "after IN")?;
            let mut options = vec![self.expression()?];
            while self.is_op(&[","]) {
                self.advance();
                options.push(self.expression()?);
            }
            let close = self.expect_op(")", "to close the IN list")?;
            let start = node.start;
            node = Node::new(
                Expr::InList {
                    subject: node,
                    options,
                },
                start,
                close.end,
            );
        }
        if self.is_op(COMPARISONS) {
            return Err(self.error("Comparisons cannot be chained; combine them with AND."));
        }
        Ok(node)
    }

    fn additive(&mut self) -> Parsed {
        let mut node = self.multiplicative()?;
        while self.is_op(&["+", "-"]) {
            let op = self.advance().value;
            let right = self.multiplicative()?;
            node = Self::binary(&op, node, right);
        }
        Ok(node)
    }

    fn multiplicative(&mut self) -> Parsed {
        let mut node = self.unary()?;
        while self.is_op(&["*", "/", "%"]) {
            let op = self.advance().value;
            let right = self.unary()?;
            node = Self::binary(&op, node, right);
        }
        Ok(node)
    }

    fn unary(&mut self) -> Parsed {
        if self.is_op(&["-", "+"]) {
            let token = self.advance();
            let operand = self.unary()?;
            if token.value == "+" {
                return Ok(operand);
            }
            let end = operand.end;
            return Ok(Node::new(
                Expr::Unary {
                    op: "-".into(),
                    operand,
                },
                token.start,
                end,
            ));
        }
        self.power()
    }

    fn power(&mut self) -> Parsed {
        let mut node = self.primary()?;
        if self.is_op(&["^"]) {
            self.advance();
            let exponent = self.unary()?;
            node = Self::binary("^", node, exponent);
        }
        Ok(node)
    }

    fn literal(kind: &str, value: String, token: &Token) -> Node {
        Node::new(
            Expr::Literal {
                kind: kind.to_owned(),
                value,
            },
            token.start,
            token.end,
        )
    }

    fn primary(&mut self) -> Parsed {
        let token = self.current().clone();
        match token.kind {
            TokenKind::Number => {
                self.advance();
                return Ok(Self::literal("number", token.value.clone(), &token));
            }
            TokenKind::String => {
                self.advance();
                return Ok(Self::literal("string", token.value.clone(), &token));
            }
            TokenKind::Date => {
                self.advance();
                let kind = if token.value.chars().count() > 10 {
                    "datetime"
                } else {
                    "date"
                };
                return Ok(Self::literal(kind, token.value.replace('T', " "), &token));
            }
            TokenKind::Field => {
                self.advance();
                return Ok(Node::new(
                    Expr::Field(token.value.clone()),
                    token.start,
                    token.end,
                ));
            }
            _ => {}
        }
        if self.is_op(&["("]) {
            self.advance();
            let node = self.expression()?;
            self.expect_op(")", "to close the parenthesis")?;
            return Ok(node);
        }
        if self.is_op(&["{"]) {
            return self.lod();
        }
        if token.kind == TokenKind::Ident {
            let word = token.value.to_uppercase();
            if word == "TRUE" || word == "FALSE" {
                self.advance();
                return Ok(Self::literal("boolean", word, &token));
            }
            if word == "NULL" {
                self.advance();
                return Ok(Self::literal("null", "NULL".into(), &token));
            }
            if word == "IF" {
                return self.if_block();
            }
            if word == "CASE" {
                return self.case_block();
            }
            if KEYWORDS.contains(&word.as_str()) {
                return Err(self.error(format!("{word} cannot start an expression here.")));
            }
            if token.value.starts_with("__") {
                return Err(self.error("Names starting with two underscores are reserved."));
            }
            self.advance();
            if self.is_op(&["("]) {
                return self.call(&token);
            }
            return Ok(Node::new(
                Expr::Field(token.value.clone()),
                token.start,
                token.end,
            ));
        }
        if token.kind == TokenKind::Eof {
            return Err(self.error("Expected a value"));
        }
        Err(self.error(format!("Unexpected {}.", repr(&token.value))))
    }

    fn call(&mut self, name: &Token) -> Parsed {
        self.expect_op("(", "after the function name")?;
        let mut args = vec![];
        if !self.is_op(&[")"]) {
            args.push(self.expression()?);
            while self.is_op(&[","]) {
                self.advance();
                args.push(self.expression()?);
            }
        }
        let upper = name.value.to_uppercase();
        let close = self.expect_op(")", &format!("to close {upper}("))?;
        Ok(Node::new(
            Expr::Call { name: upper, args },
            name.start,
            close.end,
        ))
    }

    fn if_block(&mut self) -> Parsed {
        let start = self.advance().start;
        let mut branches = vec![];
        let condition = self.expression()?;
        self.expect_keyword("THEN", "after the IF condition")?;
        branches.push((condition, self.expression()?));
        let mut otherwise = None;
        while self.is_keyword(&["ELSEIF"]) {
            self.advance();
            let condition = self.expression()?;
            self.expect_keyword("THEN", "after the ELSEIF condition")?;
            branches.push((condition, self.expression()?));
        }
        if self.is_keyword(&["ELSE"]) {
            self.advance();
            otherwise = Some(self.expression()?);
        }
        let end = self.expect_keyword("END", "to close IF")?;
        Ok(Node::new(
            Expr::If {
                branches,
                otherwise,
            },
            start,
            end.end,
        ))
    }

    fn case_block(&mut self) -> Parsed {
        let start = self.advance().start;
        let subject = self.expression()?;
        let mut whens = vec![];
        while self.is_keyword(&["WHEN"]) {
            self.advance();
            let matched = self.expression()?;
            self.expect_keyword("THEN", "after the WHEN value")?;
            whens.push((matched, self.expression()?));
        }
        if whens.is_empty() {
            return Err(self.error("CASE needs at least one WHEN ... THEN."));
        }
        let mut otherwise = None;
        if self.is_keyword(&["ELSE"]) {
            self.advance();
            otherwise = Some(self.expression()?);
        }
        let end = self.expect_keyword("END", "to close CASE")?;
        Ok(Node::new(
            Expr::Case {
                subject,
                whens,
                otherwise,
            },
            start,
            end.end,
        ))
    }

    fn lod(&mut self) -> Parsed {
        let start = self.advance().start;
        let mut kind = "table".to_owned();
        let mut dims = vec![];
        if self.is_keyword(&["FIXED", "INCLUDE", "EXCLUDE"]) {
            kind = self.advance().value.to_lowercase();
            if !self.is_op(&[":"]) {
                dims.push(self.expression()?);
                while self.is_op(&[","]) {
                    self.advance();
                    dims.push(self.expression()?);
                }
            }
            self.expect_op(":", "between the dimensions and the aggregate")?;
        }
        let body = self.expression()?;
        let close = self.expect_op("}", "to close the level of detail expression")?;
        Ok(Node::new(Expr::Lod { kind, dims, body }, start, close.end))
    }
}

/// Parse a formula into a syntax tree.
pub fn parse(formula: &str) -> Result<Node, CalcError> {
    Parser {
        tokens: tokenize(formula)?,
        position: 0,
        depth: 0,
    }
    .parse()
}

/// Write a field reference the parser reads back as `name`.
pub fn field_token(name: &str) -> String {
    format!("[{}]", name.replace(']', "]]"))
}
