//! Lexer, recursive-descent SQL parser, and `GRAPH_TABLE` GPML hook (`ADR-044`, `#2383`).
//!
//! Designed with zero `.unwrap()` / `.expect()` / `panic!()` on any input path:
//! every malformed token, unbalanced delimiter, unsupported construct, or write/DDL
//! keyword returns a structured [`SqlError`] carrying a [`crate::query::error_code`]
//! constant and `--> line:col` span pointer.

use crate::query::ast::Dialect;
use crate::query::error_code;
use crate::sql::ast::*;
use crate::sql::SqlError;

#[derive(Debug, Clone, PartialEq)]
enum TokKind {
    Ident(String),
    QuotedIdent(String),
    Str(String),
    Int(i64),
    Float(f64),
    Param(String),
    LParen,
    RParen,
    LBracket,
    RBracket,
    LBrace,
    RBrace,
    Colon,
    Pipe,
    Comma,
    Dot,
    Semi,
    Star,
    Plus,
    Minus,
    Slash,
    Percent,
    Concat,     // ||
    DoubleColon,// ::
    Eq,         // =
    Neq,        // <> or !=
    Lt,         // <
    Lte,        // <=
    Gt,         // >
    Gte,        // >=
    Eof,
}

#[derive(Debug, Clone)]
struct Token {
    kind: TokKind,
    start: usize,
    end: usize,
}

fn line_col(input: &str, byte_offset: usize) -> (usize, usize) {
    let clamped = byte_offset.min(input.len());
    let prefix = &input[..clamped];
    let mut line = 1usize;
    let mut last_nl = 0usize;
    for (idx, ch) in prefix.char_indices() {
        if ch == '\n' {
            line += 1;
            last_nl = idx + 1;
        }
    }
    let col = prefix[last_nl..].chars().count() + 1;
    (line, col)
}

fn syntax_err(input: &str, offset: usize, msg: impl Into<String>, hint: Option<&str>) -> SqlError {
    let (line, col) = line_col(input, offset);
    let mut full = format!("{} --> {line}:{col}", msg.into());
    if let Some(h) = hint {
        full.push_str("\n  = help: ");
        full.push_str(h);
    }
    SqlError::new(error_code::SYNTAX, full)
}

fn coded_err(
    code: &'static str,
    input: &str,
    offset: usize,
    msg: impl Into<String>,
    hint: Option<&str>,
) -> SqlError {
    let (line, col) = line_col(input, offset);
    let mut full = format!("{} --> {line}:{col}", msg.into());
    if let Some(h) = hint {
        full.push_str("\n  = help: ");
        full.push_str(h);
    }
    SqlError::new(code, full)
}

fn tokenize(input: &str) -> Result<Vec<Token>, SqlError> {
    let bytes = input.as_bytes();
    let len = bytes.len();
    let mut i = 0usize;
    let mut out = Vec::new();

    while i < len {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        // Single-line comment `-- ...`
        if b == b'-' && i + 1 < len && bytes[i + 1] == b'-' {
            i += 2;
            while i < len && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        // Block comment `/* ... */`
        if b == b'/' && i + 1 < len && bytes[i + 1] == b'*' {
            let start = i;
            i += 2;
            let mut closed = false;
            while i + 1 < len {
                if bytes[i] == b'*' && bytes[i + 1] == b'/' {
                    i += 2;
                    closed = true;
                    break;
                }
                i += 1;
            }
            if !closed {
                return Err(syntax_err(
                    input,
                    start,
                    "unterminated SQL block comment '/*'",
                    Some("close the comment with '*/'"),
                ));
            }
            continue;
        }
        // Single-quoted string literal `'...'` with `''` escaping
        if b == b'\'' {
            let start = i;
            i += 1;
            let mut s = String::new();
            let mut closed = false;
            while i < len {
                let ch = input[i..].chars().next().unwrap_or('\0');
                let ch_len = ch.len_utf8();
                if ch == '\'' {
                    if i + 1 < len && bytes[i + 1] == b'\'' {
                        s.push('\'');
                        i += 2;
                        continue;
                    }
                    i += 1;
                    closed = true;
                    break;
                }
                s.push(ch);
                i += ch_len;
            }
            if !closed {
                return Err(syntax_err(
                    input,
                    start,
                    "unterminated string literal",
                    Some("close the string literal with a matching single quote `'`"),
                ));
            }
            out.push(Token { kind: TokKind::Str(s), start, end: i });
            continue;
        }
        // Double-quoted or backtick-quoted identifier
        if b == b'"' || b == b'`' {
            let quote = b;
            let start = i;
            i += 1;
            let mut s = String::new();
            let mut closed = false;
            while i < len {
                let ch = input[i..].chars().next().unwrap_or('\0');
                let ch_len = ch.len_utf8();
                if ch as u32 == quote as u32 {
                    if i + 1 < len && bytes[i + 1] == quote {
                        s.push(ch);
                        i += 2;
                        continue;
                    }
                    i += 1;
                    closed = true;
                    break;
                }
                s.push(ch);
                i += ch_len;
            }
            if !closed {
                return Err(syntax_err(
                    input,
                    start,
                    "unterminated quoted identifier",
                    Some("close the identifier with a matching `\"` or `` ` ``"),
                ));
            }
            if s.is_empty() {
                return Err(syntax_err(
                    input,
                    start,
                    "quoted identifier must not be empty",
                    None,
                ));
            }
            out.push(Token { kind: TokKind::QuotedIdent(s), start, end: i });
            continue;
        }
        // Parameter `$name`
        if b == b'$' {
            let start = i;
            i += 1;
            let name_start = i;
            while i < len && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            if i == name_start {
                return Err(syntax_err(
                    input,
                    start,
                    "expected parameter name after '$'",
                    Some("write bound parameters as `$param_name`"),
                ));
            }
            out.push(Token {
                kind: TokKind::Param(input[name_start..i].to_string()),
                start,
                end: i,
            });
            continue;
        }
        // Numeric literal
        if b.is_ascii_digit() {
            let start = i;
            let mut is_float = false;
            while i < len && bytes[i].is_ascii_digit() {
                i += 1;
            }
            if i < len && bytes[i] == b'.' && !(i + 1 < len && bytes[i + 1] == b'.') {
                is_float = true;
                i += 1;
                while i < len && bytes[i].is_ascii_digit() {
                    i += 1;
                }
            }
            if i < len && (bytes[i] == b'e' || bytes[i] == b'E') {
                is_float = true;
                i += 1;
                if i < len && (bytes[i] == b'+' || bytes[i] == b'-') {
                    i += 1;
                }
                let exp_start = i;
                while i < len && bytes[i].is_ascii_digit() {
                    i += 1;
                }
                if i == exp_start {
                    return Err(coded_err(
                        error_code::INVALID_LITERAL,
                        input,
                        start,
                        "malformed floating-point exponent",
                        None,
                    ));
                }
            }
            let slice = &input[start..i];
            if is_float {
                let v = slice.parse::<f64>().map_err(|_| {
                    coded_err(
                        error_code::INVALID_LITERAL,
                        input,
                        start,
                        format!("invalid floating-point literal '{slice}'"),
                        None,
                    )
                })?;
                out.push(Token { kind: TokKind::Float(v), start, end: i });
            } else {
                let v = slice.parse::<i64>().map_err(|_| {
                    coded_err(
                        error_code::INVALID_LITERAL,
                        input,
                        start,
                        format!("integer literal '{slice}' overflows 64-bit signed integer"),
                        None,
                    )
                })?;
                out.push(Token { kind: TokKind::Int(v), start, end: i });
            }
            continue;
        }
        // Unquoted identifier or keyword
        if b.is_ascii_alphabetic() || b == b'_' {
            let start = i;
            i += 1;
            while i < len && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            out.push(Token {
                kind: TokKind::Ident(input[start..i].to_string()),
                start,
                end: i,
            });
            continue;
        }

        let start = i;
        match b {
            b'(' => {
                i += 1;
                out.push(Token { kind: TokKind::LParen, start, end: i });
            }
            b')' => {
                i += 1;
                out.push(Token { kind: TokKind::RParen, start, end: i });
            }
            b'[' => {
                i += 1;
                out.push(Token { kind: TokKind::LBracket, start, end: i });
            }
            b']' => {
                i += 1;
                out.push(Token { kind: TokKind::RBracket, start, end: i });
            }
            b'{' => {
                i += 1;
                out.push(Token { kind: TokKind::LBrace, start, end: i });
            }
            b'}' => {
                i += 1;
                out.push(Token { kind: TokKind::RBrace, start, end: i });
            }
            b',' => {
                i += 1;
                out.push(Token { kind: TokKind::Comma, start, end: i });
            }
            b'.' => {
                i += 1;
                out.push(Token { kind: TokKind::Dot, start, end: i });
            }
            b';' => {
                i += 1;
                out.push(Token { kind: TokKind::Semi, start, end: i });
            }
            b'*' => {
                i += 1;
                out.push(Token { kind: TokKind::Star, start, end: i });
            }
            b'+' => {
                i += 1;
                out.push(Token { kind: TokKind::Plus, start, end: i });
            }
            b'-' => {
                i += 1;
                out.push(Token { kind: TokKind::Minus, start, end: i });
            }
            b'/' => {
                i += 1;
                out.push(Token { kind: TokKind::Slash, start, end: i });
            }
            b'%' => {
                i += 1;
                out.push(Token { kind: TokKind::Percent, start, end: i });
            }
            b'=' => {
                i += 1;
                out.push(Token { kind: TokKind::Eq, start, end: i });
            }
            b'|' if i + 1 < len && bytes[i + 1] == b'|' => {
                i += 2;
                out.push(Token { kind: TokKind::Concat, start, end: i });
            }
            b'|' => {
                i += 1;
                out.push(Token { kind: TokKind::Pipe, start, end: i });
            }
            b':' if i + 1 < len && bytes[i + 1] == b':' => {
                i += 2;
                out.push(Token { kind: TokKind::DoubleColon, start, end: i });
            }
            b':' => {
                i += 1;
                out.push(Token { kind: TokKind::Colon, start, end: i });
            }
            b'!' if i + 1 < len && bytes[i + 1] == b'=' => {
                i += 2;
                out.push(Token { kind: TokKind::Neq, start, end: i });
            }
            b'<' => {
                if i + 1 < len && bytes[i + 1] == b'>' {
                    i += 2;
                    out.push(Token { kind: TokKind::Neq, start, end: i });
                } else if i + 1 < len && bytes[i + 1] == b'=' {
                    i += 2;
                    out.push(Token { kind: TokKind::Lte, start, end: i });
                } else {
                    i += 1;
                    out.push(Token { kind: TokKind::Lt, start, end: i });
                }
            }
            b'>' => {
                if i + 1 < len && bytes[i + 1] == b'=' {
                    i += 2;
                    out.push(Token { kind: TokKind::Gte, start, end: i });
                } else {
                    i += 1;
                    out.push(Token { kind: TokKind::Gt, start, end: i });
                }
            }
            _ => {
                let ch = input[i..].chars().next().unwrap_or('?');
                return Err(syntax_err(
                    input,
                    start,
                    format!("unexpected character '{ch}' in SQL query"),
                    None,
                ));
            }
        }
    }

    out.push(Token {
        kind: TokKind::Eof,
        start: len,
        end: len,
    });
    Ok(out)
}

/// SQL DDL/DML and session-mutation keywords that are strictly out of scope for the
/// read-only `ADR-044` SQL/PGQ frontend.
const WRITE_OR_DDL_KEYWORDS: &[&str] = &[
    "INSERT",
    "UPDATE",
    "DELETE",
    "MERGE",
    "UPSERT",
    "REPLACE",
    "CREATE",
    "ALTER",
    "DROP",
    "TRUNCATE",
    "RENAME",
    "GRANT",
    "REVOKE",
    "COPY",
    "BEGIN",
    "START",
    "COMMIT",
    "ROLLBACK",
    "SAVEPOINT",
    "SET",
    "CALL",
    "VACUUM",
    "PRAGMA",
];

/// Reserved SQL clause keywords that cannot begin an implicit (un-`AS`) alias.
const RESERVED_ALIAS_STOPPERS: &[&str] = &[
    "FROM",
    "WHERE",
    "GROUP",
    "HAVING",
    "ORDER",
    "LIMIT",
    "OFFSET",
    "FETCH",
    "UNION",
    "INTERSECT",
    "EXCEPT",
    "JOIN",
    "INNER",
    "LEFT",
    "RIGHT",
    "FULL",
    "CROSS",
    "ON",
    "USING",
    "WINDOW",
    "WHEN",
    "THEN",
    "ELSE",
    "END",
    "AND",
    "OR",
];

/// The tallest expression or set-operation tree a statement may build.
///
/// A chain such as `1+1+1+...` has no brackets, so the nesting limit does not see
/// it, but it builds a tree as tall as the chain is long. Binding, evaluating and
/// dropping that tree all recurse, and a stack overflow aborts the server.
/// `AND`/`OR` chains are built balanced, so they cost only the log of their length.
const MAX_TREE_HEIGHT: usize = 128;

struct Parser<'a> {
    input: &'a str,
    tokens: Vec<Token>,
    pos: usize,
    /// Recursive parse calls now open, bounded by `limit`.
    depth: usize,
    /// The Cypher parser's limit (#1475), so one setting governs both.
    limit: usize,
    /// Height of the tree the last parse call returned.
    height: usize,
    /// Height of the tallest tree in the query being parsed.
    query_height: usize,
}

impl<'a> Parser<'a> {
    fn new(input: &'a str, tokens: Vec<Token>) -> Self {
        Self {
            input,
            tokens,
            pos: 0,
            depth: 0,
            limit: crate::query::parser::nesting_limit(),
            height: 0,
            query_height: 0,
        }
    }

    /// Run `f` one level deeper, or refuse before the stack runs out. An overflow
    /// aborts the process, so it cannot be caught at the request boundary.
    fn nested<T>(
        &mut self,
        f: impl FnOnce(&mut Self) -> Result<T, SqlError>,
    ) -> Result<T, SqlError> {
        if self.depth >= self.limit {
            return Err(syntax_err(
                self.input,
                self.peek().start,
                format!("SQL query nests more than {} levels deep", self.limit),
                Some("raise SAMYAMA_MAX_NESTING_DEPTH if a workload genuinely needs more"),
            ));
        }
        self.depth += 1;
        let out = f(self);
        self.depth -= 1;
        out
    }

    /// Record a node whose tallest child is `child` high.
    fn grow(&mut self, child: usize) -> Result<(), SqlError> {
        self.height = child + 1;
        if self.height > MAX_TREE_HEIGHT {
            return Err(syntax_err(
                self.input,
                self.peek().start,
                format!("SQL expression chains more than {MAX_TREE_HEIGHT} operators"),
                Some("use `IN (...)`, a CTE, or bound parameters instead of a long operator chain"),
            ));
        }
        Ok(())
    }

    /// Join the terms of an associative operator into a balanced tree.
    fn balanced(op: SqlBinaryOp, mut terms: Vec<SqlExpr>) -> SqlExpr {
        while terms.len() > 1 {
            let mut next = Vec::with_capacity(terms.len().div_ceil(2));
            let mut it = terms.into_iter();
            while let Some(left) = it.next() {
                next.push(match it.next() {
                    Some(right) => SqlExpr::BinaryOp {
                        left: Box::new(left),
                        op,
                        right: Box::new(right),
                    },
                    None => left,
                });
            }
            terms = next;
        }
        terms.pop().unwrap_or(SqlExpr::Null)
    }

    /// `term (kw term)*`, for `AND` and `OR`.
    fn parse_logical(
        &mut self,
        kw: &str,
        op: SqlBinaryOp,
        term: fn(&mut Self) -> Result<SqlExpr, SqlError>,
    ) -> Result<SqlExpr, SqlError> {
        let mut terms = vec![term(self)?];
        let mut tallest = self.height;
        while self.eat_kw(kw) {
            terms.push(term(self)?);
            tallest = tallest.max(self.height);
        }
        let levels = terms.len().next_power_of_two().trailing_zeros() as usize;
        if levels > 0 {
            self.grow(tallest + levels - 1)?;
        }
        Ok(Self::balanced(op, terms))
    }

    fn peek(&self) -> &Token {
        self.tokens
            .get(self.pos)
            .unwrap_or_else(|| &self.tokens[self.tokens.len() - 1])
    }

    fn advance(&mut self) -> Token {
        let tok = self.peek().clone();
        if self.pos + 1 < self.tokens.len() {
            self.pos += 1;
        }
        tok
    }

    fn peek_kw(&self, kw: &str) -> bool {
        matches!(&self.peek().kind, TokKind::Ident(s) if s.eq_ignore_ascii_case(kw))
    }

    fn eat_kw(&mut self, kw: &str) -> bool {
        if self.peek_kw(kw) {
            self.advance();
            true
        } else {
            false
        }
    }

    fn expect_kw(&mut self, kw: &str) -> Result<Token, SqlError> {
        if self.peek_kw(kw) {
            Ok(self.advance())
        } else {
            let tok = self.peek();
            Err(syntax_err(
                self.input,
                tok.start,
                format!("expected keyword '{kw}', found {}", self.describe_tok(tok)),
                None,
            ))
        }
    }

    fn eat_kind(&mut self, kind: &TokKind) -> bool {
        if &self.peek().kind == kind {
            self.advance();
            true
        } else {
            false
        }
    }

    fn expect_kind(&mut self, kind: &TokKind, expected: &str) -> Result<Token, SqlError> {
        if &self.peek().kind == kind {
            Ok(self.advance())
        } else {
            let tok = self.peek();
            Err(syntax_err(
                self.input,
                tok.start,
                format!("expected {expected}, found {}", self.describe_tok(tok)),
                None,
            ))
        }
    }

    fn parse_ident(&mut self, what: &str) -> Result<String, SqlError> {
        let tok = self.peek().clone();
        match tok.kind {
            TokKind::Ident(s) | TokKind::QuotedIdent(s) => {
                self.advance();
                Ok(s)
            }
            _ => Err(syntax_err(
                self.input,
                tok.start,
                format!("expected {what}, found {}", self.describe_tok(&tok)),
                None,
            )),
        }
    }

    fn can_start_implicit_alias(&self) -> bool {
        match &self.peek().kind {
            TokKind::QuotedIdent(_) => true,
            TokKind::Ident(s) => !RESERVED_ALIAS_STOPPERS
                .iter()
                .any(|kw| s.eq_ignore_ascii_case(kw)),
            _ => false,
        }
    }

    fn describe_tok(&self, tok: &Token) -> String {
        match &tok.kind {
            TokKind::Ident(s) => format!("'{s}'"),
            TokKind::QuotedIdent(s) => format!("\"{s}\""),
            TokKind::Str(s) => format!("'{}'", s),
            TokKind::Int(n) => n.to_string(),
            TokKind::Float(f) => f.to_string(),
            TokKind::Param(p) => format!("${p}"),
            TokKind::LParen => "'('".to_string(),
            TokKind::RParen => "')'".to_string(),
            TokKind::LBracket => "'['".to_string(),
            TokKind::RBracket => "']'".to_string(),
            TokKind::LBrace => "'{'".to_string(),
            TokKind::RBrace => "'}'".to_string(),
            TokKind::Colon => "':'".to_string(),
            TokKind::Pipe => "'|'".to_string(),
            TokKind::Comma => "','".to_string(),
            TokKind::Dot => "'.'".to_string(),
            TokKind::Semi => "';'".to_string(),
            TokKind::Star => "'*'".to_string(),
            TokKind::Plus => "'+'".to_string(),
            TokKind::Minus => "'-'".to_string(),
            TokKind::Slash => "'/'".to_string(),
            TokKind::Percent => "'%'".to_string(),
            TokKind::Concat => "'||'".to_string(),
            TokKind::DoubleColon => "'::'".to_string(),
            TokKind::Eq => "'='".to_string(),
            TokKind::Neq => "'<>'".to_string(),
            TokKind::Lt => "'<'".to_string(),
            TokKind::Lte => "'<='".to_string(),
            TokKind::Gt => "'>'".to_string(),
            TokKind::Gte => "'>='".to_string(),
            TokKind::Eof => "end of query".to_string(),
        }
    }

    fn check_not_write_or_ddl(&self) -> Result<(), SqlError> {
        let tok = self.peek();
        if let TokKind::Ident(word) = &tok.kind {
            let upper = word.to_ascii_uppercase();
            if WRITE_OR_DDL_KEYWORDS.contains(&upper.as_str()) {
                return Err(coded_err(
                    error_code::WRITE_IN_READ,
                    self.input,
                    tok.start,
                    format!(
                        "SQL/PGQ frontend is strictly read-only (ADR-044): '{upper}' statements are not permitted"
                    ),
                    Some(
                        "use `SELECT ... FROM GRAPH_TABLE (...)` or virtual label/edge views for reads, and Cypher `CREATE`/`MERGE`/`SET`/`DELETE` on `/api/query` or `GRAPH.QUERY` for mutations",
                    ),
                ));
            }
            if upper == "SHOW" || upper == "DESCRIBE" || upper == "DESC" {
                return Err(coded_err(
                    error_code::UNSUPPORTED,
                    self.input,
                    tok.start,
                    format!("'{upper}' is not part of the read-only SQL/PGQ subset"),
                    Some(
                        "query `SELECT table_name, table_type FROM INFORMATION_SCHEMA.TABLES` or `INFORMATION_SCHEMA.COLUMNS` to inspect virtual graph views",
                    ),
                ));
            }
        }
        Ok(())
    }

    fn parse_statement(&mut self) -> Result<SqlStatement, SqlError> {
        self.check_not_write_or_ddl()?;
        if self.peek().kind == TokKind::Eof {
            return Err(syntax_err(
                self.input,
                0,
                "SQL query must not be empty",
                Some("start a query with `SELECT`, `WITH`, or `EXPLAIN SELECT`"),
            ));
        }

        let stmt = if self.eat_kw("EXPLAIN") {
            if self.eat_kw("ANALYZE") {
                return Err(coded_err(
                    error_code::UNSUPPORTED,
                    self.input,
                    self.peek().start,
                    "`EXPLAIN ANALYZE` is not supported in the SQL/PGQ subset",
                    Some("use `EXPLAIN SELECT ...` to inspect the lowered plan"),
                ));
            }
            self.check_not_write_or_ddl()?;
            let q = self.parse_query()?;
            SqlStatement::Explain(Box::new(q))
        } else {
            SqlStatement::Query(self.parse_query()?)
        };

        while self.eat_kind(&TokKind::Semi) {}
        if self.peek().kind != TokKind::Eof {
            let tok = self.peek();
            self.check_not_write_or_ddl()?;
            return Err(syntax_err(
                self.input,
                tok.start,
                format!(
                    "unexpected trailing token {} after SQL statement",
                    self.describe_tok(tok)
                ),
                Some("send one read-only SQL/PGQ query per request"),
            ));
        }
        Ok(stmt)
    }

    fn parse_query(&mut self) -> Result<SqlQuery, SqlError> {
        let enclosing = std::mem::take(&mut self.query_height);
        let query = self.nested(Self::parse_query_body)?;
        self.height = self.query_height;
        self.query_height = enclosing.max(self.height + 1);
        Ok(query)
    }

    fn parse_query_body(&mut self) -> Result<SqlQuery, SqlError> {
        self.check_not_write_or_ddl()?;
        let mut ctes = Vec::new();
        if self.eat_kw("WITH") {
            if self.peek_kw("RECURSIVE") {
                let off = self.peek().start;
                return Err(coded_err(
                    error_code::UNSUPPORTED,
                    self.input,
                    off,
                    "`WITH RECURSIVE` is not supported in the SQL/PGQ subset (ADR-044)",
                    Some(
                        "express variable-length or shortest-path reachability inside `FROM GRAPH_TABLE (current_graph MATCH TRAIL (a)-[:REL*1..5]->(b) COLUMNS (...))`",
                    ),
                ));
            }
            loop {
                let name = self.parse_ident("CTE name")?;
                let mut columns = Vec::new();
                if self.eat_kind(&TokKind::LParen) {
                    loop {
                        columns.push(self.parse_ident("CTE column name")?);
                        if !self.eat_kind(&TokKind::Comma) {
                            break;
                        }
                    }
                    self.expect_kind(&TokKind::RParen, "')'")?;
                }
                self.expect_kw("AS")?;
                self.expect_kind(&TokKind::LParen, "'('")?;
                let sub = self.parse_query()?;
                self.expect_kind(&TokKind::RParen, "')'")?;
                ctes.push(Cte {
                    name,
                    columns,
                    query: Box::new(sub),
                });
                if !self.eat_kind(&TokKind::Comma) {
                    break;
                }
            }
        }

        let body = self.parse_set_expr()?;

        let mut order_by = Vec::new();
        if self.eat_kw("ORDER") {
            self.expect_kw("BY")?;
            loop {
                order_by.push(self.parse_order_by_item()?);
                if !self.eat_kind(&TokKind::Comma) {
                    break;
                }
            }
        }

        let mut limit = None;
        let mut offset = None;
        // Support `LIMIT n [OFFSET m]`, `OFFSET m [ROWS] [LIMIT n | FETCH FIRST n ROWS ONLY]`
        for _ in 0..2 {
            if limit.is_none() && self.eat_kw("LIMIT") {
                if self.eat_kw("ALL") {
                    limit = None;
                } else {
                    limit = Some(self.parse_non_negative_u64("LIMIT")?);
                }
            } else if offset.is_none() && self.eat_kw("OFFSET") {
                offset = Some(self.parse_non_negative_u64("OFFSET")?);
                let _ = self.eat_kw("ROW") || self.eat_kw("ROWS");
            } else if limit.is_none() && self.eat_kw("FETCH") {
                let _ = self.eat_kw("FIRST") || self.eat_kw("NEXT");
                limit = Some(self.parse_non_negative_u64("FETCH FIRST")?);
                let _ = self.eat_kw("ROW") || self.eat_kw("ROWS");
                self.expect_kw("ONLY")?;
            }
        }

        Ok(SqlQuery {
            ctes,
            body,
            order_by,
            limit,
            offset,
        })
    }

    fn parse_non_negative_u64(&mut self, clause: &str) -> Result<u64, SqlError> {
        let tok = self.peek().clone();
        match tok.kind {
            TokKind::Int(n) if n >= 0 => {
                self.advance();
                Ok(n as u64)
            }
            _ => Err(coded_err(
                error_code::BAD_ARGUMENT,
                self.input,
                tok.start,
                format!("{clause} requires a non-negative integer literal"),
                None,
            )),
        }
    }

    fn parse_order_by_item(&mut self) -> Result<OrderByItem, SqlError> {
        let expr = self.parse_expr()?;
        let asc = if self.eat_kw("DESC") {
            false
        } else {
            let _ = self.eat_kw("ASC");
            true
        };
        let nulls_first = if self.eat_kw("NULLS") {
            if self.eat_kw("FIRST") {
                Some(true)
            } else if self.eat_kw("LAST") {
                Some(false)
            } else {
                let tok = self.peek();
                return Err(syntax_err(
                    self.input,
                    tok.start,
                    "expected `FIRST` or `LAST` after `NULLS`",
                    None,
                ));
            }
        } else {
            None
        };
        Ok(OrderByItem {
            expr,
            asc,
            nulls_first,
        })
    }

    /// `UNION` and `EXCEPT` from left to right, over `INTERSECT`, which binds tighter.
    fn parse_set_expr(&mut self) -> Result<SetExpr, SqlError> {
        self.parse_set_chain(
            &[("UNION", SetOp::Union), ("EXCEPT", SetOp::Except)],
            |p| p.parse_set_chain(&[("INTERSECT", SetOp::Intersect)], Self::parse_set_primary),
        )
    }

    fn parse_set_chain(
        &mut self,
        ops: &[(&str, SetOp)],
        operand: fn(&mut Self) -> Result<SetExpr, SqlError>,
    ) -> Result<SetExpr, SqlError> {
        let mut left = operand(self)?;
        while let Some(op) = ops.iter().find(|(kw, _)| self.peek_kw(kw)).map(|(_, op)| *op) {
            self.advance();
            let all = self.eat_kw("ALL");
            if !all {
                let _ = self.eat_kw("DISTINCT");
            }
            let tallest = self.height;
            let right = operand(self)?;
            self.grow(tallest.max(self.height))?;
            self.query_height = self.height;
            left = SetExpr::SetOperation {
                op,
                all,
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_set_primary(&mut self) -> Result<SetExpr, SqlError> {
        self.check_not_write_or_ddl()?;
        if self.peek_kw("SELECT") {
            let select = self.parse_select()?;
            self.height = self.query_height;
            Ok(SetExpr::Select(Box::new(select)))
        } else {
            let tok = self.peek();
            Err(syntax_err(
                self.input,
                tok.start,
                format!("expected `SELECT`, found {}", self.describe_tok(tok)),
                Some("start a read-only SQL/PGQ query with `SELECT ... FROM GRAPH_TABLE (...)` or `SELECT ... FROM <Label>`"),
            ))
        }
    }

    fn parse_select(&mut self) -> Result<SelectStmt, SqlError> {
        self.expect_kw("SELECT")?;
        let distinct = if self.eat_kw("DISTINCT") {
            true
        } else {
            let _ = self.eat_kw("ALL");
            false
        };

        let mut projection = Vec::new();
        loop {
            projection.push(self.parse_select_item()?);
            if !self.eat_kind(&TokKind::Comma) {
                break;
            }
        }

        let mut from = Vec::new();
        if self.eat_kw("FROM") {
            loop {
                from.push(self.parse_table_with_joins()?);
                if !self.eat_kind(&TokKind::Comma) {
                    break;
                }
            }
        }

        let selection = if self.eat_kw("WHERE") {
            Some(self.parse_expr()?)
        } else {
            None
        };

        let mut group_by = Vec::new();
        if self.eat_kw("GROUP") {
            self.expect_kw("BY")?;
            loop {
                group_by.push(self.parse_expr()?);
                if !self.eat_kind(&TokKind::Comma) {
                    break;
                }
            }
        }

        let having = if self.eat_kw("HAVING") {
            Some(self.parse_expr()?)
        } else {
            None
        };

        Ok(SelectStmt {
            distinct,
            projection,
            from,
            selection,
            group_by,
            having,
        })
    }

    fn parse_select_item(&mut self) -> Result<SelectItem, SqlError> {
        if self.eat_kind(&TokKind::Star) {
            return Ok(SelectItem::Wildcard);
        }
        // Check `qualifier.*`
        if matches!(self.peek().kind, TokKind::Ident(_) | TokKind::QuotedIdent(_))
            && self.tokens.get(self.pos + 1).map(|t| &t.kind) == Some(&TokKind::Dot)
            && self.tokens.get(self.pos + 2).map(|t| &t.kind) == Some(&TokKind::Star)
        {
            let qual = self.parse_ident("table qualifier")?;
            self.advance(); // .
            self.advance(); // *
            return Ok(SelectItem::QualifiedWildcard(qual));
        }

        let expr_start = self.peek().start;
        let expr = self.parse_expr()?;
        let expr_end = self
            .tokens
            .get(self.pos.saturating_sub(1))
            .map(|t| t.end)
            .unwrap_or(expr_start);
        let default_name = match &expr {
            SqlExpr::Identifier(s) => s.clone(),
            SqlExpr::CompoundIdentifier(_, col) => col.clone(),
            _ => self.input[expr_start..expr_end.min(self.input.len())]
                .trim()
                .to_string(),
        };

        let alias = if self.eat_kw("AS") || self.can_start_implicit_alias() {
            Some(self.parse_ident("column alias")?)
        } else {
            None
        };

        Ok(SelectItem::Expr {
            expr,
            alias,
            default_name,
        })
    }

    fn parse_table_with_joins(&mut self) -> Result<TableWithJoins, SqlError> {
        let relation = self.parse_table_factor()?;
        let mut joins = Vec::new();

        loop {
            let join_type = if self.eat_kw("CROSS") {
                self.expect_kw("JOIN")?;
                Some(SqlJoinType::Cross)
            } else if self.eat_kw("INNER") {
                self.expect_kw("JOIN")?;
                Some(SqlJoinType::Inner)
            } else if self.eat_kw("LEFT") {
                let _ = self.eat_kw("OUTER");
                self.expect_kw("JOIN")?;
                Some(SqlJoinType::LeftOuter)
            } else if self.eat_kw("RIGHT") {
                let _ = self.eat_kw("OUTER");
                self.expect_kw("JOIN")?;
                Some(SqlJoinType::RightOuter)
            } else if self.eat_kw("FULL") {
                let _ = self.eat_kw("OUTER");
                self.expect_kw("JOIN")?;
                Some(SqlJoinType::FullOuter)
            } else if self.eat_kw("JOIN") {
                Some(SqlJoinType::Inner)
            } else if self.peek_kw("NATURAL") {
                return Err(coded_err(
                    error_code::UNSUPPORTED,
                    self.input,
                    self.peek().start,
                    "`NATURAL JOIN` is not supported in the SQL/PGQ subset",
                    Some("specify join keys explicitly with `JOIN ... ON a.col = b.col` or `USING (col)`"),
                ));
            } else {
                None
            };

            let Some(join_type) = join_type else { break };
            let right = self.parse_table_factor()?;
            let constraint = if join_type == SqlJoinType::Cross {
                JoinConstraint::None
            } else if self.eat_kw("ON") {
                JoinConstraint::On(self.parse_expr()?)
            } else if self.eat_kw("USING") {
                self.expect_kind(&TokKind::LParen, "'('")?;
                let mut cols = Vec::new();
                loop {
                    cols.push(self.parse_ident("USING column")?);
                    if !self.eat_kind(&TokKind::Comma) {
                        break;
                    }
                }
                self.expect_kind(&TokKind::RParen, "')'")?;
                JoinConstraint::Using(cols)
            } else {
                return Err(syntax_err(
                    self.input,
                    self.peek().start,
                    "JOIN requires an `ON <predicate>` or `USING (col, ...)` clause",
                    Some("use `CROSS JOIN` when an unconstrained cartesian join is intended"),
                ));
            };

            joins.push(JoinSpec {
                join_type,
                relation: right,
                constraint,
            });
        }

        Ok(TableWithJoins { relation, joins })
    }

    fn parse_optional_table_alias(&mut self) -> Result<Option<TableAlias>, SqlError> {
        let has_as = self.eat_kw("AS");
        if !has_as && !self.can_start_implicit_alias() {
            return Ok(None);
        }
        let name = self.parse_ident("table alias")?;
        let mut columns = Vec::new();
        if self.eat_kind(&TokKind::LParen) {
            loop {
                columns.push(self.parse_ident("column alias")?);
                if !self.eat_kind(&TokKind::Comma) {
                    break;
                }
            }
            self.expect_kind(&TokKind::RParen, "')'")?;
        }
        Ok(Some(TableAlias { name, columns }))
    }

    fn parse_table_factor(&mut self) -> Result<TableFactor, SqlError> {
        if self.eat_kw("GRAPH_TABLE") {
            return self.parse_graph_table();
        }
        if self.eat_kind(&TokKind::LParen) {
            let sub = self.parse_query()?;
            self.expect_kind(&TokKind::RParen, "')'")?;
            let alias = self.parse_optional_table_alias()?.unwrap_or(TableAlias {
                name: "_subquery".to_string(),
                columns: Vec::new(),
            });
            return Ok(TableFactor::Subquery {
                query: Box::new(sub),
                alias,
            });
        }

        let first = self.parse_ident("table, view, or GRAPH_TABLE")?;
        let (schema, name) = if self.eat_kind(&TokKind::Dot) {
            let second = self.parse_ident("table name after '.'")?;
            (Some(first), second)
        } else {
            (None, first)
        };
        let alias = self.parse_optional_table_alias()?;
        Ok(TableFactor::Relation {
            schema,
            name,
            alias,
        })
    }

    /// Parse `GRAPH_TABLE (<graph> MATCH <pattern> [WHERE <pred>] COLUMNS (<expr> [AS <alias>], ...)) [AS <alias>]`
    /// and delegate the inner GPML pattern to `src/query/parser.rs` + `Dialect::Gql` (`#1141`, `#1648`).
    fn parse_graph_table(&mut self) -> Result<TableFactor, SqlError> {
        let lparen = self.expect_kind(&TokKind::LParen, "'(' after GRAPH_TABLE")?;
        let graph_name = self.parse_ident("graph name in GRAPH_TABLE")?;
        let match_tok = self.expect_kw("MATCH")?;

        // Extract the balanced inner GPML slice from `MATCH` up to the closing `)` of `GRAPH_TABLE(...)`
        // directly from `self.input` so Cypher/GQL relationship brackets `-[r:REL*1..3]->`,
        // property maps `{country: 'US'}`, and path restrictors (`TRAIL`, `ACYCLIC`, `SIMPLE`,
        // `ANY SHORTEST WALK`) are preserved verbatim for `src/query/parser.rs`.
        let (match_and_where, columns_raw, close_paren_end) =
            extract_graph_table_segments(self.input, lparen.start, match_tok.start)?;

        // Advance `self.pos` past the `)` that closed `GRAPH_TABLE(...)`.
        while self.peek().kind != TokKind::Eof && self.peek().end <= close_paren_end {
            self.advance();
        }

        let columns = parse_graph_table_columns(self.input, match_tok.start, columns_raw)?;
        if columns.is_empty() {
            return Err(syntax_err(
                self.input,
                match_tok.start,
                "`GRAPH_TABLE` `COLUMNS (...)` list must project at least one column",
                None,
            ));
        }

        // Check for duplicate output column names inside `COLUMNS (...)`.
        let mut seen = std::collections::HashSet::new();
        for col in &columns {
            let key = col.alias.to_ascii_lowercase();
            if !seen.insert(key) {
                return Err(coded_err(
                    error_code::CLAUSE_CONFLICT,
                    self.input,
                    match_tok.start,
                    format!(
                        "duplicate column alias '{}' in `GRAPH_TABLE ... COLUMNS (...)`",
                        col.alias
                    ),
                    None,
                ));
            }
        }

        let return_items: Vec<String> = columns
            .iter()
            .map(|c| format!("{} AS `{}`", c.expr_text, c.alias.replace('`', "``")))
            .collect();
        let synthetic_gql = format!("{} RETURN {}", match_and_where.trim(), return_items.join(", "));

        let mut gql_ast = crate::query::parse_query(&synthetic_gql).map_err(|e| {
            let code = extract_bracket_code(&e.to_string()).unwrap_or(error_code::SYNTAX);
            SqlError::new(
                code,
                format!("invalid GPML pattern inside `GRAPH_TABLE`: {e}"),
            )
        })?;

        // Enforce ISO GQL / SQL-PGQ path defaults (`WALK` + `*0..`) and re-run `validate`
        // so unbounded `WALK` without a single-path selector is rejected (#1141, #1648).
        crate::query::dialect::apply(&mut gql_ast, Dialect::Gql).map_err(|e| {
            SqlError::new(
                e.code(),
                format!("invalid GPML path mode inside `GRAPH_TABLE`: {e}"),
            )
        })?;

        // Defense-in-depth: refuse any mutating clause smuggled into `GRAPH_TABLE`.
        if gql_ast.is_write() {
            return Err(coded_err(
                error_code::WRITE_IN_READ,
                self.input,
                match_tok.start,
                "`GRAPH_TABLE` pattern must be read-only",
                None,
            ));
        }

        let alias = self.parse_optional_table_alias()?;
        Ok(TableFactor::GraphTable(GraphTableSpec {
            graph_name,
            match_clause_text: match_and_where.trim().to_string(),
            columns,
            gql_query: Box::new(gql_ast),
            synthetic_gql_text: synthetic_gql,
            alias,
        }))
    }

    // ---- Expression Precedence Climbing ----

    fn parse_expr(&mut self) -> Result<SqlExpr, SqlError> {
        let expr = self.nested(Self::parse_or)?;
        self.query_height = self.query_height.max(self.height);
        Ok(expr)
    }

    fn parse_or(&mut self) -> Result<SqlExpr, SqlError> {
        self.parse_logical("OR", SqlBinaryOp::Or, Self::parse_and)
    }

    fn parse_and(&mut self) -> Result<SqlExpr, SqlError> {
        self.parse_logical("AND", SqlBinaryOp::And, Self::parse_not)
    }

    fn parse_not(&mut self) -> Result<SqlExpr, SqlError> {
        if self.eat_kw("NOT") {
            if self.eat_kw("EXISTS") {
                return self.parse_exists(true);
            }
            let inner = self.nested(Self::parse_not)?;
            self.grow(self.height)?;
            return Ok(SqlExpr::UnaryOp {
                op: SqlUnaryOp::Not,
                expr: Box::new(inner),
            });
        }
        self.parse_comparison()
    }

    fn parse_exists(&mut self, negated: bool) -> Result<SqlExpr, SqlError> {
        self.expect_kind(&TokKind::LParen, "'(' after EXISTS")?;
        let sub = self.parse_query()?;
        self.expect_kind(&TokKind::RParen, "')'")?;
        self.grow(self.height)?;
        Ok(SqlExpr::Exists {
            subquery: Box::new(sub),
            negated,
        })
    }

    fn parse_comparison(&mut self) -> Result<SqlExpr, SqlError> {
        let mut expr = self.parse_additive()?;

        loop {
            // Height of `expr` so far; each branch below puts a node on top of it.
            let mut tallest = self.height;
            if self.eat_kw("IS") {
                self.grow(tallest)?;
                let negated = self.eat_kw("NOT");
                if self.eat_kw("NULL") {
                    expr = SqlExpr::IsNull {
                        expr: Box::new(expr),
                        negated,
                    };
                    continue;
                } else if self.eat_kw("TRUE") {
                    expr = SqlExpr::IsBool {
                        expr: Box::new(expr),
                        val: true,
                        negated,
                    };
                    continue;
                } else if self.eat_kw("FALSE") {
                    expr = SqlExpr::IsBool {
                        expr: Box::new(expr),
                        val: false,
                        negated,
                    };
                    continue;
                } else {
                    return Err(syntax_err(
                        self.input,
                        self.peek().start,
                        "expected `NULL`, `TRUE`, or `FALSE` after `IS [NOT]`",
                        None,
                    ));
                }
            }

            let negated_pred = if self.peek_kw("NOT") {
                let next_kw = self.tokens.get(self.pos + 1).and_then(|t| match &t.kind {
                    TokKind::Ident(s) => Some(s.to_ascii_uppercase()),
                    _ => None,
                });
                if matches!(
                    next_kw.as_deref(),
                    Some("IN" | "BETWEEN" | "LIKE" | "ILIKE")
                ) {
                    self.advance();
                    true
                } else {
                    false
                }
            } else {
                false
            };

            if self.eat_kw("IN") {
                self.expect_kind(&TokKind::LParen, "'(' after IN")?;
                if self.peek_kw("SELECT") || self.peek_kw("WITH") {
                    let sub = self.parse_query()?;
                    self.expect_kind(&TokKind::RParen, "')'")?;
                    self.grow(tallest.max(self.height))?;
                    expr = SqlExpr::InSubquery {
                        expr: Box::new(expr),
                        subquery: Box::new(sub),
                        negated: negated_pred,
                    };
                } else {
                    let mut list = Vec::new();
                    if !self.eat_kind(&TokKind::RParen) {
                        loop {
                            list.push(self.parse_expr()?);
                            tallest = tallest.max(self.height);
                            if !self.eat_kind(&TokKind::Comma) {
                                break;
                            }
                        }
                        self.expect_kind(&TokKind::RParen, "')'")?;
                    }
                    self.grow(tallest)?;
                    expr = SqlExpr::InList {
                        expr: Box::new(expr),
                        list,
                        negated: negated_pred,
                    };
                }
                continue;
            }

            if self.eat_kw("BETWEEN") {
                let low = self.parse_additive()?;
                tallest = tallest.max(self.height);
                self.expect_kw("AND")?;
                let high = self.parse_additive()?;
                self.grow(tallest.max(self.height))?;
                expr = SqlExpr::Between {
                    expr: Box::new(expr),
                    low: Box::new(low),
                    high: Box::new(high),
                    negated: negated_pred,
                };
                continue;
            }

            if self.peek_kw("LIKE") || self.peek_kw("ILIKE") {
                let ci = self.eat_kw("ILIKE");
                if !ci {
                    self.advance(); // LIKE
                }
                let pattern = self.parse_additive()?;
                self.grow(tallest.max(self.height))?;
                expr = SqlExpr::Like {
                    expr: Box::new(expr),
                    pattern: Box::new(pattern),
                    case_insensitive: ci,
                    negated: negated_pred,
                };
                continue;
            }

            let bin_op = match self.peek().kind {
                TokKind::Eq => Some(SqlBinaryOp::Eq),
                TokKind::Neq => Some(SqlBinaryOp::Neq),
                TokKind::Lt => Some(SqlBinaryOp::Lt),
                TokKind::Lte => Some(SqlBinaryOp::Lte),
                TokKind::Gt => Some(SqlBinaryOp::Gt),
                TokKind::Gte => Some(SqlBinaryOp::Gte),
                _ => None,
            };
            if let Some(op) = bin_op {
                self.advance();
                let right = self.parse_additive()?;
                self.grow(tallest.max(self.height))?;
                expr = SqlExpr::BinaryOp {
                    left: Box::new(expr),
                    op,
                    right: Box::new(right),
                };
                continue;
            }

            break;
        }

        Ok(expr)
    }

    fn parse_additive(&mut self) -> Result<SqlExpr, SqlError> {
        let mut left = self.parse_multiplicative()?;
        loop {
            let op = match self.peek().kind {
                TokKind::Plus => Some(SqlBinaryOp::Add),
                TokKind::Minus => Some(SqlBinaryOp::Sub),
                TokKind::Concat => Some(SqlBinaryOp::Concat),
                _ => None,
            };
            let Some(op) = op else { break };
            self.advance();
            let tallest = self.height;
            let right = self.parse_multiplicative()?;
            self.grow(tallest.max(self.height))?;
            left = SqlExpr::BinaryOp {
                left: Box::new(left),
                op,
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_multiplicative(&mut self) -> Result<SqlExpr, SqlError> {
        let mut left = self.parse_unary()?;
        loop {
            let op = match self.peek().kind {
                TokKind::Star => Some(SqlBinaryOp::Mul),
                TokKind::Slash => Some(SqlBinaryOp::Div),
                TokKind::Percent => Some(SqlBinaryOp::Mod),
                _ => None,
            };
            let Some(op) = op else { break };
            self.advance();
            let tallest = self.height;
            let right = self.parse_unary()?;
            self.grow(tallest.max(self.height))?;
            left = SqlExpr::BinaryOp {
                left: Box::new(left),
                op,
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_unary(&mut self) -> Result<SqlExpr, SqlError> {
        if self.eat_kind(&TokKind::Minus) {
            let inner = self.nested(Self::parse_unary)?;
            self.grow(self.height)?;
            return Ok(SqlExpr::UnaryOp {
                op: SqlUnaryOp::Minus,
                expr: Box::new(inner),
            });
        }
        if self.eat_kind(&TokKind::Plus) {
            let inner = self.nested(Self::parse_unary)?;
            self.grow(self.height)?;
            return Ok(SqlExpr::UnaryOp {
                op: SqlUnaryOp::Plus,
                expr: Box::new(inner),
            });
        }
        let mut expr = self.parse_primary()?;
        while self.eat_kind(&TokKind::DoubleColon) {
            let target_type = self.parse_data_type()?;
            self.grow(self.height)?;
            expr = SqlExpr::Cast {
                expr: Box::new(expr),
                target_type,
            };
        }
        Ok(expr)
    }

    fn parse_data_type(&mut self) -> Result<SqlDataType, SqlError> {
        let tok = self.peek().clone();
        let name = self.parse_ident("SQL data type")?;
        let upper = name.to_ascii_uppercase();
        // Optional precision/length suffix e.g. `VARCHAR(255)` or `DOUBLE PRECISION`
        if upper == "DOUBLE" {
            let _ = self.eat_kw("PRECISION");
            return Ok(SqlDataType::Double);
        }
        if upper == "CHARACTER" {
            let _ = self.eat_kw("VARYING");
        }
        if self.eat_kind(&TokKind::LParen) {
            while self.peek().kind != TokKind::RParen && self.peek().kind != TokKind::Eof {
                self.advance();
            }
            self.expect_kind(&TokKind::RParen, "')'")?;
        }
        match upper.as_str() {
            "INT" | "INTEGER" | "BIGINT" | "INT8" | "INT4" | "SMALLINT" => Ok(SqlDataType::BigInt),
            "FLOAT" | "FLOAT8" | "FLOAT4" | "REAL" | "NUMERIC" | "DECIMAL" => {
                Ok(SqlDataType::Double)
            }
            "BOOL" | "BOOLEAN" => Ok(SqlDataType::Boolean),
            "TEXT" | "VARCHAR" | "CHAR" | "CHARACTER" | "STRING" => Ok(SqlDataType::Varchar),
            "DATE" => Ok(SqlDataType::Date),
            "TIMESTAMP" | "TIMESTAMPTZ" | "DATETIME" => Ok(SqlDataType::Timestamp),
            _ => Err(coded_err(
                error_code::UNSUPPORTED,
                self.input,
                tok.start,
                format!("unsupported CAST target type '{name}'"),
                Some("supported types: BIGINT, INTEGER, DOUBLE PRECISION, FLOAT, BOOLEAN, VARCHAR, TEXT, DATE, TIMESTAMP"),
            )),
        }
    }

    fn parse_primary(&mut self) -> Result<SqlExpr, SqlError> {
        self.height = 1;
        if self.eat_kw("NULL") {
            return Ok(SqlExpr::Null);
        }
        if self.eat_kw("TRUE") {
            return Ok(SqlExpr::Bool(true));
        }
        if self.eat_kw("FALSE") {
            return Ok(SqlExpr::Bool(false));
        }
        if self.eat_kw("EXISTS") {
            return self.parse_exists(false);
        }
        if self.eat_kw("CASE") {
            return self.parse_case();
        }
        if self.eat_kw("CAST") {
            self.expect_kind(&TokKind::LParen, "'(' after CAST")?;
            let expr = self.parse_expr()?;
            self.expect_kw("AS")?;
            let target_type = self.parse_data_type()?;
            self.expect_kind(&TokKind::RParen, "')' closing CAST")?;
            self.grow(self.height)?;
            return Ok(SqlExpr::Cast {
                expr: Box::new(expr),
                target_type,
            });
        }
        if self.eat_kw("EXTRACT") {
            self.expect_kind(&TokKind::LParen, "'(' after EXTRACT")?;
            let field = self.parse_ident("date/time field in EXTRACT")?;
            self.expect_kw("FROM")?;
            let expr = self.parse_expr()?;
            self.expect_kind(&TokKind::RParen, "')' closing EXTRACT")?;
            self.grow(self.height)?;
            return Ok(SqlExpr::Extract {
                field: field.to_ascii_uppercase(),
                expr: Box::new(expr),
            });
        }

        let tok = self.peek().clone();
        let is_unquoted = matches!(tok.kind, TokKind::Ident(_));
        match tok.kind {
            TokKind::Int(n) => {
                self.advance();
                Ok(SqlExpr::Int(n))
            }
            TokKind::Float(f) => {
                self.advance();
                Ok(SqlExpr::Float(f))
            }
            TokKind::Str(s) => {
                self.advance();
                Ok(SqlExpr::Str(s))
            }
            TokKind::Param(p) => {
                self.advance();
                Ok(SqlExpr::Parameter(p))
            }
            TokKind::LParen => {
                self.advance();
                if self.peek_kw("SELECT") || self.peek_kw("WITH") {
                    let sub = self.parse_query()?;
                    self.expect_kind(&TokKind::RParen, "')' closing scalar subquery")?;
                    self.grow(self.height)?;
                    Ok(SqlExpr::ScalarSubquery(Box::new(sub)))
                } else {
                    let inner = self.parse_expr()?;
                    self.expect_kind(&TokKind::RParen, "')'")?;
                    Ok(inner)
                }
            }
            TokKind::Ident(name) | TokKind::QuotedIdent(name) => {
                self.advance();
                // Typed literal shorthand `DATE '2025-01-01'` or `TIMESTAMP '...'`
                if is_unquoted
                    && (name.eq_ignore_ascii_case("DATE") || name.eq_ignore_ascii_case("TIMESTAMP"))
                {
                    if let TokKind::Str(s) = &self.peek().kind {
                        let lit = s.clone();
                        self.advance();
                        let dt = if name.eq_ignore_ascii_case("DATE") {
                            SqlDataType::Date
                        } else {
                            SqlDataType::Timestamp
                        };
                        return Ok(SqlExpr::Cast {
                            expr: Box::new(SqlExpr::Str(lit)),
                            target_type: dt,
                        });
                    }
                }
                // Function call `fn(...)`
                if self.eat_kind(&TokKind::LParen) {
                    return self.parse_function_call(name);
                }
                // Qualified column `table.col`
                if self.eat_kind(&TokKind::Dot) {
                    let col = self.parse_ident("column name after '.'")?;
                    return Ok(SqlExpr::CompoundIdentifier(name, col));
                }
                Ok(SqlExpr::Identifier(name))
            }
            _ => Err(syntax_err(
                self.input,
                tok.start,
                format!("expected expression, found {}", self.describe_tok(&tok)),
                None,
            )),
        }
    }

    fn parse_case(&mut self) -> Result<SqlExpr, SqlError> {
        let operand = if !self.peek_kw("WHEN") {
            Some(Box::new(self.parse_expr()?))
        } else {
            None
        };
        let mut tallest = self.height;
        let mut conditions = Vec::new();
        while self.eat_kw("WHEN") {
            let cond = self.parse_expr()?;
            tallest = tallest.max(self.height);
            self.expect_kw("THEN")?;
            let val = self.parse_expr()?;
            tallest = tallest.max(self.height);
            conditions.push((cond, val));
        }
        if conditions.is_empty() {
            return Err(syntax_err(
                self.input,
                self.peek().start,
                "`CASE` expression requires at least one `WHEN ... THEN ...` branch",
                None,
            ));
        }
        let else_result = if self.eat_kw("ELSE") {
            Some(Box::new(self.parse_expr()?))
        } else {
            None
        };
        self.expect_kw("END")?;
        self.grow(tallest.max(self.height))?;
        Ok(SqlExpr::Case {
            operand,
            conditions,
            else_result,
        })
    }

    fn parse_function_call(&mut self, name: String) -> Result<SqlExpr, SqlError> {
        let mut tallest = self.height;
        let mut distinct = false;
        let mut args = Vec::new();
        if !self.eat_kind(&TokKind::RParen) {
            if self.eat_kind(&TokKind::Star) {
                args.push(SqlExpr::Wildcard);
            } else {
                if self.eat_kw("DISTINCT") {
                    distinct = true;
                } else {
                    let _ = self.eat_kw("ALL");
                }
                loop {
                    args.push(self.parse_expr()?);
                    tallest = tallest.max(self.height);
                    if !self.eat_kind(&TokKind::Comma) {
                        break;
                    }
                }
            }
            self.expect_kind(&TokKind::RParen, "')' closing function arguments")?;
        }

        let filter = if self.eat_kw("FILTER") {
            self.expect_kind(&TokKind::LParen, "'(' after FILTER")?;
            self.expect_kw("WHERE")?;
            let pred = self.parse_expr()?;
            tallest = tallest.max(self.height);
            self.expect_kind(&TokKind::RParen, "')' closing FILTER (WHERE ...)")?;
            Some(Box::new(pred))
        } else {
            None
        };

        let over = if self.eat_kw("OVER") {
            self.expect_kind(&TokKind::LParen, "'(' after OVER")?;
            let mut partition_by = Vec::new();
            if self.eat_kw("PARTITION") {
                self.expect_kw("BY")?;
                loop {
                    partition_by.push(self.parse_expr()?);
                    tallest = tallest.max(self.height);
                    if !self.eat_kind(&TokKind::Comma) {
                        break;
                    }
                }
            }
            let mut order_by = Vec::new();
            if self.eat_kw("ORDER") {
                self.expect_kw("BY")?;
                loop {
                    order_by.push(self.parse_order_by_item()?);
                    tallest = tallest.max(self.height);
                    if !self.eat_kind(&TokKind::Comma) {
                        break;
                    }
                }
            }
            self.expect_kind(&TokKind::RParen, "')' closing OVER (...)")?;
            Some(WindowSpec {
                partition_by,
                order_by,
            })
        } else {
            None
        };

        self.grow(tallest)?;
        Ok(SqlExpr::Function {
            name,
            args,
            distinct,
            filter,
            over,
        })
    }
}

/// Scan `input` from `lparen_offset` (the `(` of `GRAPH_TABLE(...)`), locate the top-level
/// `COLUMNS (...)` clause inside `GRAPH_TABLE`, and return:
/// `(match_and_where_slice, columns_inner_slice, graph_table_close_paren_end)`.
fn extract_graph_table_segments(
    input: &str,
    lparen_offset: usize,
    match_offset: usize,
) -> Result<(&str, &str, usize), SqlError> {
    let bytes = input.as_bytes();
    let len = bytes.len();
    let mut i = match_offset;
    // Depth relative to `GRAPH_TABLE (`: 1 means inside `GRAPH_TABLE (...)` at top level.
    let mut paren_depth = 1i32;
    let mut bracket_depth = 0i32;
    let mut brace_depth = 0i32;

    let mut columns_kw_start: Option<usize> = None;
    let mut columns_inner_range: Option<(usize, usize)> = None;
    let mut gt_close_end: Option<usize> = None;

    while i < len {
        let b = bytes[i];
        // Skip string literals (`'...'` and `"..."` and `` `...` ``)
        if b == b'\'' || b == b'"' || b == b'`' {
            let q = b;
            let s_start = i;
            i += 1;
            let mut closed = false;
            while i < len {
                let ch = input[i..].chars().next().unwrap_or('\0');
                if ch == '\\' && q != b'`' {
                    i += ch.len_utf8();
                    if i < len {
                        let next_ch = input[i..].chars().next().unwrap_or('\0');
                        i += next_ch.len_utf8();
                    }
                    continue;
                }
                if ch as u32 == q as u32 {
                    if i + 1 < len && bytes[i + 1] == q {
                        i += 2;
                        continue;
                    }
                    i += 1;
                    closed = true;
                    break;
                }
                i += ch.len_utf8();
            }
            if !closed {
                return Err(syntax_err(
                    input,
                    s_start,
                    "unterminated string or identifier inside `GRAPH_TABLE`",
                    None,
                ));
            }
            continue;
        }
        // Skip `--` and `//` line comments
        if (b == b'-' && i + 1 < len && bytes[i + 1] == b'-')
            || (b == b'/' && i + 1 < len && bytes[i + 1] == b'/')
        {
            i += 2;
            while i < len && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        // Skip `/* ... */` block comments
        if b == b'/' && i + 1 < len && bytes[i + 1] == b'*' {
            i += 2;
            while i + 1 < len && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                i += 1;
            }
            i = (i + 2).min(len);
            continue;
        }

        if b == b'[' {
            bracket_depth += 1;
            i += 1;
            continue;
        }
        if b == b']' {
            bracket_depth -= 1;
            i += 1;
            continue;
        }
        if b == b'{' {
            brace_depth += 1;
            i += 1;
            continue;
        }
        if b == b'}' {
            brace_depth -= 1;
            i += 1;
            continue;
        }
        if b == b'(' {
            paren_depth += 1;
            i += 1;
            continue;
        }
        if b == b')' {
            paren_depth -= 1;
            i += 1;
            if paren_depth == 0 {
                gt_close_end = Some(i);
                break;
            }
            continue;
        }

        // At top level of `GRAPH_TABLE (...)`, detect the `COLUMNS (` keyword.
        if paren_depth == 1
            && bracket_depth == 0
            && brace_depth == 0
            && columns_kw_start.is_none()
            && (b.is_ascii_alphabetic() || b == b'_')
        {
            let prev_is_ident = i > 0 && (bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_');
            if !prev_is_ident {
                let w_start = i;
                while i < len && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                    i += 1;
                }
                if input[w_start..i].eq_ignore_ascii_case("COLUMNS") {
                    columns_kw_start = Some(w_start);
                    // Skip whitespace to `(`
                    while i < len && bytes[i].is_ascii_whitespace() {
                        i += 1;
                    }
                    if i >= len || bytes[i] != b'(' {
                        return Err(syntax_err(
                            input,
                            w_start,
                            "expected `(` after `COLUMNS` inside `GRAPH_TABLE`",
                            Some("write `COLUMNS (n.prop AS alias, ...)`"),
                        ));
                    }
                    let col_open = i;
                    i += 1; // enter `COLUMNS (`
                    let col_inner_start = i;
                    let mut col_depth = 1i32;
                    while i < len && col_depth > 0 {
                        let cb = bytes[i];
                        if cb == b'\'' || cb == b'"' || cb == b'`' {
                            let q = cb;
                            i += 1;
                            while i < len {
                                let ch = input[i..].chars().next().unwrap_or('\0');
                                if ch == '\\' && q != b'`' {
                                    i += ch.len_utf8();
                                    if i < len {
                                        let nch = input[i..].chars().next().unwrap_or('\0');
                                        i += nch.len_utf8();
                                    }
                                    continue;
                                }
                                if ch as u32 == q as u32 {
                                    if i + 1 < len && bytes[i + 1] == q {
                                        i += 2;
                                        continue;
                                    }
                                    i += 1;
                                    break;
                                }
                                i += ch.len_utf8();
                            }
                            continue;
                        }
                        if cb == b'(' {
                            col_depth += 1;
                        } else if cb == b')' {
                            col_depth -= 1;
                            if col_depth == 0 {
                                columns_inner_range = Some((col_inner_start, i));
                                i += 1;
                                break;
                            }
                        }
                        i += 1;
                    }
                    if columns_inner_range.is_none() {
                        return Err(syntax_err(
                            input,
                            col_open,
                            "unclosed `COLUMNS (` list inside `GRAPH_TABLE`",
                            None,
                        ));
                    }
                }
                continue;
            }
        }

        i += 1;
    }

    let Some(close_end) = gt_close_end else {
        return Err(syntax_err(
            input,
            lparen_offset,
            "unclosed `GRAPH_TABLE (`",
            Some("close `GRAPH_TABLE (...)` with a matching `)`"),
        ));
    };
    let Some(col_kw) = columns_kw_start else {
        return Err(syntax_err(
            input,
            match_offset,
            "`GRAPH_TABLE` requires a `COLUMNS (<expr> [AS <alias>], ...)` projection clause",
            Some("example: `FROM GRAPH_TABLE (current_graph MATCH (p:Person) COLUMNS (p.name AS name))`"),
        ));
    };
    let Some((c_start, c_end)) = columns_inner_range else {
        return Err(syntax_err(
            input,
            col_kw,
            "missing `COLUMNS (...)` projection list in `GRAPH_TABLE`",
            None,
        ));
    };

    Ok((&input[match_offset..col_kw], &input[c_start..c_end], close_end))
}

/// Split `COLUMNS (<item1>, <item2>, ...)` at top-level commas and extract `(expr_text, alias)`.
fn parse_graph_table_columns(
    full_input: &str,
    base_offset: usize,
    raw: &str,
) -> Result<Vec<GraphTableColumn>, SqlError> {
    let items = split_top_level_commas(raw);
    let mut cols = Vec::new();
    for item in items {
        let trimmed = item.trim();
        if trimmed.is_empty() {
            continue;
        }
        let (expr_text, alias) = split_column_as_alias(full_input, base_offset, trimmed)?;
        cols.push(GraphTableColumn { expr_text, alias });
    }
    Ok(cols)
}

fn split_top_level_commas(raw: &str) -> Vec<&str> {
    let bytes = raw.as_bytes();
    let len = bytes.len();
    let mut i = 0usize;
    let mut start = 0usize;
    let mut depth_p = 0i32;
    let mut depth_b = 0i32;
    let mut depth_c = 0i32;
    let mut parts = Vec::new();

    while i < len {
        let b = bytes[i];
        if b == b'\'' || b == b'"' || b == b'`' {
            let q = b;
            i += 1;
            while i < len {
                let ch = raw[i..].chars().next().unwrap_or('\0');
                if ch == '\\' && q != b'`' {
                    i += ch.len_utf8();
                    if i < len {
                        let nch = raw[i..].chars().next().unwrap_or('\0');
                        i += nch.len_utf8();
                    }
                    continue;
                }
                if ch as u32 == q as u32 {
                    if i + 1 < len && bytes[i + 1] == q {
                        i += 2;
                        continue;
                    }
                    i += 1;
                    break;
                }
                i += ch.len_utf8();
            }
            continue;
        }
        match b {
            b'(' => depth_p += 1,
            b')' => depth_p -= 1,
            b'[' => depth_b += 1,
            b']' => depth_b -= 1,
            b'{' => depth_c += 1,
            b'}' => depth_c -= 1,
            b',' if depth_p == 0 && depth_b == 0 && depth_c == 0 => {
                parts.push(&raw[start..i]);
                start = i + 1;
            }
            _ => {}
        }
        i += 1;
    }
    parts.push(&raw[start..]);
    parts
}

fn split_column_as_alias(
    full_input: &str,
    base_offset: usize,
    item: &str,
) -> Result<(String, String), SqlError> {
    // Scan top-level tokens of `item` to find the last top-level `AS <ident>` if present.
    let bytes = item.as_bytes();
    let len = bytes.len();
    let mut i = 0usize;
    let mut depth_p = 0i32;
    let mut depth_b = 0i32;
    let mut depth_c = 0i32;
    let mut last_as_pos: Option<(usize, usize)> = None;

    while i < len {
        let b = bytes[i];
        if b == b'\'' || b == b'"' || b == b'`' {
            let q = b;
            i += 1;
            while i < len {
                let ch = item[i..].chars().next().unwrap_or('\0');
                if ch == '\\' && q != b'`' {
                    i += ch.len_utf8();
                    if i < len {
                        let nch = item[i..].chars().next().unwrap_or('\0');
                        i += nch.len_utf8();
                    }
                    continue;
                }
                if ch as u32 == q as u32 {
                    if i + 1 < len && bytes[i + 1] == q {
                        i += 2;
                        continue;
                    }
                    i += 1;
                    break;
                }
                i += ch.len_utf8();
            }
            continue;
        }
        match b {
            b'(' => depth_p += 1,
            b')' => depth_p -= 1,
            b'[' => depth_b += 1,
            b']' => depth_b -= 1,
            b'{' => depth_c += 1,
            b'}' => depth_c -= 1,
            _ if depth_p == 0 && depth_b == 0 && depth_c == 0 && (b.is_ascii_alphabetic() || b == b'_') => {
                let prev_ident = i > 0 && (bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_' || bytes[i - 1] == b'.');
                let w_start = i;
                while i < len && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                    i += 1;
                }
                if !prev_ident && item[w_start..i].eq_ignore_ascii_case("AS") {
                    last_as_pos = Some((w_start, i));
                }
                continue;
            }
            _ => {}
        }
        i += 1;
    }

    if let Some((as_start, as_end)) = last_as_pos {
        let expr_part = item[..as_start].trim();
        let alias_raw = item[as_end..].trim();
        let alias = unquote_ident(alias_raw).ok_or_else(|| {
            syntax_err(
                full_input,
                base_offset,
                format!("invalid column alias '{alias_raw}' in `GRAPH_TABLE ... COLUMNS (...)`"),
                None,
            )
        })?;
        if expr_part.is_empty() {
            return Err(syntax_err(
                full_input,
                base_offset,
                "missing expression before `AS` in `GRAPH_TABLE ... COLUMNS (...)`",
                None,
            ));
        }
        Ok((expr_part.to_string(), alias))
    } else {
        // Default alias: property name for `n.prop`, otherwise expression text if valid identifier
        let default_alias = if let Some((_, prop)) = item.rsplit_once('.') {
            unquote_ident(prop.trim())
        } else {
            unquote_ident(item.trim())
        };
        let Some(alias) = default_alias else {
            return Err(syntax_err(
                full_input,
                base_offset,
                format!(
                    "complex `GRAPH_TABLE` column expression `{item}` requires an explicit `AS <alias>`"
                ),
                Some("write `COLUMNS (<expr> AS <column_name>, ...)`"),
            ));
        };
        Ok((item.to_string(), alias))
    }
}

fn unquote_ident(raw: &str) -> Option<String> {
    if raw.is_empty() {
        return None;
    }
    if (raw.starts_with('"') && raw.ends_with('"') && raw.len() >= 2)
        || (raw.starts_with('`') && raw.ends_with('`') && raw.len() >= 2)
    {
        let inner = &raw[1..raw.len() - 1];
        if inner.is_empty() {
            return None;
        }
        return Some(inner.replace("\"\"", "\"").replace("``", "`"));
    }
    let mut chars = raw.chars();
    let first = chars.next()?;
    if !(first.is_ascii_alphabetic() || first == '_') {
        return None;
    }
    if chars.all(|c| c.is_ascii_alphanumeric() || c == '_') {
        Some(raw.to_string())
    } else {
        None
    }
}

fn extract_bracket_code(msg: &str) -> Option<&'static str> {
    let code = msg.strip_prefix('[')?.split_once(']')?.0;
    match code {
        error_code::SYNTAX => Some(error_code::SYNTAX),
        error_code::SEMANTIC => Some(error_code::SEMANTIC),
        error_code::UNSUPPORTED => Some(error_code::UNSUPPORTED),
        error_code::UNKNOWN_FUNCTION => Some(error_code::UNKNOWN_FUNCTION),
        error_code::BAD_ARGUMENT => Some(error_code::BAD_ARGUMENT),
        error_code::TYPE_MISMATCH => Some(error_code::TYPE_MISMATCH),
        error_code::VARIABLE_NOT_BOUND => Some(error_code::VARIABLE_NOT_BOUND),
        error_code::AGGREGATE_MISUSE => Some(error_code::AGGREGATE_MISUSE),
        error_code::WRITE_IN_READ => Some(error_code::WRITE_IN_READ),
        error_code::INVALID_PATTERN => Some(error_code::INVALID_PATTERN),
        error_code::INVALID_LITERAL => Some(error_code::INVALID_LITERAL),
        error_code::CLAUSE_CONFLICT => Some(error_code::CLAUSE_CONFLICT),
        _ => None,
    }
}

/// Parse a read-only SQL/PGQ statement into a [`SqlStatement`].
pub fn parse_sql(input: &str) -> Result<SqlStatement, SqlError> {
    let tokens = tokenize(input)?;
    let mut parser = Parser::new(input, tokens);
    parser.parse_statement()
}
