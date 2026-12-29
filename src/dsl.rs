use crate::model::{CompOp, ContinuationContract, Expr, Rule, Scalar};

#[derive(Debug, Clone, PartialEq)]
enum Tok {
    Ident(String),
    Str(String),
    Num(f64),
    Duration(i64),
    Op(CompOp),
    LParen,
    RParen,
    Comma,
    And,
    Or,
    When,
    Reason,
    Cooldown,
    True,
    False,
}

pub fn parse_duration_ms(s: &str) -> Result<i64, String> {
    if s.len() < 2 {
        return Err(format!("invalid duration: {}", s));
    }
    let (num_part, mult) = if let Some(n) = s.strip_suffix("ms") {
        (n, 1i64)
    } else if let Some(n) = s.strip_suffix('s') {
        (n, 1_000i64)
    } else if let Some(n) = s.strip_suffix('m') {
        (n, 60_000i64)
    } else if let Some(n) = s.strip_suffix('h') {
        (n, 3_600_000i64)
    } else if let Some(n) = s.strip_suffix('d') {
        (n, 86_400_000i64)
    } else {
        return Err(format!("invalid duration unit: {}", s));
    };
    let val: i64 = num_part
        .parse()
        .map_err(|_| format!("invalid duration number: {}", s))?;
    if val < 0 {
        return Err(format!("negative duration not allowed: {}", s));
    }
    val.checked_mul(mult)
        .ok_or_else(|| format!("duration overflow: {}", s))
}

fn tokenize_line(line: &str) -> Result<Vec<Tok>, String> {
    let chars: Vec<char> = line.chars().collect();
    let mut i = 0;
    let mut toks = Vec::new();
    while i < chars.len() {
        let c = chars[i];
        if c.is_whitespace() {
            i += 1;
            continue;
        }
        match c {
            '(' => {
                toks.push(Tok::LParen);
                i += 1;
            }
            ')' => {
                toks.push(Tok::RParen);
                i += 1;
            }
            ',' => {
                toks.push(Tok::Comma);
                i += 1;
            }
            '"' => {
                i += 1;
                let mut s = String::new();
                let mut closed = false;
                while i < chars.len() {
                    if chars[i] == '"' {
                        i += 1;
                        closed = true;
                        break;
                    }
                    if chars[i] == '\\' && i + 1 < chars.len() {
                        i += 1;
                    }
                    s.push(chars[i]);
                    i += 1;
                }
                if !closed {
                    return Err("unterminated string literal".into());
                }
                toks.push(Tok::Str(s));
            }
            '=' if i + 1 < chars.len() && chars[i + 1] == '=' => {
                toks.push(Tok::Op(CompOp::Eq));
                i += 2;
            }
            '!' if i + 1 < chars.len() && chars[i + 1] == '=' => {
                toks.push(Tok::Op(CompOp::Ne));
                i += 2;
            }
            '>' => {
                if i + 1 < chars.len() && chars[i + 1] == '=' {
                    toks.push(Tok::Op(CompOp::Ge));
                    i += 2;
                } else {
                    toks.push(Tok::Op(CompOp::Gt));
                    i += 1;
                }
            }
            '<' => {
                if i + 1 < chars.len() && chars[i + 1] == '=' {
                    toks.push(Tok::Op(CompOp::Le));
                    i += 2;
                } else {
                    toks.push(Tok::Op(CompOp::Lt));
                    i += 1;
                }
            }
            _ if c.is_ascii_digit() || (c == '-' && i + 1 < chars.len() && chars[i + 1].is_ascii_digit()) => {
                let start = i;
                i += 1;
                while i < chars.len() && (chars[i].is_ascii_alphanumeric() || chars[i] == '.') {
                    i += 1;
                }
                let raw: String = chars[start..i].iter().collect();
                if raw.ends_with("ms")
                    || raw.ends_with('s')
                    || raw.ends_with('m')
                    || raw.ends_with('h')
                    || raw.ends_with('d')
                {
                    toks.push(Tok::Duration(parse_duration_ms(&raw)?));
                } else {
                    let n: f64 = raw
                        .parse()
                        .map_err(|_| format!("invalid number literal: {}", raw))?;
                    toks.push(Tok::Num(n));
                }
            }
            _ if c.is_ascii_alphabetic() || c == '_' => {
                let start = i;
                i += 1;
                while i < chars.len()
                    && (chars[i].is_ascii_alphanumeric() || chars[i] == '_' || chars[i] == '.' || chars[i] == '-')
                {
                    i += 1;
                }
                let raw: String = chars[start..i].iter().collect();
                match raw.as_str() {
                    "AND" | "and" => toks.push(Tok::And),
                    "OR" | "or" => toks.push(Tok::Or),
                    "when" | "WHEN" => toks.push(Tok::When),
                    "reason" | "REASON" => toks.push(Tok::Reason),
                    "cooldown" | "COOLDOWN" => toks.push(Tok::Cooldown),
                    "true" => toks.push(Tok::True),
                    "false" => toks.push(Tok::False),
                    _ => toks.push(Tok::Ident(raw)),
                }
            }
            other => return Err(format!("unexpected character in DSL: '{}'", other)),
        }
    }
    Ok(toks)
}

struct Parser {
    toks: Vec<Tok>,
    pos: usize,
}

impl Parser {
    fn peek(&self) -> Option<&Tok> {
        self.toks.get(self.pos)
    }

    fn next(&mut self) -> Option<Tok> {
        if self.pos < self.toks.len() {
            let t = self.toks[self.pos].clone();
            self.pos += 1;
            Some(t)
        } else {
            None
        }
    }

    fn expect(&mut self, expected: Tok) -> Result<(), String> {
        match self.next() {
            Some(t) if t == expected => Ok(()),
            other => Err(format!("expected {:?}, got {:?}", expected, other)),
        }
    }

    fn split_dotted(ident: &str) -> Result<(String, String), String> {
        let parts: Vec<&str> = ident.splitn(2, '.').collect();
        if parts.len() != 2 || parts[0].is_empty() || parts[1].is_empty() {
            return Err(format!(
                "expected 'source.field' identifier, got '{}'",
                ident
            ));
        }
        Ok((parts[0].to_string(), parts[1].to_string()))
    }

    fn parse_rule(&mut self) -> Result<Rule, String> {
        self.expect(Tok::When)?;
        let expr = self.parse_or()?;
        let mut cooldown_ms = 0i64;
        if matches!(self.peek(), Some(Tok::Cooldown)) {
            self.next();
            match self.next() {
                Some(Tok::Duration(d)) => cooldown_ms = d,
                other => return Err(format!("expected duration after cooldown, got {:?}", other)),
            }
        }
        self.expect(Tok::Reason)?;
        let reason = match self.next() {
            Some(Tok::Str(s)) if !s.trim().is_empty() => s,
            other => return Err(format!("expected non-empty reason string, got {:?}", other)),
        };
        if self.pos != self.toks.len() {
            return Err(format!("unexpected trailing tokens: {:?}", &self.toks[self.pos..]));
        }
        Ok(Rule {
            reason,
            expr,
            cooldown_ms,
        })
    }

    fn parse_or(&mut self) -> Result<Expr, String> {
        let mut left = self.parse_and()?;
        while matches!(self.peek(), Some(Tok::Or)) {
            self.next();
            let right = self.parse_and()?;
            left = Expr::Or(Box::new(left), Box::new(right));
        }
        Ok(left)
    }

    fn parse_and(&mut self) -> Result<Expr, String> {
        let mut left = self.parse_primary()?;
        while matches!(self.peek(), Some(Tok::And)) {
            self.next();
            let right = self.parse_primary()?;
            left = Expr::And(Box::new(left), Box::new(right));
        }
        Ok(left)
    }

    fn parse_scalar(&mut self) -> Result<Scalar, String> {
        match self.next() {
            Some(Tok::Str(s)) => Ok(Scalar::Str(s)),
            Some(Tok::Num(n)) => Ok(Scalar::Num(n)),
            Some(Tok::True) => Ok(Scalar::Bool(true)),
            Some(Tok::False) => Ok(Scalar::Bool(false)),
            other => Err(format!("expected scalar literal, got {:?}", other)),
        }
    }

    fn parse_primary(&mut self) -> Result<Expr, String> {
        match self.next() {
            Some(Tok::LParen) => {
                let inner = self.parse_or()?;
                self.expect(Tok::RParen)?;
                Ok(inner)
            }
            Some(Tok::Ident(name)) => match name.as_str() {
                "changed" => {
                    self.expect(Tok::LParen)?;
                    let target = match self.next() {
                        Some(Tok::Ident(id)) => id,
                        other => return Err(format!("expected source.field in changed(), got {:?}", other)),
                    };
                    self.expect(Tok::RParen)?;
                    let (source, field) = Self::split_dotted(&target)?;
                    Ok(Expr::Changed { source, field })
                }
                "absent" => {
                    self.expect(Tok::LParen)?;
                    let target = match self.next() {
                        Some(Tok::Ident(id)) => id,
                        other => return Err(format!("expected source.event_type in absent(), got {:?}", other)),
                    };
                    self.expect(Tok::Comma)?;
                    let duration_ms = match self.next() {
                        Some(Tok::Duration(d)) if d > 0 => d,
                        other => return Err(format!("expected positive duration in absent(), got {:?}", other)),
                    };
                    self.expect(Tok::RParen)?;
                    let (source, event_type) = Self::split_dotted(&target)?;
                    Ok(Expr::Absent {
                        source,
                        event_type,
                        duration_ms,
                    })
                }
                "sustained" => {
                    self.expect(Tok::LParen)?;
                    let target = match self.next() {
                        Some(Tok::Ident(id)) => id,
                        other => return Err(format!("expected source.field in sustained(), got {:?}", other)),
                    };
                    let (source, field) = Self::split_dotted(&target)?;
                    let op = match self.next() {
                        Some(Tok::Op(op)) => op,
                        other => return Err(format!("expected comparison op in sustained(), got {:?}", other)),
                    };
                    let value = self.parse_scalar()?;
                    self.expect(Tok::Comma)?;
                    let duration_ms = match self.next() {
                        Some(Tok::Duration(d)) if d > 0 => d,
                        other => return Err(format!("expected positive duration in sustained(), got {:?}", other)),
                    };
                    self.expect(Tok::RParen)?;
                    Ok(Expr::Sustained {
                        source,
                        field,
                        op,
                        value,
                        duration_ms,
                    })
                }
                "deadline" => {
                    self.expect(Tok::LParen)?;
                    let duration_ms = match self.next() {
                        Some(Tok::Duration(d)) if d > 0 => d,
                        other => return Err(format!("expected positive duration in deadline(), got {:?}", other)),
                    };
                    self.expect(Tok::RParen)?;
                    Ok(Expr::Deadline { duration_ms })
                }
                other => {
                    let (source, field) = Self::split_dotted(other)?;
                    let op = match self.next() {
                        Some(Tok::Op(op)) => op,
                        t => return Err(format!("expected comparison operator after {}, got {:?}", other, t)),
                    };
                    let value = self.parse_scalar()?;
                    Ok(Expr::Compare {
                        source,
                        field,
                        op,
                        value,
                    })
                }
            },
            other => Err(format!("unexpected token in expression: {:?}", other)),
        }
    }
}

pub fn parse_contract(source: &str, version: i64) -> Result<ContinuationContract, String> {
    let mut rules = Vec::new();
    let mut seen_reasons = std::collections::HashSet::new();
    for (idx, raw_line) in source.lines().enumerate() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let toks = tokenize_line(line)
            .map_err(|e| format!("line {}: {}", idx + 1, e))?;
        let mut p = Parser { toks, pos: 0 };
        let rule = p
            .parse_rule()
            .map_err(|e| format!("line {}: {}", idx + 1, e))?;
        if !seen_reasons.insert(rule.reason.clone()) {
            return Err(format!("line {}: duplicate rule reason '{}'", idx + 1, rule.reason));
        }
        rules.push(rule);
    }
    if rules.is_empty() {
        return Err("contract must contain at least one rule".into());
    }
    Ok(ContinuationContract { version, rules })
}
