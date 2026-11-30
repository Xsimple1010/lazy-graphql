use crate::error::ServiceError;
use surrealdb::types::{Object, SurrealValue, Value};

#[derive(Debug, Clone, Copy)]
enum Op {
    Eq,
    Ne,
    Gt,
    Gte,
    Lt,
    Lte,
}

impl Op {
    fn sql(self) -> &'static str {
        match self {
            Op::Eq => "=",
            Op::Ne => "!=",
            Op::Gt => ">",
            Op::Gte => ">=",
            Op::Lt => "<",
            Op::Lte => "<=",
        }
    }
}

#[derive(Debug, Clone)]
enum Clause {
    Cmp(&'static str, Op, Value),
    IsNone(&'static str),
    NotNone(&'static str),
}

/// Condições (todas combinadas com AND) que um registro precisa cumprir
/// para a operação valer.
///
/// ```ignore
/// Rule::new()
///     .eq("machine_admin.firebase_id", firebase_id)
///     .is_none("claimed_at")
/// ```
#[derive(Debug, Clone, Default)]
pub struct Rule {
    clauses: Vec<Clause>,
}

impl Rule {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn eq<V: SurrealValue>(self, field: &'static str, value: V) -> Self {
        self.cmp(field, Op::Eq, value)
    }
    pub fn ne<V: SurrealValue>(self, field: &'static str, value: V) -> Self {
        self.cmp(field, Op::Ne, value)
    }
    pub fn gt<V: SurrealValue>(self, field: &'static str, value: V) -> Self {
        self.cmp(field, Op::Gt, value)
    }
    pub fn gte<V: SurrealValue>(self, field: &'static str, value: V) -> Self {
        self.cmp(field, Op::Gte, value)
    }
    pub fn lt<V: SurrealValue>(self, field: &'static str, value: V) -> Self {
        self.cmp(field, Op::Lt, value)
    }
    pub fn lte<V: SurrealValue>(self, field: &'static str, value: V) -> Self {
        self.cmp(field, Op::Lte, value)
    }
    pub fn is_none(mut self, field: &'static str) -> Self {
        self.clauses.push(Clause::IsNone(field));
        self
    }
    pub fn not_none(mut self, field: &'static str) -> Self {
        self.clauses.push(Clause::NotNone(field));
        self
    }

    fn cmp<V: SurrealValue>(mut self, field: &'static str, op: Op, value: V) -> Self {
        self.clauses
            .push(Clause::Cmp(field, op, value.into_value()));
        self
    }

    /// Devolve o trecho `WHERE ...` e o objeto com os valores,
    /// que vai em um único parâmetro (`$rule`).
    pub(crate) fn build(&self) -> Result<(String, Value), ServiceError> {
        let mut parts = Vec::new();
        let mut params: Vec<(String, Value)> = Vec::new();

        for (i, clause) in self.clauses.iter().enumerate() {
            match clause {
                Clause::Cmp(field, op, value) => {
                    check_field(field)?;
                    parts.push(format!("{field} {} $rule.v{i}", op.sql()));
                    params.push((format!("v{i}"), value.clone()));
                }
                Clause::IsNone(field) => {
                    check_field(field)?;
                    parts.push(format!("{field} = NONE"));
                }
                Clause::NotNone(field) => {
                    check_field(field)?;
                    parts.push(format!("{field} != NONE"));
                }
            }
        }

        let sql = if parts.is_empty() {
            String::new()
        } else {
            format!("WHERE {}", parts.join(" AND "))
        };
        let values: Object = params.into_iter().collect();
        Ok((sql, Value::Object(values)))
    }
}

/// Só letras, números, `_` e `.` (para navegar links, como `machine_admin.firebase_id`).
fn check_field(field: &str) -> Result<(), ServiceError> {
    let ok = !field.is_empty()
        && field
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '.');
    if ok {
        Ok(())
    } else {
        Err(ServiceError::Validation("campo inválido na regra".into()))
    }
}
