use std::fmt::{Debug, Display};

use async_graphql::{InputValueError, InputValueResult, Scalar, ScalarType, Value as GqlValue};
use surrealdb::Error;
use surrealdb::types::{Kind, RecordId, RecordIdKey, SurrealValue, Table as SurrealTable, Value};
use uuid::Uuid;

use crate::error::ServiceError;

/// ID de qualquer tabela: no banco é um RecordId (tabela + chave UUID),
/// no GraphQL sai como o UUID em texto.
#[derive(Debug, Clone)]
pub struct Id(pub RecordId);

impl Id {
    pub fn new(table: &str, uuid: Uuid) -> Self {
        Self(RecordId {
            table: SurrealTable::from(table),
            key: RecordIdKey::Uuid(uuid.into()),
        })
    }

    pub fn uuid(&self) -> Option<Uuid> {
        match &self.0.key {
            RecordIdKey::Uuid(u) => Some(*u.clone()),
            _ => None,
        }
    }

    /// Como `uuid()`, mas devolve erro em vez de `None`.
    pub fn try_uuid(&self) -> Result<Uuid, ServiceError> {
        self.uuid()
            .ok_or_else(|| ServiceError::Validation("id inválido".into()))
    }
}

impl Display for Id {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

impl Default for Id {
    fn default() -> Self {
        Self::new("invalid table", Uuid::nil())
    }
}

// Banco: delega tudo ao RecordId, sem conversão nenhuma
impl SurrealValue for Id {
    fn kind_of() -> Kind {
        RecordId::kind_of()
    }
    fn into_value(self) -> Value {
        self.0.into_value()
    }
    fn from_value(value: Value) -> Result<Self, Error> {
        RecordId::from_value(value).map(Self)
    }
}

// GraphQL: sai como UUID em texto
#[Scalar(name = "RecordId")]
impl ScalarType for Id {
    fn parse(_: GqlValue) -> InputValueResult<Self> {
        Err(InputValueError::custom(
            "Id é só de saída; receba UUID como entrada",
        ))
    }
    fn to_value(&self) -> GqlValue {
        GqlValue::String(self.uuid().map(|u| u.to_string()).unwrap_or_default())
    }
}

pub trait Entity {
    const TABLE: &'static str;
    const SCHEMA: &'static str;

    fn id(&self) -> &Id;

    fn new_id() -> Id {
        Id::new(Self::TABLE, Uuid::now_v7())
    }

    fn id_of(uuid: Uuid) -> Id {
        Id::new(Self::TABLE, uuid)
    }

    /// Namespace dos ids v5 desta entidade, derivado do nome da tabela.
    /// Sobrescreva se precisar de um valor fixo (veja o aviso abaixo).
    fn namespace() -> Uuid {
        Uuid::new_v5(&Uuid::NAMESPACE_OID, Self::TABLE.as_bytes())
    }

    /// Id determinístico: o mesmo `name` gera sempre o mesmo id.
    fn id_v5(name: &impl Display) -> Id {
        Id::new(
            Self::TABLE,
            Uuid::new_v5(&Self::namespace(), name.to_string().as_bytes()),
        )
    }
}
