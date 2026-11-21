use async_graphql::{InputValueError, InputValueResult, Scalar, ScalarType, Value as GqlValue};
use surrealdb::Error;
use surrealdb::types::{
    Kind, RecordId, RecordIdKey, SurrealValue, Table as SurrealTable, Value,
};
use uuid::Uuid;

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

/// Uma linha por tabela.
pub trait Entity {
    const TABLE: &'static str;

    fn id(&self) -> &Id;

    fn new_id() -> Id {
        Id::new(Self::TABLE, Uuid::now_v7())
    }
    fn id_of(uuid: Uuid) -> Id {
        Id::new(Self::TABLE, uuid)
    }
}