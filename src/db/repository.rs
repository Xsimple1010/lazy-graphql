use crate::db::id::Entity;
use crate::error::ServiceError;
use async_trait::async_trait;
use surrealdb::Surreal;
use surrealdb::engine::remote::ws::Client;
use surrealdb::types::{Object, SurrealValue, Value};
use uuid::Uuid;

#[async_trait]
pub trait Crud: Send + Sync {
    type Entity: Entity + SurrealValue + Send + Sync + 'static;

    fn db(&self) -> &Surreal<Client>;

    fn not_found() -> ServiceError
    where
        Self: Sized,
    {
        ServiceError::Validation(format!(
            "{} não encontrado",
            <Self::Entity as Entity>::TABLE
        ))
    }

    async fn update<P>(&self, id: Uuid, patch: P) -> Result<Self::Entity, ServiceError>
    where
        P: SurrealValue + Send + 'static,
        Self: Sized,
    {
        let Value::Object(fields) = patch.into_value() else {
            return Err(ServiceError::Validation("patch inválido".into()));
        };

        // só o que veio preenchido; None nunca chega ao banco, então nada é apagado
        let present: Object = fields
            .into_iter()
            .filter(|(_, v)| !matches!(v, Value::None))
            .collect();

        let updated: Option<Self::Entity> = self
            .db()
            .query("UPDATE ONLY $id MERGE $patch")
            .bind(("id", <Self::Entity as Entity>::id_of(id).0))
            .bind(("patch", Value::Object(present)))
            .await?
            .check()?
            .take(0)?;
        updated.ok_or_else(Self::not_found)
    }

    async fn create(&self, data: Self::Entity) -> Result<Self::Entity, ServiceError>
    where
        Self: Sized,
    {
        let id = data.id().0.clone();
        let created: Option<Self::Entity> = self.db().create(id).content(data).await?;
        created.ok_or_else(Self::not_found)
    }

    async fn delete(&self, id: Uuid) -> Result<(), ServiceError>
    where
        Self: Sized,
    {
        let deleted: Option<Self::Entity> = self
            .db()
            .delete(<Self::Entity as Entity>::id_of(id).0)
            .await?;
        deleted.map(|_| ()).ok_or_else(Self::not_found)
    }
}
