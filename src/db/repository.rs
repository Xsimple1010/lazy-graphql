use crate::db::id::Entity;
use crate::db::rules::Rule;
use crate::error::ServiceError;
use async_trait::async_trait;
use surrealdb::Surreal;
use surrealdb::engine::remote::ws::Client;
use surrealdb::types::{Object, RecordId, SurrealValue, Value};
use uuid::Uuid;

fn record_ids<E: Entity>(ids: Vec<Uuid>) -> Vec<RecordId> {
    ids.into_iter().map(|id| E::id_of(id).0).collect()
}

/// `$rule` é o mesmo parâmetro que `Rule::build` usa nos valores.
fn update_each_sql(where_sql: &str) -> String {
    format!(
        "BEGIN;
         FOR $u IN $updates {{
             UPDATE $u.id MERGE $u.patch {where_sql};
         }};
         COMMIT;"
    )
}

#[async_trait]
pub trait Repository: Send + Sync + Clone {
    type Entity: Entity + SurrealValue + Send + Sync + 'static;

    fn db(&self) -> &Surreal<Client>;

    async fn register_schema(&self) -> Result<(), ServiceError> {
        self.db()
            .query(<Self::Entity as Entity>::SCHEMA)
            .await?
            .check()?;
        Ok(())
    }

    fn from_db(db: Surreal<Client>) -> Self
    where
        Self: Sized;

    async fn new(db: Surreal<Client>) -> Result<Self, ServiceError>
    where
        Self: Sized,
    {
        let repo = Self::from_db(db);
        repo.register_schema().await?;
        Ok(repo)
    }

    fn not_found() -> ServiceError
    where
        Self: Sized,
    {
        ServiceError::Validation(format!(
            "{} não encontrado",
            <Self::Entity as Entity>::TABLE
        ))
    }

    fn present_fields<P: SurrealValue>(patch: P) -> Result<Value, ServiceError> {
        let Value::Object(fields) = patch.into_value() else {
            return Err(ServiceError::Validation("patch inválido".into()));
        };
        let present: Object = fields
            .into_iter()
            .filter(|(_, v)| !matches!(v, Value::None))
            .collect();
        Ok(Value::Object(present))
    }

    // ───────────────────────────── create ─────────────────────────────

    async fn create(&self, data: Self::Entity) -> Result<Self::Entity, ServiceError>
    where
        Self: Sized,
    {
        let id = data.id().0.clone();
        let created: Option<Self::Entity> = self.db().create(id).content(data).await?;
        created.ok_or_else(Self::not_found)
    }

    async fn create_many(&self, data: Vec<Self::Entity>) -> Result<Vec<Self::Entity>, ServiceError>
    where
        Self: Sized,
    {
        if data.is_empty() {
            return Ok(Vec::new());
        }
        let created: Vec<Self::Entity> = self
            .db()
            .insert(<Self::Entity as Entity>::TABLE)
            .content(data)
            .await?;
        Ok(created)
    }

    async fn seed(&self, data: Vec<Self::Entity>) -> Result<(), ServiceError>
    where
        Self: Sized,
    {
        if data.is_empty() {
            return Ok(());
        }
        self.db()
            .query(format!(
                "INSERT IGNORE INTO {} $data",
                <Self::Entity as Entity>::TABLE
            ))
            .bind(("data", data))
            .await?
            .check()?;
        Ok(())
    }

    // ───────────────────────────── find ─────────────────────────────

    /// Atalho para `find_one_where(Rule::new().eq(field, value))`.
    async fn find_one<V>(&self, field: &'static str, value: V) -> Result<Self::Entity, ServiceError>
    where
        V: SurrealValue + Send + 'static,
        Self: Sized,
    {
        self.find_one_where(Rule::new().eq(field, value)).await
    }

    /// Primeiro registro que cumpre a regra.
    ///
    /// ```ignore
    /// let m = repo
    ///     .find_one_where(Rule::new().eq("email", email).is_none("deleted_at"))
    ///     .await?;
    /// ```
    async fn find_one_where(&self, rule: Rule) -> Result<Self::Entity, ServiceError>
    where
        Self: Sized,
    {
        let (where_sql, params) = rule.build()?;
        let sql = format!(
            "SELECT * FROM {} {where_sql} LIMIT 1",
            <Self::Entity as Entity>::TABLE
        );
        let found: Option<Self::Entity> = self
            .db()
            .query(sql)
            .bind(("rule", params))
            .await?
            .check()?
            .take(0)?;
        found.ok_or_else(Self::not_found)
    }

    /// Atalho para `find_many_where(Rule::new().eq(field, value), limit)`.
    async fn find_many<V>(
        &self,
        field: &'static str,
        value: V,
        limit: u32,
    ) -> Result<Vec<Self::Entity>, ServiceError>
    where
        V: SurrealValue + Send + 'static,
        Self: Sized,
    {
        self.find_many_where(Rule::new().eq(field, value), limit)
            .await
    }

    /// Todos os registros que cumprem a regra, com limite obrigatório.
    /// Lista vazia não é erro.
    ///
    /// ```ignore
    /// let lista = repo
    ///     .find_many_where(Rule::new().gte("created_at", desde).not_none("email"), 100)
    ///     .await?;
    /// ```
    async fn find_many_where(
        &self,
        rule: Rule,
        limit: u32,
    ) -> Result<Vec<Self::Entity>, ServiceError>
    where
        Self: Sized,
    {
        let (where_sql, params) = rule.build()?;
        let sql = format!(
            "SELECT * FROM {} {where_sql} LIMIT $limit",
            <Self::Entity as Entity>::TABLE
        );
        let found: Vec<Self::Entity> = self
            .db()
            .query(sql)
            .bind(("rule", params))
            .bind(("limit", i64::from(limit)))
            .await?
            .check()?
            .take(0)?;
        Ok(found)
    }

    /// Quantos registros cumprem a regra.
    async fn count_where(&self, rule: Rule) -> Result<u64, ServiceError>
    where
        Self: Sized,
    {
        let (where_sql, params) = rule.build()?;
        let sql = format!(
            "SELECT count() AS total FROM {} {where_sql} GROUP ALL",
            <Self::Entity as Entity>::TABLE
        );
        let total: Option<i64> = self
            .db()
            .query(sql)
            .bind(("rule", params))
            .await?
            .check()?
            .take((0, "total"))?;
        Ok(total.unwrap_or(0).max(0) as u64)
    }

    /// Existe pelo menos um registro que cumpre a regra?
    async fn exists_where(&self, rule: Rule) -> Result<bool, ServiceError>
    where
        Self: Sized,
    {
        let (where_sql, params) = rule.build()?;
        let sql = format!(
            "SELECT VALUE id FROM {} {where_sql} LIMIT 1",
            <Self::Entity as Entity>::TABLE
        );
        let ids: Vec<RecordId> = self
            .db()
            .query(sql)
            .bind(("rule", params))
            .await?
            .check()?
            .take(0)?;
        Ok(!ids.is_empty())
    }

    // ───────────────────────────── update ─────────────────────────────

    /// Atalho: `update_where` com regra vazia.
    async fn update<P>(&self, id: Uuid, patch: P) -> Result<Self::Entity, ServiceError>
    where
        P: SurrealValue + Send + 'static,
        Self: Sized,
    {
        self.update_where(id, patch, Rule::new()).await
    }

    /// Atualiza só se o registro cumprir a regra. Inexistente e
    /// "não cumpre a regra" dão o mesmo erro (`not_found`).
    async fn update_where<P>(
        &self,
        id: Uuid,
        patch: P,
        rule: Rule,
    ) -> Result<Self::Entity, ServiceError>
    where
        P: SurrealValue + Send + 'static,
        Self: Sized,
    {
        let (where_sql, params) = rule.build()?;
        let updated: Vec<Self::Entity> = self
            .db()
            .query(format!("UPDATE $id MERGE $patch {where_sql} RETURN AFTER"))
            .bind(("id", <Self::Entity as Entity>::id_of(id).0))
            .bind(("patch", Self::present_fields(patch)?))
            .bind(("rule", params))
            .await?
            .check()?
            .take(0)?;
        updated.into_iter().next().ok_or_else(Self::not_found)
    }

    /// Atalho: `update_many_where` com regra vazia.
    async fn update_many<P>(
        &self,
        ids: Vec<Uuid>,
        patch: P,
    ) -> Result<Vec<Self::Entity>, ServiceError>
    where
        P: SurrealValue + Send + 'static,
        Self: Sized,
    {
        self.update_many_where(ids, patch, Rule::new()).await
    }

    /// Mesmo patch em vários ids, mas só nos que cumprem a regra.
    /// O resultado pode ser menor que a lista de entrada.
    async fn update_many_where<P>(
        &self,
        ids: Vec<Uuid>,
        patch: P,
        rule: Rule,
    ) -> Result<Vec<Self::Entity>, ServiceError>
    where
        P: SurrealValue + Send + 'static,
        Self: Sized,
    {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let (where_sql, params) = rule.build()?;
        let updated: Vec<Self::Entity> = self
            .db()
            .query(format!("UPDATE $ids MERGE $patch {where_sql} RETURN AFTER"))
            .bind(("ids", record_ids::<Self::Entity>(ids)))
            .bind(("patch", Self::present_fields(patch)?))
            .bind(("rule", params))
            .await?
            .check()?
            .take(0)?;
        Ok(updated)
    }

    /// Atualiza todos os registros da tabela que cumprem a regra (sem lista de ids).
    ///
    /// ```ignore
    /// repo.update_matching(
    ///     AdminPatch { is_verified: Some(true), ..Default::default() },
    ///     Rule::new().eq("domain", "x.com".to_string()),
    /// ).await?;
    /// ```
    async fn update_matching<P>(
        &self,
        patch: P,
        rule: Rule,
    ) -> Result<Vec<Self::Entity>, ServiceError>
    where
        P: SurrealValue + Send + 'static,
        Self: Sized,
    {
        let (where_sql, params) = rule.build()?;
        let updated: Vec<Self::Entity> = self
            .db()
            .query(format!(
                "UPDATE {} MERGE $patch {where_sql} RETURN AFTER",
                <Self::Entity as Entity>::TABLE
            ))
            .bind(("patch", Self::present_fields(patch)?))
            .bind(("rule", params))
            .await?
            .check()?
            .take(0)?;
        Ok(updated)
    }

    /// Atalho: `update_each_where` com regra vazia.
    async fn update_each<P>(&self, items: Vec<(Uuid, P)>) -> Result<Vec<Self::Entity>, ServiceError>
    where
        P: SurrealValue + Send + 'static,
        Self: Sized,
    {
        self.update_each_where(items, Rule::new()).await
    }

    /// Cada registro com o seu patch; a **mesma** regra vale para todos.
    /// Atômico em relação a erros (índice único, ASSERT). Registro que não
    /// cumpre a regra é simplesmente ignorado, sem desfazer os outros.
    async fn update_each_where<P>(
        &self,
        items: Vec<(Uuid, P)>,
        rule: Rule,
    ) -> Result<Vec<Self::Entity>, ServiceError>
    where
        P: SurrealValue + Send + 'static,
        Self: Sized,
    {
        if items.is_empty() {
            return Ok(Vec::new());
        }
        let (where_sql, params) = rule.build()?;

        let ids = record_ids::<Self::Entity>(items.iter().map(|(id, _)| *id).collect());

        let updates = items
            .into_iter()
            .map(|(id, patch)| {
                let update: Object = [
                    (
                        "id".to_string(),
                        <Self::Entity as Entity>::id_of(id).0.into_value(),
                    ),
                    ("patch".to_string(), Self::present_fields(patch)?),
                ]
                .into_iter()
                .collect();
                Ok::<_, ServiceError>(Value::Object(update))
            })
            .collect::<Result<Vec<Value>, ServiceError>>()?;

        self.db()
            .query(update_each_sql(&where_sql))
            .bind(("updates", updates))
            .bind(("rule", params))
            .await?
            .check()?;

        // Devolve só os que realmente cumprem a regra agora.
        // (se a regra depende do estado anterior, o resultado reflete o estado atual)
        let updated: Vec<Self::Entity> = self
            .db()
            .query("SELECT * FROM $ids")
            .bind(("ids", ids))
            .await?
            .check()?
            .take(0)?;
        Ok(updated)
    }

    // ───────────────────────────── delete ─────────────────────────────

    /// Atalho: `delete_where` com regra vazia.
    async fn delete(&self, id: Uuid) -> Result<(), ServiceError>
    where
        Self: Sized,
    {
        self.delete_where(id, Rule::new()).await
    }

    /// Apaga só se o registro cumprir a regra; senão `not_found`.
    async fn delete_where(&self, id: Uuid, rule: Rule) -> Result<(), ServiceError>
    where
        Self: Sized,
    {
        let (where_sql, params) = rule.build()?;
        let deleted: Vec<Self::Entity> = self
            .db()
            .query(format!("DELETE $id {where_sql} RETURN BEFORE"))
            .bind(("id", <Self::Entity as Entity>::id_of(id).0))
            .bind(("rule", params))
            .await?
            .check()?
            .take(0)?;
        deleted
            .into_iter()
            .next()
            .map(|_| ())
            .ok_or_else(Self::not_found)
    }

    /// Atalho: `delete_many_where` com regra vazia.
    async fn delete_many(&self, ids: Vec<Uuid>) -> Result<usize, ServiceError>
    where
        Self: Sized,
    {
        self.delete_many_where(ids, Rule::new()).await
    }

    /// Apaga, entre os ids dados, só os que cumprem a regra. Devolve quantos.
    async fn delete_many_where(&self, ids: Vec<Uuid>, rule: Rule) -> Result<usize, ServiceError>
    where
        Self: Sized,
    {
        if ids.is_empty() {
            return Ok(0);
        }
        let (where_sql, params) = rule.build()?;
        let deleted: Vec<Self::Entity> = self
            .db()
            .query(format!("DELETE $ids {where_sql} RETURN BEFORE"))
            .bind(("ids", record_ids::<Self::Entity>(ids)))
            .bind(("rule", params))
            .await?
            .check()?
            .take(0)?;
        Ok(deleted.len())
    }

    /// Apaga todos os registros da tabela que cumprem a regra.
    /// Regra vazia = apaga a tabela inteira, então é recusada de propósito.
    async fn delete_matching(&self, rule: Rule) -> Result<usize, ServiceError>
    where
        Self: Sized,
    {
        let (where_sql, params) = rule.build()?;
        if where_sql.is_empty() {
            return Err(ServiceError::Validation(
                "delete_matching exige ao menos uma condição".into(),
            ));
        }
        let deleted: Vec<Self::Entity> = self
            .db()
            .query(format!(
                "DELETE {} {where_sql} RETURN BEFORE",
                <Self::Entity as Entity>::TABLE
            ))
            .bind(("rule", params))
            .await?
            .check()?
            .take(0)?;
        Ok(deleted.len())
    }
}
