// SPDX-License-Identifier: AGPL-3.0-only

use std::env;

use galtcore::libp2p::identity::{self, Keypair};
use sqlx::migrate::{MigrateDatabase, Migrator};
use sqlx::sqlite::SqlitePool;
use sqlx::{Pool, Sqlite};

static MIGRATOR: Migrator = sqlx::migrate!(); // defaults to "./migrations"

pub struct Db {
    pool: Pool<Sqlite>,
}

impl Db {
    pub async fn get() -> anyhow::Result<Self> {
        //FIXME: create DB in HOME
        let uri = env::var("DATABASE_URL").unwrap_or_else(|_| "sqlite:galt.db".to_string());
        Self::connect(&uri).await
    }

    pub async fn connect(uri: &str) -> anyhow::Result<Self> {
        if !Sqlite::database_exists(uri).await? {
            Sqlite::create_database(uri).await?;
        }
        let pool = SqlitePool::connect(uri).await?;
        MIGRATOR.run(&pool).await?;
        Ok(Self { pool })
    }

    pub async fn get_or_create_org_keypair(&mut self) -> anyhow::Result<Keypair> {
        let mut c = self.pool.acquire().await?;
        let r: Option<Vec<u8>> =
            sqlx::query_scalar("select keypair from keypairs where name = 'org'")
                .fetch_optional(&mut *c)
                .await?;
        let k = match r {
            Some(keypair) => identity::Keypair::from_protobuf_encoding(&keypair)?,
            None => {
                let k = identity::Keypair::generate_ed25519();
                let blob = k.to_protobuf_encoding()?;
                sqlx::query("insert into keypairs (keypair, name) values (?, 'org')")
                    .bind(blob)
                    .execute(&mut *c)
                    .await?;
                k
            }
        };

        Ok(k)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn org_keypair_persists() -> anyhow::Result<()> {
        let rt = galtcore::tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        rt.block_on(async {
            let mut db = Db::connect("sqlite::memory:").await?;
            let first = db.get_or_create_org_keypair().await?;
            let second = db.get_or_create_org_keypair().await?;
            assert_eq!(first.public(), second.public());
            Ok(())
        })
    }
}
