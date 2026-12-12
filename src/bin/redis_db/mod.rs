mod stream;

use stream::*;

use itertools::Itertools;
use redis::aio::MultiplexedConnection;
use redis::Client;
use std::env;

pub struct RedisDB {
    pub client: Client,
    pub connection: MultiplexedConnection,
}

#[allow(dead_code)]
impl RedisDB {
    pub async fn new(redis_url: Option<String>) -> redis::RedisResult<Self> {
        let client = Client::open(
            redis_url.unwrap_or_else(|| env::var("REDIS_URL").expect("Missing REDIS_URL env var")),
        )?;
        let connection = client.get_multiplexed_async_connection().await?;
        Ok(Self { client, connection })
    }

    pub async fn reconnect(&mut self) -> redis::RedisResult<()> {
        self.connection = self.client.get_multiplexed_async_connection().await?;
        Ok(())
    }
}

#[allow(dead_code)]
impl RedisDB {
    pub async fn set(&mut self, key: &str, value: &str) -> redis::RedisResult<String> {
        redis::cmd("SET")
            .arg(key)
            .arg(value)
            .query_async(&mut self.connection)
            .await
    }

    pub async fn get(&mut self, key: &str) -> redis::RedisResult<String> {
        redis::cmd("GET")
            .arg(key)
            .query_async(&mut self.connection)
            .await
    }

    pub async fn xadd(
        &mut self,
        key: &str,
        id: &str,
        data: &[(String, String)],
        max_len: Option<usize>,
    ) -> redis::RedisResult<String> {
        if let Some(max_len) = max_len {
            redis::cmd("XADD")
                .arg(key)
                .arg("MAXLEN")
                .arg("~")
                .arg(max_len)
                .arg(id)
                .arg(data)
                .query_async(&mut self.connection)
                .await
        } else {
            redis::cmd("XADD")
                .arg(key)
                .arg(id)
                .arg(data)
                .query_async(&mut self.connection)
                .await
        }
    }

    pub async fn xread(
        &mut self,
        count: usize,
        block_ms: usize,
        key: &str,
        id: &str,
    ) -> redis::RedisResult<Vec<(String, Vec<(String, String)>)>> {
        let streams: Vec<Stream> = redis::cmd("XREAD")
            .arg("COUNT")
            .arg(count)
            .arg("BLOCK")
            .arg(block_ms)
            .arg("STREAMS")
            .arg(key)
            .arg(id)
            .query_async(&mut self.connection)
            .await?;
        // Taking the first stream
        let stream = match streams.into_iter().next() {
            Some(stream) => stream,
            None => return Ok(vec![]),
        };
        Ok(stream
            .entries
            .into_iter()
            .map(|entry| {
                let id = entry.id().unwrap();
                let key_values = entry
                    .key_values
                    .into_iter()
                    .map(|v| redis::from_redis_value::<String>(&v).unwrap())
                    .tuples()
                    .collect();
                (id, key_values)
            })
            .collect())
    }

    pub async fn first_id(&mut self, key: &str) -> redis::RedisResult<Option<String>> {
        let entries: Vec<Entry> = redis::cmd("XRANGE")
            .arg(key)
            .arg("-")
            .arg("+")
            .arg("COUNT")
            .arg(1)
            .query_async(&mut self.connection)
            .await?;
        Ok(entries.first().map(|e| e.id().unwrap()))
    }

    pub async fn last_id(&mut self, key: &str) -> redis::RedisResult<Option<String>> {
        let entries: Vec<Entry> = redis::cmd("XREVRANGE")
            .arg(key)
            .arg("+")
            .arg("-")
            .arg("COUNT")
            .arg(1)
            .query_async(&mut self.connection)
            .await?;
        Ok(entries.first().map(|e| e.id().unwrap()))
    }

    /// Same as `last_id`, but only the id crosses the network. `last_id` downloads the whole entry,
    /// which for a block takes several round trips. Falls back to it where scripts are not allowed.
    pub async fn last_id_only(&mut self, key: &str) -> redis::RedisResult<Option<String>> {
        let res = redis::cmd("EVAL")
            .arg(
                "local e = redis.call('XREVRANGE', KEYS[1], '+', '-', 'COUNT', 1) \
                 return e[1] and e[1][1]",
            )
            .arg(1)
            .arg(key)
            .query_async(&mut self.connection)
            .await;
        match res {
            Err(err) if err.kind() != redis::ErrorKind::IoError => self.last_id(key).await,
            res => res,
        }
    }
}

#[macro_export]
macro_rules! with_retries {
    ($db: expr, $f_async: expr) => {
        {
            let mut delay = tokio::time::Duration::from_millis(100);
            let max_retries = 10;
            let mut i = 0;
            loop {
                match $f_async(&mut $db.connection).await {
                    Ok(v) => break Ok(v),
                    Err(err) => {
                        tracing::log::error!(target: "redis", "Attempt #{}: {}", i, err);
                        tokio::time::sleep(delay).await;
                        let _ = $db.reconnect().await;
                        delay *= 2;
                        if i == max_retries - 1 {
                            break Err(err);
                        }
                    }
                };
                i += 1;
            }
        }
    };
}
