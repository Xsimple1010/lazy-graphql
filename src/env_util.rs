use std::env;

pub fn required_env(key: &str) -> String {
    env::var(key).unwrap_or_else(|_| panic!("Variável de ambiente {key} não definida"))
}
