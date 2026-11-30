use std::{collections::HashMap, env, sync::LazyLock};

static ENV: LazyLock<HashMap<String, String>> = LazyLock::new(|| env::vars().collect());

pub fn required_env(key: &str) -> String {
    ENV.get(key)
        .cloned()
        .unwrap_or_else(|| panic!("Variável de ambiente {key} não definida"))
}

pub fn optional_env(key: &str) -> Option<String> {
    ENV.get(key).filter(|v| !v.trim().is_empty()).cloned()
}
