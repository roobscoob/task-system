use pbkdf2::pbkdf2_hmac;
use sha2::Sha256;

use crate::task::TaskResult;

pub async fn run(secret: &[u8]) -> TaskResult {
    let secret = secret.to_vec();
    tokio::task::spawn_blocking(move || {
        let salt: [u8; 16] = rand::random();
        let mut digest = [0u8; 32];
        pbkdf2_hmac::<Sha256>(&secret, &salt, 600_000, &mut digest);
        TaskResult::Hash {
            digest: digest.to_vec(),
        }
    })
    .await
    .expect("hash task panicked")
}
