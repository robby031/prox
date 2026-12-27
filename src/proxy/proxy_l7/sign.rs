use hmac::{Hmac, KeyInit as _, Mac};
use sha2::Sha256;

pub fn sign(secret: &[u8], timestamp: u64, method: &str, path: &str) -> String {
    let mut mac = Hmac::<Sha256>::new_from_slice(secret).expect("HMAC accepts a key of any length");
    mac.update(format!("{timestamp}\n{method}\n{path}").as_bytes());
    hex::encode(mac.finalize().into_bytes())
}
