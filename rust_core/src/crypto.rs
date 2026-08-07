use crate::{StorageError, StorageResult, StorageConfig};
use std::sync::Arc;
use aes_gcm::{
    aead::{Aead, AeadCore, KeyInit, OsRng},
    Aes256Gcm, Key, Nonce,
};
use argon2::{Argon2, PasswordHash, PasswordHasher, PasswordVerifier, password_hash::{rand_core::RngCore, SaltString}};
use blake3::Hasher;
use rsa::{RsaPrivateKey, RsaPublicKey, Oaep, sha2::Sha256};
use x25519_dalek::{EphemeralSecret, PublicKey as X25519PublicKey, StaticSecret};
use rand::rngs::OsRng as RandOsRng;
use tracing::{debug, instrument, warn};
use std::collections::HashMap;
use uuid::Uuid;
use zeroize::Zeroize;

/// Comprehensive cryptography manager for secure storage
pub struct CryptoManager {
    config: Arc<StorageConfig>,
    master_key: MasterKey,
    key_derivation: KeyDerivation,
    key_cache: HashMap<String, DerivedKey>,
    rsa_keypair: Option<RsaKeyPair>,
}

impl CryptoManager {
    /// Create new crypto manager
    #[instrument(skip(config, password))]
    pub async fn new(config: Arc<StorageConfig>, password: Option<&str>) -> StorageResult<Self> {
        debug!("Initializing crypto manager");
        
        let master_key = if let Some(pwd) = password {
            MasterKey::derive_from_password(pwd)?
        } else {
            MasterKey::generate()?
        };

        let key_derivation = KeyDerivation::new(&config.encryption.algorithm)?;
        
        // Generate RSA keypair if asymmetric encryption is enabled
        let rsa_keypair = if config.encryption.asymmetric_enabled {
            Some(RsaKeyPair::generate(config.encryption.rsa_key_size)?)
        } else {
            None
        };

        Ok(Self {
            config,
            master_key,
            key_derivation,
            key_cache: HashMap::new(),
            rsa_keypair,
        })
    }

    /// Initialize crypto manager
    #[instrument(skip(self))]
    pub async fn initialize(&mut self) -> StorageResult<()> {
        debug!("Crypto manager initialized");
        
        // Pre-derive commonly used keys
        if self.config.encryption.key_caching_enabled {
            self.pre_derive_keys().await?;
        }
        
        // Start key rotation if enabled
        if self.config.encryption.key_rotation_enabled {
            self.start_key_rotation_task().await?;
        }
        
        Ok(())
    }

    /// Encrypt data with AES-256-GCM
    #[instrument(skip(self, data))]
    pub async fn encrypt_data(
        &mut self,
        data: &[u8],
        context: &str,
    ) -> StorageResult<EncryptedData> {
        let key = self.get_or_derive_key(context).await?;
        
        let cipher = Aes256Gcm::new(&key.key);
        let nonce = Aes256Gcm::generate_nonce(&mut OsRng);
        
        let ciphertext = cipher
            .encrypt(&nonce, data)
            .map_err(|e| StorageError::CryptoError {
                message: format!("Encryption failed: {}", e),
            })?;

        let encrypted = EncryptedData {
            ciphertext,
            nonce: nonce.to_vec(),
            key_id: key.id.clone(),
            algorithm: EncryptionAlgorithm::Aes256Gcm,
            metadata: self.create_encryption_metadata(context),
        };

        debug!("Data encrypted successfully with key: {}", key.id);
        Ok(encrypted)
    }

    /// Decrypt data
    #[instrument(skip(self, encrypted_data))]
    pub async fn decrypt_data(
        &mut self,
        encrypted_data: &EncryptedData,
    ) -> StorageResult<Vec<u8>> {
        let key = self.get_key_by_id(&encrypted_data.key_id).await?;
        
        let cipher = Aes256Gcm::new(&key.key);
        let nonce = Nonce::from_slice(&encrypted_data.nonce);
        
        let plaintext = cipher
            .decrypt(nonce, encrypted_data.ciphertext.as_ref())
            .map_err(|e| StorageError::CryptoError {
                message: format!("Decryption failed: {}", e),
            })?;

        debug!("Data decrypted successfully with key: {}", encrypted_data.key_id);
        Ok(plaintext)
    }

    /// Encrypt large file in chunks
    #[instrument(skip(self, data))]
    pub async fn encrypt_file_chunked(
        &mut self,
        data: &[u8],
        context: &str,
        chunk_size: usize,
    ) -> StorageResult<ChunkedEncryptedData> {
        let key = self.get_or_derive_key(context).await?;
        let cipher = Aes256Gcm::new(&key.key);
        
        let mut encrypted_chunks = Vec::new();
        let mut chunk_nonces = Vec::new();
        
        for chunk in data.chunks(chunk_size) {
            let nonce = Aes256Gcm::generate_nonce(&mut OsRng);
            let ciphertext = cipher
                .encrypt(&nonce, chunk)
                .map_err(|e| StorageError::CryptoError {
                    message: format!("Chunk encryption failed: {}", e),
                })?;
            
            encrypted_chunks.push(ciphertext);
            chunk_nonces.push(nonce.to_vec());
        }

        let chunked_data = ChunkedEncryptedData {
            chunks: encrypted_chunks,
            nonces: chunk_nonces,
            key_id: key.id.clone(),
            algorithm: EncryptionAlgorithm::Aes256Gcm,
            chunk_size,
            original_size: data.len(),
            metadata: self.create_encryption_metadata(context),
        };

        debug!(
            "File encrypted in {} chunks with key: {}",
            chunked_data.chunks.len(),
            key.id
        );
        
        Ok(chunked_data)
    }

    /// Decrypt chunked file
    #[instrument(skip(self, chunked_data))]
    pub async fn decrypt_file_chunked(
        &mut self,
        chunked_data: &ChunkedEncryptedData,
    ) -> StorageResult<Vec<u8>> {
        let key = self.get_key_by_id(&chunked_data.key_id).await?;
        let cipher = Aes256Gcm::new(&key.key);
        
        let mut decrypted_data = Vec::with_capacity(chunked_data.original_size);
        
        for (chunk, nonce_bytes) in chunked_data.chunks.iter().zip(&chunked_data.nonces) {
            let nonce = Nonce::from_slice(nonce_bytes);
            let plaintext = cipher
                .decrypt(nonce, chunk.as_ref())
                .map_err(|e| StorageError::CryptoError {
                    message: format!("Chunk decryption failed: {}", e),
                })?;
            
            decrypted_data.extend_from_slice(&plaintext);
        }

        debug!(
            "File decrypted from {} chunks with key: {}",
            chunked_data.chunks.len(),
            chunked_data.key_id
        );
        
        Ok(decrypted_data)
    }

    /// Encrypt data with RSA (for small data like keys)
    #[instrument(skip(self, data))]
    pub async fn encrypt_with_rsa(
        &self,
        data: &[u8],
        public_key: Option<&RsaPublicKey>,
    ) -> StorageResult<Vec<u8>> {
        let key_to_use = match public_key {
            Some(key) => key,
            None => &self.rsa_keypair
                .as_ref()
                .ok_or_else(|| StorageError::CryptoError {
                    message: "RSA keypair not available".to_string(),
                })?
                .public_key,
        };

        let padding = Oaep::new::<Sha256>();
        let mut rng = RandOsRng;
        
        let encrypted = key_to_use
            .encrypt(&mut rng, padding, data)
            .map_err(|e| StorageError::CryptoError {
                message: format!("RSA encryption failed: {}", e),
            })?;

        debug!("Data encrypted with RSA");
        Ok(encrypted)
    }

    /// Decrypt data with RSA
    #[instrument(skip(self, encrypted_data))]
    pub async fn decrypt_with_rsa(&self, encrypted_data: &[u8]) -> StorageResult<Vec<u8>> {
        let keypair = self.rsa_keypair
            .as_ref()
            .ok_or_else(|| StorageError::CryptoError {
                message: "RSA keypair not available".to_string(),
            })?;

        let padding = Oaep::new::<Sha256>();
        
        let decrypted = keypair.private_key
            .decrypt(padding, encrypted_data)
            .map_err(|e| StorageError::CryptoError {
                message: format!("RSA decryption failed: {}", e),
            })?;

        debug!("Data decrypted with RSA");
        Ok(decrypted)
    }

    /// Generate hash of data
    #[instrument(skip(data))]
    pub fn hash_data(data: &[u8]) -> String {
        let mut hasher = Hasher::new();
        hasher.update(data);
        hasher.finalize().to_hex().to_string()
    }

    /// Verify hash of data
    #[instrument(skip(data))]
    pub fn verify_hash(data: &[u8], expected_hash: &str) -> bool {
        let actual_hash = Self::hash_data(data);
        actual_hash == expected_hash
    }

    /// Generate cryptographically secure random bytes
    pub fn generate_random_bytes(length: usize) -> Vec<u8> {
        let mut bytes = vec![0u8; length];
        OsRng.fill_bytes(&mut bytes);
        bytes
    }

    /// Derive key for specific context
    #[instrument(skip(self, password))]
    pub async fn derive_key_from_password(
        &self,
        password: &str,
        salt: &[u8],
        context: &str,
    ) -> StorageResult<DerivedKey> {
        let argon2 = Argon2::default();
        let salt_string = SaltString::encode_b64(salt)
            .map_err(|e| StorageError::CryptoError {
                message: format!("Salt encoding failed: {}", e),
            })?;

        let password_hash = argon2
            .hash_password(password.as_bytes(), &salt_string)
            .map_err(|e| StorageError::CryptoError {
                message: format!("Password hashing failed: {}", e),
            })?;

        let key_bytes = password_hash.hash
            .ok_or_else(|| StorageError::CryptoError {
                message: "Hash extraction failed".to_string(),
            })?
            .as_bytes();

        // Ensure we have exactly 32 bytes for AES-256
        let mut key_array = [0u8; 32];
        let copy_len = key_bytes.len().min(32);
        key_array[..copy_len].copy_from_slice(&key_bytes[..copy_len]);

        let derived_key = DerivedKey {
            id: format!("derived-{}", Self::hash_data(context.as_bytes())),
            key: Key::<Aes256Gcm>::from_slice(&key_array).clone(),
            context: context.to_string(),
            created_at: chrono::Utc::now(),
            expires_at: None,
        };

        debug!("Key derived from password for context: {}", context);
        Ok(derived_key)
    }

    /// Rotate encryption keys
    #[instrument(skip(self))]
    pub async fn rotate_keys(&mut self) -> StorageResult<KeyRotationResult> {
        debug!("Starting key rotation");
        
        let mut result = KeyRotationResult::default();
        
        // Generate new master key
        let old_master_key = std::mem::replace(&mut self.master_key, MasterKey::generate()?);
        result.master_key_rotated = true;
        
        // Clear key cache to force re-derivation with new master key
        let old_cache_size = self.key_cache.len();
        self.key_cache.clear();
        result.cached_keys_cleared = old_cache_size;
        
        // Generate new RSA keypair if enabled
        if self.config.encryption.asymmetric_enabled {
            self.rsa_keypair = Some(RsaKeyPair::generate(self.config.encryption.rsa_key_size)?);
            result.rsa_key_rotated = true;
        }
        
        // Securely clear old master key
        drop(old_master_key);
        
        debug!("Key rotation completed: {:?}", result);
        Ok(result)
    }

    /// Get public key for external encryption
    pub fn get_public_key(&self) -> StorageResult<&RsaPublicKey> {
        self.rsa_keypair
            .as_ref()
            .map(|kp| &kp.public_key)
            .ok_or_else(|| StorageError::CryptoError {
                message: "RSA keypair not available".to_string(),
            })
    }

    /// Export encrypted backup of keys
    #[instrument(skip(self, backup_password))]
    pub async fn export_key_backup(&self, backup_password: &str) -> StorageResult<Vec<u8>> {
        let backup_data = KeyBackup {
            master_key_hash: Self::hash_data(&self.master_key.key),
            rsa_private_key: self.rsa_keypair
                .as_ref()
                .map(|kp| kp.private_key.to_pkcs1_der().unwrap().as_bytes().to_vec()),
            created_at: chrono::Utc::now(),
        };

        let serialized = serde_json::to_vec(&backup_data)
            .map_err(|e| StorageError::CryptoError {
                message: format!("Backup serialization failed: {}", e),
            })?;

        // Encrypt backup with provided password
        let salt = Self::generate_random_bytes(16);
        let backup_key = self.derive_key_from_password(backup_password, &salt, "backup").await?;
        
        let cipher = Aes256Gcm::new(&backup_key.key);
        let nonce = Aes256Gcm::generate_nonce(&mut OsRng);
        
        let encrypted_backup = cipher
            .encrypt(&nonce, serialized.as_ref())
            .map_err(|e| StorageError::CryptoError {
                message: format!("Backup encryption failed: {}", e),
            })?;

        // Combine salt, nonce, and encrypted data
        let mut result = Vec::new();
        result.extend_from_slice(&salt);
        result.extend_from_slice(&nonce);
        result.extend_from_slice(&encrypted_backup);

        debug!("Key backup exported successfully");
        Ok(result)
    }

    // Private helper methods

    async fn get_or_derive_key(&mut self, context: &str) -> StorageResult<&DerivedKey> {
        let key_id = format!("ctx-{}", Self::hash_data(context.as_bytes()));
        
        if !self.key_cache.contains_key(&key_id) {
            let derived_key = self.key_derivation.derive_key(&self.master_key, context)?;
            self.key_cache.insert(key_id.clone(), derived_key);
        }
        
        Ok(self.key_cache.get(&key_id).unwrap())
    }

    async fn get_key_by_id(&mut self, key_id: &str) -> StorageResult<&DerivedKey> {
        if let Some(key) = self.key_cache.get(key_id) {
            Ok(key)
        } else {
            Err(StorageError::CryptoError {
                message: format!("Key not found: {}", key_id),
            })
        }
    }

    fn create_encryption_metadata(&self, context: &str) -> serde_json::Value {
        serde_json::json!({
            "context": context,
            "timestamp": chrono::Utc::now(),
            "algorithm": "AES-256-GCM",
            "key_derivation": "BLAKE3-KDF"
        })
    }

    async fn pre_derive_keys(&mut self) -> StorageResult<()> {
        let common_contexts = ["file-data", "metadata", "index", "backup"];
        
        for context in &common_contexts {
            self.get_or_derive_key(context).await?;
        }
        
        debug!("Pre-derived {} keys", common_contexts.len());
        Ok(())
    }

    async fn start_key_rotation_task(&self) -> StorageResult<()> {
        let rotation_interval_days = self.config.encryption.key_rotation_interval_days;
        debug!("Key rotation scheduled every {} days", rotation_interval_days);
        
        // In a real implementation, you'd spawn a background task here
        // tokio::spawn(async move { ... });
        
        Ok(())
    }
}

/// Master key for encryption
#[derive(Clone)]
pub struct MasterKey {
    key: [u8; 32],
    created_at: chrono::DateTime<chrono::Utc>,
}

impl MasterKey {
    fn generate() -> StorageResult<Self> {
        let mut key = [0u8; 32];
        OsRng.fill_bytes(&mut key);
        
        Ok(Self {
            key,
            created_at: chrono::Utc::now(),
        })
    }

    fn derive_from_password(password: &str) -> StorageResult<Self> {
        let salt = b"data-storage-salt"; // In production, use a configurable salt
        let argon2 = Argon2::default();
        
        let salt_string = SaltString::encode_b64(salt)
            .map_err(|e| StorageError::CryptoError {
                message: format!("Salt encoding failed: {}", e),
            })?;

        let password_hash = argon2
            .hash_password(password.as_bytes(), &salt_string)
            .map_err(|e| StorageError::CryptoError {
                message: format!("Password hashing failed: {}", e),
            })?;

        let hash_bytes = password_hash.hash
            .ok_or_else(|| StorageError::CryptoError {
                message: "Hash extraction failed".to_string(),
            })?
            .as_bytes();

        let mut key = [0u8; 32];
        let copy_len = hash_bytes.len().min(32);
        key[..copy_len].copy_from_slice(&hash_bytes[..copy_len]);

        Ok(Self {
            key,
            created_at: chrono::Utc::now(),
        })
    }
}

impl Drop for MasterKey {
    fn drop(&mut self) {
        self.key.zeroize();
    }
}

/// Key derivation manager
pub struct KeyDerivation {
    algorithm: String,
}

impl KeyDerivation {
    fn new(algorithm: &str) -> StorageResult<Self> {
        Ok(Self {
            algorithm: algorithm.to_string(),
        })
    }

    fn derive_key(&self, master_key: &MasterKey, context: &str) -> StorageResult<DerivedKey> {
        // Use BLAKE3 for key derivation
        let mut hasher = Hasher::new();
        hasher.update(&master_key.key);
        hasher.update(context.as_bytes());
        
        let derived_hash = hasher.finalize();
        let key_bytes = derived_hash.as_bytes();
        
        let key = Key::<Aes256Gcm>::from_slice(key_bytes).clone();
        
        Ok(DerivedKey {
            id: format!("derived-{}", derived_hash.to_hex()),
            key,
            context: context.to_string(),
            created_at: chrono::Utc::now(),
            expires_at: None,
        })
    }
}

/// Derived encryption key
pub struct DerivedKey {
    pub id: String,
    pub key: Key<Aes256Gcm>,
    pub context: String,
    pub created_at: chrono::DateTime<chrono::Utc>,
    pub expires_at: Option<chrono::DateTime<chrono::Utc>>,
}

impl Drop for DerivedKey {
    fn drop(&mut self) {
        // Zeroize sensitive data
        // Note: Key<Aes256Gcm> doesn't implement Zeroize directly
        // In production, you'd want a custom wrapper that does
    }
}

/// RSA keypair for asymmetric encryption
pub struct RsaKeyPair {
    pub private_key: RsaPrivateKey,
    pub public_key: RsaPublicKey,
}

impl RsaKeyPair {
    fn generate(key_size: usize) -> StorageResult<Self> {
        let mut rng = RandOsRng;
        let private_key = RsaPrivateKey::new(&mut rng, key_size)
            .map_err(|e| StorageError::CryptoError {
                message: format!("RSA key generation failed: {}", e),
            })?;
        
        let public_key = RsaPublicKey::from(&private_key);
        
        Ok(Self {
            private_key,
            public_key,
        })
    }
}

/// Encryption algorithms
#[derive(Debug, Clone, Copy, serde::Serialize, serde::Deserialize)]
pub enum EncryptionAlgorithm {
    Aes256Gcm,
    ChaCha20Poly1305,
    Rsa2048,
    Rsa4096,
}

/// Encrypted data structure
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct EncryptedData {
    pub ciphertext: Vec<u8>,
    pub nonce: Vec<u8>,
    pub key_id: String,
    pub algorithm: EncryptionAlgorithm,
    pub metadata: serde_json::Value,
}

/// Chunked encrypted data for large files
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ChunkedEncryptedData {
    pub chunks: Vec<Vec<u8>>,
    pub nonces: Vec<Vec<u8>>,
    pub key_id: String,
    pub algorithm: EncryptionAlgorithm,
    pub chunk_size: usize,
    pub original_size: usize,
    pub metadata: serde_json::Value,
}

/// Key rotation result
#[derive(Debug, Default)]
pub struct KeyRotationResult {
    pub master_key_rotated: bool,
    pub rsa_key_rotated: bool,
    pub cached_keys_cleared: usize,
}

/// Key backup structure
#[derive(serde::Serialize, serde::Deserialize)]
struct KeyBackup {
    master_key_hash: String,
    rsa_private_key: Option<Vec<u8>>,
    created_at: chrono::DateTime<chrono::Utc>,
}
