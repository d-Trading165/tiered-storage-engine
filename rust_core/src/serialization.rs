use crate::{StorageError, StorageResult};
use serde::{Deserialize, Serialize};
use std::path::Path;
use tokio::fs;
use tracing::{debug, instrument};

/// High-performance serialization engine
pub struct Serializer {
    default_format: SerializationFormat,
}

impl Serializer {
    /// Create new serializer with default format
    pub fn new(default_format: SerializationFormat) -> Self {
        Self { default_format }
    }

    /// Serialize data to bytes using specified format
    #[instrument(skip(self, data))]
    pub fn serialize<T>(&self, data: &T, format: Option<SerializationFormat>) -> StorageResult<Vec<u8>>
    where
        T: Serialize,
    {
        let format = format.unwrap_or(self.default_format);
        
        match format {
            SerializationFormat::Bincode => {
                let serialized = bincode::serialize(data)?;
                debug!("Serialized to bincode: {} bytes", serialized.len());
                Ok(serialized)
            }
            SerializationFormat::Json => {
                let serialized = serde_json::to_vec(data)?;
                debug!("Serialized to JSON: {} bytes", serialized.len());
                Ok(serialized)
            }
            SerializationFormat::JsonPretty => {
                let serialized = serde_json::to_vec_pretty(data)?;
                debug!("Serialized to pretty JSON: {} bytes", serialized.len());
                Ok(serialized)
            }
            SerializationFormat::MessagePack => {
                let serialized = rmp_serde::to_vec(data)
                    .map_err(|e| StorageError::Serialization(bincode::Error::new(bincode::ErrorKind::Custom(e.to_string()))))?;
                debug!("Serialized to MessagePack: {} bytes", serialized.len());
                Ok(serialized)
            }
            SerializationFormat::Cbor => {
                let mut buffer = Vec::new();
                ciborium::ser::into_writer(data, &mut buffer)
                    .map_err(|e| StorageError::Serialization(bincode::Error::new(bincode::ErrorKind::Custom(e.to_string()))))?;
                debug!("Serialized to CBOR: {} bytes", buffer.len());
                Ok(buffer)
            }
        }
    }

    /// Deserialize data from bytes using specified format
    #[instrument(skip(self, data))]
    pub fn deserialize<T>(&self, data: &[u8], format: Option<SerializationFormat>) -> StorageResult<T>
    where
        T: for<'de> Deserialize<'de>,
    {
        let format = format.unwrap_or(self.default_format);
        
        match format {
            SerializationFormat::Bincode => {
                let deserialized = bincode::deserialize(data)?;
                debug!("Deserialized from bincode: {} bytes", data.len());
                Ok(deserialized)
            }
            SerializationFormat::Json | SerializationFormat::JsonPretty => {
                let deserialized = serde_json::from_slice(data)?;
                debug!("Deserialized from JSON: {} bytes", data.len());
                Ok(deserialized)
            }
            SerializationFormat::MessagePack => {
                let deserialized = rmp_serde::from_slice(data)
                    .map_err(|e| StorageError::Serialization(bincode::Error::new(bincode::ErrorKind::Custom(e.to_string()))))?;
                debug!("Deserialized from MessagePack: {} bytes", data.len());
                Ok(deserialized)
            }
            SerializationFormat::Cbor => {
                let deserialized = ciborium::de::from_reader(data)
                    .map_err(|e| StorageError::Serialization(bincode::Error::new(bincode::ErrorKind::Custom(e.to_string()))))?;
                debug!("Deserialized from CBOR: {} bytes", data.len());
                Ok(deserialized)
            }
        }
    }

    /// Serialize and write to file
    #[instrument(skip(self, data))]
    pub async fn serialize_to_file<T>(
        &self,
        data: &T,
        path: &Path,
        format: Option<SerializationFormat>,
    ) -> StorageResult<u64>
    where
        T: Serialize,
    {
        let format = format.unwrap_or_else(|| self.detect_format_from_path(path));
        let serialized = self.serialize(data, Some(format))?;
        
        // Ensure parent directory exists
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).await?;
        }
        
        fs::write(path, &serialized).await?;
        debug!("Wrote serialized data to {}: {} bytes", path.display(), serialized.len());
        
        Ok(serialized.len() as u64)
    }

    /// Read and deserialize from file
    #[instrument(skip(self))]
    pub async fn deserialize_from_file<T>(
        &self,
        path: &Path,
        format: Option<SerializationFormat>,
    ) -> StorageResult<T>
    where
        T: for<'de> Deserialize<'de>,
    {
        let data = fs::read(path).await?;
        let format = format.unwrap_or_else(|| self.detect_format_from_path(path));
        
        debug!("Read file for deserialization: {}: {} bytes", path.display(), data.len());
        self.deserialize(&data, Some(format))
    }

    /// Batch serialize multiple items
    #[instrument(skip(self, items))]
    pub async fn batch_serialize<T>(
        &self,
        items: &[T],
        format: Option<SerializationFormat>,
    ) -> StorageResult<Vec<u8>>
    where
        T: Serialize,
    {
        let format = format.unwrap_or(self.default_format);
        
        // For efficient batch serialization, we'll create a container
        let container = BatchContainerRef {
            items,
            format,
            count: items.len(),
        };
        
        self.serialize(&container, Some(format))
    }

    /// Batch deserialize multiple items
    #[instrument(skip(self, data))]
    pub async fn batch_deserialize<T>(
        &self,
        data: &[u8],
        format: Option<SerializationFormat>,
    ) -> StorageResult<Vec<T>>
    where
        T: for<'de> Deserialize<'de>,
    {
        let format = format.unwrap_or(self.default_format);
        
        let container: BatchContainer<T> = self.deserialize(data, Some(format))?;
        Ok(container.items.into_iter().collect())
    }

    /// Get optimal format for data type and size
    pub fn recommend_format<T>(&self, data: &T, data_size_hint: Option<usize>) -> SerializationFormat
    where
        T: Serialize,
    {
        let size = data_size_hint.unwrap_or(0);
        
        match size {
            // Small data - JSON for readability
            0..=1024 => SerializationFormat::Json,
            // Medium data - MessagePack for efficiency
            1025..=1048576 => SerializationFormat::MessagePack,
            // Large data - Bincode for maximum speed
            _ => SerializationFormat::Bincode,
        }
    }

    /// Convert between formats
    #[instrument(skip(self, data))]
    pub async fn convert_format<T>(
        &self,
        data: &[u8],
        from_format: SerializationFormat,
        to_format: SerializationFormat,
    ) -> StorageResult<Vec<u8>>
    where
        T: for<'de> Deserialize<'de> + Serialize,
    {
        if from_format == to_format {
            return Ok(data.to_vec());
        }
        
        let deserialized: T = self.deserialize(data, Some(from_format))?;
        self.serialize(&deserialized, Some(to_format))
    }

    /// Validate serialized data integrity
    #[instrument(skip(self, data))]
    pub fn validate_data<T>(&self, data: &[u8], format: SerializationFormat) -> StorageResult<bool>
    where
        T: for<'de> Deserialize<'de>,
    {
        match self.deserialize::<T>(data, Some(format)) {
            Ok(_) => Ok(true),
            Err(_) => Ok(false),
        }
    }

    /// Get serialization statistics
    pub fn get_format_stats(&self, data: &[u8]) -> FormatStats {
        let mut stats = FormatStats::default();
        stats.original_size = data.len();
        
        // Test different formats and measure compression
        for format in [
            SerializationFormat::Json,
            SerializationFormat::Bincode,
            SerializationFormat::MessagePack,
            SerializationFormat::Cbor,
        ] {
            // This is a simplified analysis - in practice you'd deserialize and re-serialize
            let compression_ratio = match format {
                SerializationFormat::Json => 1.0,
                SerializationFormat::JsonPretty => 1.2,
                SerializationFormat::Bincode => 0.6,
                SerializationFormat::MessagePack => 0.8,
                SerializationFormat::Cbor => 0.9,
            };
            
            let estimated_size = (data.len() as f32 * compression_ratio) as usize;
            stats.format_sizes.insert(format, estimated_size);
        }
        
        stats
    }

    // Private helper methods

    fn detect_format_from_path(&self, path: &Path) -> SerializationFormat {
        if let Some(ext) = path.extension().and_then(|e| e.to_str()) {
            match ext.to_lowercase().as_str() {
                "json" => SerializationFormat::Json,
                "bin" | "bincode" => SerializationFormat::Bincode,
                "msgpack" | "mp" => SerializationFormat::MessagePack,
                "cbor" => SerializationFormat::Cbor,
                _ => self.default_format,
            }
        } else {
            self.default_format
        }
    }
}

/// Supported serialization formats
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum SerializationFormat {
    /// Binary format - fastest, smallest, not human readable
    Bincode,
    /// JSON format - human readable, widely supported
    Json,
    /// Pretty JSON - human readable with formatting
    JsonPretty,
    /// MessagePack - compact binary format, good balance
    MessagePack,
    /// CBOR - standardized binary format
    Cbor,
}

impl Default for SerializationFormat {
    fn default() -> Self {
        SerializationFormat::Bincode
    }
}

impl std::fmt::Display for SerializationFormat {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SerializationFormat::Bincode => write!(f, "bincode"),
            SerializationFormat::Json => write!(f, "json"),
            SerializationFormat::JsonPretty => write!(f, "json-pretty"),
            SerializationFormat::MessagePack => write!(f, "messagepack"),
            SerializationFormat::Cbor => write!(f, "cbor"),
        }
    }
}

/// Container for batch serialization
#[derive(Serialize, Deserialize)]
struct BatchContainer<T> {
    items: Vec<T>,
    format: SerializationFormat,
    count: usize,
}

/// Borrowed twin of `BatchContainer`, so a batch can be written without cloning it.
/// Field order must match `BatchContainer`: the two share one wire format.
#[derive(Serialize)]
struct BatchContainerRef<'a, T> {
    items: &'a [T],
    format: SerializationFormat,
    count: usize,
}

/// Serialization format statistics
#[derive(Debug, Default)]
pub struct FormatStats {
    pub original_size: usize,
    pub format_sizes: std::collections::HashMap<SerializationFormat, usize>,
}

impl FormatStats {
    /// Get the most efficient format
    pub fn best_format(&self) -> Option<SerializationFormat> {
        self.format_sizes
            .iter()
            .min_by_key(|(_, size)| *size)
            .map(|(format, _)| *format)
    }

    /// Get compression ratio for a format
    pub fn compression_ratio(&self, format: SerializationFormat) -> Option<f32> {
        self.format_sizes.get(&format).map(|size| {
            if self.original_size == 0 {
                1.0
            } else {
                *size as f32 / self.original_size as f32
            }
        })
    }
}

/// Specialized serializers for common data types

/// CSV serializer for tabular data
pub struct CsvSerializer;

impl CsvSerializer {
    /// Serialize rows to CSV format
    pub fn serialize_rows<T>(rows: &[T]) -> StorageResult<Vec<u8>>
    where
        T: Serialize,
    {
        let mut writer = csv::Writer::from_writer(Vec::new());
        
        for row in rows {
            writer.serialize(row)
                .map_err(|e| StorageError::Serialization(bincode::Error::new(bincode::ErrorKind::Custom(e.to_string()))))?;
        }
        
        let data = writer.into_inner()
            .map_err(|e| StorageError::Serialization(bincode::Error::new(bincode::ErrorKind::Custom(e.to_string()))))?;
        
        Ok(data)
    }

    /// Deserialize CSV to rows
    pub fn deserialize_rows<T>(data: &[u8]) -> StorageResult<Vec<T>>
    where
        T: for<'de> Deserialize<'de>,
    {
        let mut reader = csv::Reader::from_reader(data);
        let mut rows = Vec::new();
        
        for result in reader.deserialize() {
            let row: T = result
                .map_err(|e| StorageError::Serialization(bincode::Error::new(bincode::ErrorKind::Custom(e.to_string()))))?;
            rows.push(row);
        }
        
        Ok(rows)
    }
}

/// Parquet serializer for analytical data
pub struct ParquetSerializer;

impl ParquetSerializer {
    /// Convert structured data to Parquet format
    /// Note: This is a placeholder - full Parquet support would require arrow integration
    pub fn serialize_structured<T>(_data: &[T]) -> StorageResult<Vec<u8>>
    where
        T: Serialize,
    {
        // TODO: Implement with Apache Arrow + Parquet
        Err(StorageError::Internal("Parquet serialization not yet implemented".to_string()))
    }

    /// Read Parquet data
    pub fn deserialize_structured<T>(_data: &[u8]) -> StorageResult<Vec<T>>
    where
        T: for<'de> Deserialize<'de>,
    {
        // TODO: Implement with Apache Arrow + Parquet
        Err(StorageError::Internal("Parquet deserialization not yet implemented".to_string()))
    }
}
