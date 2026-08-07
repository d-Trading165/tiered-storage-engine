use crate::{StorageError, StorageResult, StorageConfig};
use std::io::{Read, Write};
use std::sync::Arc;
use tracing::{debug, instrument, warn};
use rayon::prelude::*;

/// Comprehensive compression manager
pub struct CompressionManager {
    config: Arc<StorageConfig>,
    statistics: CompressionStatistics,
}

impl CompressionManager {
    /// Create new compression manager
    pub fn new(config: Arc<StorageConfig>) -> Self {
        Self {
            config,
            statistics: CompressionStatistics::default(),
        }
    }

    /// Initialize compression manager
    #[instrument(skip(self))]
    pub async fn initialize(&mut self) -> StorageResult<()> {
        debug!("Compression manager initialized");
        Ok(())
    }

    /// Compress data using the configured algorithm
    #[instrument(skip(self, data))]
    pub async fn compress_data(
        &mut self,
        data: &[u8],
        compression_type: Option<CompressionType>,
    ) -> StorageResult<CompressedData> {
        let compression_to_use = compression_type
            .unwrap_or_else(|| self.determine_optimal_compression(data));

        let start_time = std::time::Instant::now();
        let original_size = data.len();

        let compressed_data = match compression_to_use {
            CompressionType::Zstd => self.compress_zstd(data).await?,
            CompressionType::Gzip => self.compress_gzip(data).await?,
            CompressionType::Lz4 => self.compress_lz4(data).await?,
            CompressionType::Brotli => self.compress_brotli(data).await?,
            CompressionType::None => data.to_vec(),
        };

        let compression_time = start_time.elapsed();
        let compressed_size = compressed_data.len();
        let ratio = if original_size > 0 {
            compressed_size as f64 / original_size as f64
        } else {
            1.0
        };

        // Update statistics
        self.update_compression_stats(
            compression_to_use,
            original_size,
            compressed_size,
            compression_time,
        );

        let result = CompressedData {
            data: compressed_data,
            original_size,
            compressed_size,
            compression_type: compression_to_use,
            compression_ratio: ratio,
            compression_time_ms: compression_time.as_millis() as u64,
            metadata: self.create_compression_metadata(compression_to_use, original_size),
        };

        debug!(
            "Data compressed with {:?}: {} -> {} bytes (ratio: {:.2})",
            compression_to_use, original_size, compressed_size, ratio
        );

        Ok(result)
    }

    /// Decompress data
    #[instrument(skip(self, compressed_data))]
    pub async fn decompress_data(
        &self,
        compressed_data: &CompressedData,
    ) -> StorageResult<Vec<u8>> {
        let start_time = std::time::Instant::now();

        let decompressed = match compressed_data.compression_type {
            CompressionType::Zstd => self.decompress_zstd(&compressed_data.data).await?,
            CompressionType::Gzip => self.decompress_gzip(&compressed_data.data).await?,
            CompressionType::Lz4 => self.decompress_lz4(&compressed_data.data).await?,
            CompressionType::Brotli => self.decompress_brotli(&compressed_data.data).await?,
            CompressionType::None => compressed_data.data.clone(),
        };

        let decompression_time = start_time.elapsed();

        // Verify decompressed size matches expected
        if decompressed.len() != compressed_data.original_size {
            return Err(StorageError::CompressionError {
                message: format!(
                    "Decompressed size mismatch: expected {}, got {}",
                    compressed_data.original_size,
                    decompressed.len()
                ),
            });
        }

        debug!(
            "Data decompressed with {:?}: {} -> {} bytes in {:?}",
            compressed_data.compression_type,
            compressed_data.compressed_size,
            decompressed.len(),
            decompression_time
        );

        Ok(decompressed)
    }

    /// Compress large data in parallel chunks
    #[instrument(skip(self, data))]
    pub async fn compress_chunked(
        &mut self,
        data: &[u8],
        chunk_size: usize,
        compression_type: Option<CompressionType>,
    ) -> StorageResult<ChunkedCompressedData> {
        let compression_to_use = compression_type
            .unwrap_or_else(|| self.determine_optimal_compression(data));

        let start_time = std::time::Instant::now();
        let original_size = data.len();

        // Process chunks in parallel
        let chunks: Vec<&[u8]> = data.chunks(chunk_size).collect();
        let compressed_chunks: Result<Vec<_>, _> = chunks
            .par_iter()
            .map(|chunk| self.compress_chunk_sync(chunk, compression_to_use))
            .collect();

        let compressed_chunks = compressed_chunks?;
        let total_compressed_size: usize = compressed_chunks.iter().map(|c| c.len()).sum();
        let compression_time = start_time.elapsed();

        let ratio = if original_size > 0 {
            total_compressed_size as f64 / original_size as f64
        } else {
            1.0
        };

        // Update statistics
        self.update_compression_stats(
            compression_to_use,
            original_size,
            total_compressed_size,
            compression_time,
        );

        let result = ChunkedCompressedData {
            chunks: compressed_chunks,
            original_size,
            compressed_size: total_compressed_size,
            chunk_size,
            compression_type: compression_to_use,
            compression_ratio: ratio,
            compression_time_ms: compression_time.as_millis() as u64,
            metadata: self.create_compression_metadata(compression_to_use, original_size),
        };

        debug!(
            "Data compressed in {} chunks with {:?}: {} -> {} bytes (ratio: {:.2})",
            compressed_chunks.len(),
            compression_to_use,
            original_size,
            total_compressed_size,
            ratio
        );

        Ok(result)
    }

    /// Decompress chunked data
    #[instrument(skip(self, chunked_data))]
    pub async fn decompress_chunked(
        &self,
        chunked_data: &ChunkedCompressedData,
    ) -> StorageResult<Vec<u8>> {
        let start_time = std::time::Instant::now();

        // Decompress chunks in parallel
        let decompressed_chunks: Result<Vec<_>, _> = chunked_data
            .chunks
            .par_iter()
            .map(|chunk| self.decompress_chunk_sync(chunk, chunked_data.compression_type))
            .collect();

        let decompressed_chunks = decompressed_chunks?;
        
        // Combine chunks
        let mut result = Vec::with_capacity(chunked_data.original_size);
        for chunk in decompressed_chunks {
            result.extend_from_slice(&chunk);
        }

        let decompression_time = start_time.elapsed();

        // Verify total size
        if result.len() != chunked_data.original_size {
            return Err(StorageError::CompressionError {
                message: format!(
                    "Decompressed size mismatch: expected {}, got {}",
                    chunked_data.original_size,
                    result.len()
                ),
            });
        }

        debug!(
            "Chunked data decompressed with {:?}: {} -> {} bytes in {:?}",
            chunked_data.compression_type,
            chunked_data.compressed_size,
            result.len(),
            decompression_time
        );

        Ok(result)
    }

    /// Analyze data to determine optimal compression
    #[instrument(skip(self, data))]
    pub fn analyze_data_for_compression(&self, data: &[u8]) -> CompressionAnalysis {
        let sample_size = (data.len() / 100).min(1024).max(64); // 1% sample, min 64 bytes
        let sample = &data[..sample_size.min(data.len())];

        // Calculate entropy (simplified)
        let entropy = self.calculate_entropy(sample);
        
        // Analyze patterns
        let repetition_factor = self.analyze_repetition(sample);
        let text_likelihood = self.analyze_text_likelihood(sample);

        // Determine optimal compression based on analysis
        let recommended_compression = if entropy < 3.0 {
            // Low entropy - highly compressible
            if text_likelihood > 0.8 {
                CompressionType::Brotli // Best for text
            } else {
                CompressionType::Zstd // Good general purpose
            }
        } else if entropy < 6.0 {
            // Medium entropy - moderately compressible
            if repetition_factor > 0.3 {
                CompressionType::Lz4 // Fast for repeated patterns
            } else {
                CompressionType::Zstd
            }
        } else {
            // High entropy - barely compressible
            if data.len() > 1024 * 1024 {
                CompressionType::Lz4 // Fast compression for large files
            } else {
                CompressionType::None // Skip compression
            }
        };

        CompressionAnalysis {
            entropy,
            repetition_factor,
            text_likelihood,
            estimated_compression_ratio: self.estimate_compression_ratio(entropy, repetition_factor),
            recommended_compression,
            analysis_confidence: self.calculate_confidence(sample.len(), data.len()),
        }
    }

    /// Get compression statistics
    pub fn get_statistics(&self) -> &CompressionStatistics {
        &self.statistics
    }

    /// Reset compression statistics
    pub fn reset_statistics(&mut self) {
        self.statistics = CompressionStatistics::default();
    }

    /// Benchmark compression algorithms for given data
    #[instrument(skip(self, data))]
    pub async fn benchmark_compression(&self, data: &[u8]) -> StorageResult<CompressionBenchmark> {
        let mut benchmark = CompressionBenchmark::default();
        
        for compression_type in &[
            CompressionType::None,
            CompressionType::Lz4,
            CompressionType::Zstd,
            CompressionType::Gzip,
            CompressionType::Brotli,
        ] {
            let start_time = std::time::Instant::now();
            
            let compressed = match compression_type {
                CompressionType::None => data.to_vec(),
                CompressionType::Zstd => self.compress_zstd(data).await?,
                CompressionType::Gzip => self.compress_gzip(data).await?,
                CompressionType::Lz4 => self.compress_lz4(data).await?,
                CompressionType::Brotli => self.compress_brotli(data).await?,
            };
            
            let compression_time = start_time.elapsed();
            
            // Benchmark decompression
            let decomp_start = std::time::Instant::now();
            let _decompressed = match compression_type {
                CompressionType::None => data.to_vec(),
                CompressionType::Zstd => self.decompress_zstd(&compressed).await?,
                CompressionType::Gzip => self.decompress_gzip(&compressed).await?,
                CompressionType::Lz4 => self.decompress_lz4(&compressed).await?,
                CompressionType::Brotli => self.decompress_brotli(&compressed).await?,
            };
            let decompression_time = decomp_start.elapsed();
            
            let ratio = if data.len() > 0 {
                compressed.len() as f64 / data.len() as f64
            } else {
                1.0
            };
            
            let result = CompressionBenchmarkResult {
                compression_type: *compression_type,
                compression_time,
                decompression_time,
                compressed_size: compressed.len(),
                compression_ratio: ratio,
                throughput_mbps: if compression_time.as_millis() > 0 {
                    (data.len() as f64 / 1024.0 / 1024.0) / compression_time.as_secs_f64()
                } else {
                    f64::INFINITY
                },
            };
            
            benchmark.results.push(result);
        }
        
        // Find best options
        benchmark.fastest_compression = benchmark.results
            .iter()
            .min_by(|a, b| a.compression_time.cmp(&b.compression_time))
            .map(|r| r.compression_type);
            
        benchmark.best_ratio = benchmark.results
            .iter()
            .min_by(|a, b| a.compression_ratio.partial_cmp(&b.compression_ratio).unwrap())
            .map(|r| r.compression_type);
            
        benchmark.best_balanced = benchmark.results
            .iter()
            .min_by(|a, b| {
                let score_a = a.compression_ratio + (a.compression_time.as_millis() as f64 / 1000.0);
                let score_b = b.compression_ratio + (b.compression_time.as_millis() as f64 / 1000.0);
                score_a.partial_cmp(&score_b).unwrap()
            })
            .map(|r| r.compression_type);

        Ok(benchmark)
    }

    // Private compression implementations

    async fn compress_zstd(&self, data: &[u8]) -> StorageResult<Vec<u8>> {
        let level = self.config.compression.zstd.compression_level;
        
        tokio::task::spawn_blocking(move || {
            zstd::bulk::compress(data, level)
                .map_err(|e| StorageError::CompressionError {
                    message: format!("Zstd compression failed: {}", e),
                })
        })
        .await
        .map_err(|e| StorageError::CompressionError {
            message: format!("Zstd compression task failed: {}", e),
        })?
    }

    async fn decompress_zstd(&self, data: &[u8]) -> StorageResult<Vec<u8>> {
        let data = data.to_vec();
        tokio::task::spawn_blocking(move || {
            zstd::bulk::decompress(&data, 1024 * 1024 * 64) // 64MB max
                .map_err(|e| StorageError::CompressionError {
                    message: format!("Zstd decompression failed: {}", e),
                })
        })
        .await
        .map_err(|e| StorageError::CompressionError {
            message: format!("Zstd decompression task failed: {}", e),
        })?
    }

    async fn compress_gzip(&self, data: &[u8]) -> StorageResult<Vec<u8>> {
        let level = self.config.compression.gzip.compression_level;
        let data = data.to_vec();
        
        tokio::task::spawn_blocking(move || {
            use std::io::Write;
            let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::new(level));
            encoder.write_all(&data)
                .map_err(|e| StorageError::CompressionError {
                    message: format!("Gzip compression write failed: {}", e),
                })?;
            encoder.finish()
                .map_err(|e| StorageError::CompressionError {
                    message: format!("Gzip compression finish failed: {}", e),
                })
        })
        .await
        .map_err(|e| StorageError::CompressionError {
            message: format!("Gzip compression task failed: {}", e),
        })?
    }

    async fn decompress_gzip(&self, data: &[u8]) -> StorageResult<Vec<u8>> {
        let data = data.to_vec();
        
        tokio::task::spawn_blocking(move || {
            use std::io::Read;
            let mut decoder = flate2::read::GzDecoder::new(&data[..]);
            let mut result = Vec::new();
            decoder.read_to_end(&mut result)
                .map_err(|e| StorageError::CompressionError {
                    message: format!("Gzip decompression failed: {}", e),
                })?;
            Ok(result)
        })
        .await
        .map_err(|e| StorageError::CompressionError {
            message: format!("Gzip decompression task failed: {}", e),
        })?
    }

    async fn compress_lz4(&self, data: &[u8]) -> StorageResult<Vec<u8>> {
        let data = data.to_vec();
        
        tokio::task::spawn_blocking(move || {
            lz4_flex::compress(&data)
        })
        .await
        .map_err(|e| StorageError::CompressionError {
            message: format!("LZ4 compression task failed: {}", e),
        })
    }

    async fn decompress_lz4(&self, data: &[u8]) -> StorageResult<Vec<u8>> {
        let data = data.to_vec();
        
        tokio::task::spawn_blocking(move || {
            lz4_flex::decompress(&data, 1024 * 1024 * 64) // 64MB max
                .map_err(|e| StorageError::CompressionError {
                    message: format!("LZ4 decompression failed: {}", e),
                })
        })
        .await
        .map_err(|e| StorageError::CompressionError {
            message: format!("LZ4 decompression task failed: {}", e),
        })?
    }

    async fn compress_brotli(&self, data: &[u8]) -> StorageResult<Vec<u8>> {
        let quality = self.config.compression.brotli.quality;
        let window_size = self.config.compression.brotli.window_size;
        let data = data.to_vec();
        
        tokio::task::spawn_blocking(move || {
            let mut result = Vec::new();
            let params = brotli::enc::BrotliEncoderParams {
                quality,
                lgwin: window_size,
                ..Default::default()
            };
            
            brotli::BrotliCompress(&mut &data[..], &mut result, &params)
                .map_err(|e| StorageError::CompressionError {
                    message: format!("Brotli compression failed: {}", e),
                })?;
            Ok(result)
        })
        .await
        .map_err(|e| StorageError::CompressionError {
            message: format!("Brotli compression task failed: {}", e),
        })?
    }

    async fn decompress_brotli(&self, data: &[u8]) -> StorageResult<Vec<u8>> {
        let data = data.to_vec();
        
        tokio::task::spawn_blocking(move || {
            let mut result = Vec::new();
            brotli::BrotliDecompress(&mut &data[..], &mut result)
                .map_err(|e| StorageError::CompressionError {
                    message: format!("Brotli decompression failed: {}", e),
                })?;
            Ok(result)
        })
        .await
        .map_err(|e| StorageError::CompressionError {
            message: format!("Brotli decompression task failed: {}", e),
        })?
    }

    // Synchronous versions for parallel processing
    fn compress_chunk_sync(&self, data: &[u8], compression_type: CompressionType) -> StorageResult<Vec<u8>> {
        match compression_type {
            CompressionType::None => Ok(data.to_vec()),
            CompressionType::Zstd => {
                let level = self.config.compression.zstd.compression_level;
                zstd::bulk::compress(data, level)
                    .map_err(|e| StorageError::CompressionError {
                        message: format!("Zstd chunk compression failed: {}", e),
                    })
            }
            CompressionType::Lz4 => Ok(lz4_flex::compress(data)),
            _ => Err(StorageError::CompressionError {
                message: format!("Compression type {:?} not supported for chunked processing", compression_type),
            }),
        }
    }

    fn decompress_chunk_sync(&self, data: &[u8], compression_type: CompressionType) -> StorageResult<Vec<u8>> {
        match compression_type {
            CompressionType::None => Ok(data.to_vec()),
            CompressionType::Zstd => {
                zstd::bulk::decompress(data, 1024 * 1024 * 16) // 16MB max per chunk
                    .map_err(|e| StorageError::CompressionError {
                        message: format!("Zstd chunk decompression failed: {}", e),
                    })
            }
            CompressionType::Lz4 => {
                lz4_flex::decompress(data, 1024 * 1024 * 16) // 16MB max per chunk
                    .map_err(|e| StorageError::CompressionError {
                        message: format!("LZ4 chunk decompression failed: {}", e),
                    })
            }
            _ => Err(StorageError::CompressionError {
                message: format!("Compression type {:?} not supported for chunked processing", compression_type),
            }),
        }
    }

    // Helper methods

    fn determine_optimal_compression(&self, data: &[u8]) -> CompressionType {
        if !self.config.compression.auto_select_algorithm {
            return self.config.compression.default_algorithm;
        }

        let analysis = self.analyze_data_for_compression(data);
        analysis.recommended_compression
    }

    fn calculate_entropy(&self, data: &[u8]) -> f64 {
        let mut counts = [0u32; 256];
        for &byte in data {
            counts[byte as usize] += 1;
        }

        let len = data.len() as f64;
        let mut entropy = 0.0;

        for &count in &counts {
            if count > 0 {
                let p = count as f64 / len;
                entropy -= p * p.log2();
            }
        }

        entropy
    }

    fn analyze_repetition(&self, data: &[u8]) -> f64 {
        if data.len() < 4 {
            return 0.0;
        }

        let mut repeated_bytes = 0;
        for window in data.windows(2) {
            if window[0] == window[1] {
                repeated_bytes += 1;
            }
        }

        repeated_bytes as f64 / (data.len() - 1) as f64
    }

    fn analyze_text_likelihood(&self, data: &[u8]) -> f64 {
        if data.is_empty() {
            return 0.0;
        }

        let mut text_chars = 0;
        for &byte in data {
            if byte.is_ascii_alphanumeric() || byte.is_ascii_whitespace() || byte.is_ascii_punctuation() {
                text_chars += 1;
            }
        }

        text_chars as f64 / data.len() as f64
    }

    fn estimate_compression_ratio(&self, entropy: f64, repetition: f64) -> f64 {
        // Simplified estimation based on entropy and repetition
        let base_ratio = (entropy / 8.0).min(1.0);
        let repetition_bonus = repetition * 0.5;
        (base_ratio - repetition_bonus).max(0.1)
    }

    fn calculate_confidence(&self, sample_size: usize, total_size: usize) -> f64 {
        if total_size == 0 {
            return 0.0;
        }
        (sample_size as f64 / total_size as f64).min(1.0)
    }

    fn create_compression_metadata(&self, compression_type: CompressionType, original_size: usize) -> serde_json::Value {
        serde_json::json!({
            "compression_type": compression_type,
            "original_size": original_size,
            "timestamp": chrono::Utc::now(),
            "library_versions": {
                "zstd": env!("CARGO_PKG_VERSION"),
            }
        })
    }

    fn update_compression_stats(
        &mut self,
        compression_type: CompressionType,
        original_size: usize,
        compressed_size: usize,
        duration: std::time::Duration,
    ) {
        self.statistics.total_operations += 1;
        self.statistics.total_original_bytes += original_size as u64;
        self.statistics.total_compressed_bytes += compressed_size as u64;
        self.statistics.total_compression_time += duration;

        let type_stats = self.statistics.by_type.entry(compression_type).or_default();
        type_stats.operations += 1;
        type_stats.original_bytes += original_size as u64;
        type_stats.compressed_bytes += compressed_size as u64;
        type_stats.total_time += duration;
    }
}

/// Compression types supported
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub enum CompressionType {
    None,
    Zstd,
    Gzip,
    Lz4,
    Brotli,
}

/// Compressed data structure
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct CompressedData {
    pub data: Vec<u8>,
    pub original_size: usize,
    pub compressed_size: usize,
    pub compression_type: CompressionType,
    pub compression_ratio: f64,
    pub compression_time_ms: u64,
    pub metadata: serde_json::Value,
}

/// Chunked compressed data for large files
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ChunkedCompressedData {
    pub chunks: Vec<Vec<u8>>,
    pub original_size: usize,
    pub compressed_size: usize,
    pub chunk_size: usize,
    pub compression_type: CompressionType,
    pub compression_ratio: f64,
    pub compression_time_ms: u64,
    pub metadata: serde_json::Value,
}

/// Compression analysis result
#[derive(Debug, Clone)]
pub struct CompressionAnalysis {
    pub entropy: f64,
    pub repetition_factor: f64,
    pub text_likelihood: f64,
    pub estimated_compression_ratio: f64,
    pub recommended_compression: CompressionType,
    pub analysis_confidence: f64,
}

/// Compression statistics
#[derive(Debug, Default)]
pub struct CompressionStatistics {
    pub total_operations: u64,
    pub total_original_bytes: u64,
    pub total_compressed_bytes: u64,
    pub total_compression_time: std::time::Duration,
    pub by_type: std::collections::HashMap<CompressionType, CompressionTypeStats>,
}

#[derive(Debug, Default)]
pub struct CompressionTypeStats {
    pub operations: u64,
    pub original_bytes: u64,
    pub compressed_bytes: u64,
    pub total_time: std::time::Duration,
}

/// Compression benchmark results
#[derive(Debug, Default)]
pub struct CompressionBenchmark {
    pub results: Vec<CompressionBenchmarkResult>,
    pub fastest_compression: Option<CompressionType>,
    pub best_ratio: Option<CompressionType>,
    pub best_balanced: Option<CompressionType>,
}

#[derive(Debug, Clone)]
pub struct CompressionBenchmarkResult {
    pub compression_type: CompressionType,
    pub compression_time: std::time::Duration,
    pub decompression_time: std::time::Duration,
    pub compressed_size: usize,
    pub compression_ratio: f64,
    pub throughput_mbps: f64,
}
