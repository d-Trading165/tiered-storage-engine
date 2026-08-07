#!/usr/bin/env python3
"""
Parallel Compression Optimization System

Runs several compression algorithms against the same payload concurrently,
measures the ratio and wall-clock cost of each, and picks a winner according to
a configurable priority (ratio, speed, or a balance of the two).

A content profiler (entropy, repetition, printable-byte ratio) narrows the
candidate set before the parallel trial so that large payloads are not run
through every codec.
"""
import asyncio
import concurrent.futures
import json
import logging
import time
from pathlib import Path
from typing import Dict, List, Any, Optional, Tuple, Union
from dataclasses import dataclass, asdict
from enum import Enum
import hashlib
import mmap

import zstandard as zstd
import lz4.frame
import brotli
import gzip
import lzma
import snappy
import blosc2
import numpy as np

logger = logging.getLogger(__name__)

class CompressionAlgorithm(str, Enum):
    """Available compression algorithms"""
    ZSTD = "zstd"
    LZ4 = "lz4"
    BROTLI = "brotli"
    GZIP = "gzip"
    LZMA = "lzma"
    SNAPPY = "snappy"
    BLOSC2 = "blosc2"

@dataclass
class CompressionResult:
    """Results from compression operation"""
    algorithm: CompressionAlgorithm
    original_size: int
    compressed_size: int
    compression_ratio: float
    compression_time: float
    decompression_time: float
    compression_speed: float  # MB/s
    decompression_speed: float  # MB/s
    memory_usage: int  # bytes
    quality_score: float  # Combined metric (0-100)
    
    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)

@dataclass
class ContentProfile:
    """Content characteristics for compression optimization"""
    content_type: str
    size_category: str  # small, medium, large, huge
    entropy: float  # Data randomness (0-1)
    repetition_factor: float  # Amount of repeated data (0-1)
    text_ratio: float  # Ratio of text to binary (0-1)
    
    def get_recommended_algorithms(self) -> List[CompressionAlgorithm]:
        """Get recommended compression algorithms based on content profile"""
        recommendations = []
        
        # Text-heavy content
        if self.text_ratio > 0.7:
            recommendations.extend([CompressionAlgorithm.BROTLI, CompressionAlgorithm.ZSTD])
        
        # High repetition - good for general compression
        if self.repetition_factor > 0.3:
            recommendations.extend([CompressionAlgorithm.ZSTD, CompressionAlgorithm.LZMA])
        
        # Small files - prefer speed
        if self.size_category == "small":
            recommendations.extend([CompressionAlgorithm.LZ4, CompressionAlgorithm.SNAPPY])
        
        # Large files - prefer ratio
        if self.size_category in ["large", "huge"]:
            recommendations.extend([CompressionAlgorithm.BROTLI, CompressionAlgorithm.LZMA])
        
        # Low entropy (structured data)
        if self.entropy < 0.5:
            recommendations.extend([CompressionAlgorithm.ZSTD, CompressionAlgorithm.BLOSC2])
        
        # Default fallback
        if not recommendations:
            recommendations = [CompressionAlgorithm.ZSTD, CompressionAlgorithm.LZ4]
        
        return list(set(recommendations))

class CompressionEngine:
    """Individual compression algorithm implementation"""
    
    def __init__(self, algorithm: CompressionAlgorithm):
        self.algorithm = algorithm
        self.compressor = self._get_compressor()
        self.decompressor = self._get_decompressor()
    
    def _get_compressor(self):
        """Get compressor function for algorithm"""
        if self.algorithm == CompressionAlgorithm.ZSTD:
            return lambda data, level=3: zstd.compress(data, level)
        elif self.algorithm == CompressionAlgorithm.LZ4:
            return lambda data, level=1: lz4.frame.compress(data, compression_level=level)
        elif self.algorithm == CompressionAlgorithm.BROTLI:
            return lambda data, level=6: brotli.compress(data, quality=level)
        elif self.algorithm == CompressionAlgorithm.GZIP:
            return lambda data, level=6: gzip.compress(data, compresslevel=level)
        elif self.algorithm == CompressionAlgorithm.LZMA:
            return lambda data, level=6: lzma.compress(data, preset=level)
        elif self.algorithm == CompressionAlgorithm.SNAPPY:
            return lambda data, level=None: snappy.compress(data)
        elif self.algorithm == CompressionAlgorithm.BLOSC2:
            # typesize=1 treats the buffer as opaque bytes. Without it blosc2
            # rejects any payload whose length is not a multiple of its default
            # typesize, which arbitrary object payloads generally are not.
            return lambda data, level=1: blosc2.compress(data, typesize=1, clevel=level)
        else:
            raise ValueError(f"Unsupported algorithm: {self.algorithm}")
    
    def _get_decompressor(self):
        """Get decompressor function for algorithm"""
        if self.algorithm == CompressionAlgorithm.ZSTD:
            return zstd.decompress
        elif self.algorithm == CompressionAlgorithm.LZ4:
            return lz4.frame.decompress
        elif self.algorithm == CompressionAlgorithm.BROTLI:
            return brotli.decompress
        elif self.algorithm == CompressionAlgorithm.GZIP:
            return gzip.decompress
        elif self.algorithm == CompressionAlgorithm.LZMA:
            return lzma.decompress
        elif self.algorithm == CompressionAlgorithm.SNAPPY:
            return snappy.decompress
        elif self.algorithm == CompressionAlgorithm.BLOSC2:
            return blosc2.decompress
        else:
            raise ValueError(f"Unsupported algorithm: {self.algorithm}")
    
    def compress_with_timing(self, data: bytes, level: Optional[int] = None) -> CompressionResult:
        """Compress data with performance timing"""
        original_size = len(data)
        
        # Determine compression level
        if level is None:
            level = self._get_default_level()
        
        # Measure compression
        start_time = time.perf_counter()
        try:
            if self.algorithm == CompressionAlgorithm.SNAPPY:
                compressed_data = self.compressor(data)
            else:
                compressed_data = self.compressor(data, level)
        except Exception as e:
            logger.error(f"Compression failed with {self.algorithm}: {e}")
            return None
        
        compression_time = time.perf_counter() - start_time
        compressed_size = len(compressed_data)
        
        # Measure decompression
        start_time = time.perf_counter()
        try:
            decompressed_data = self.decompressor(compressed_data)
            if decompressed_data != data:
                logger.error(f"Decompression verification failed for {self.algorithm}")
                return None
        except Exception as e:
            logger.error(f"Decompression failed with {self.algorithm}: {e}")
            return None
        
        decompression_time = time.perf_counter() - start_time
        
        # Calculate metrics
        compression_ratio = original_size / compressed_size if compressed_size > 0 else 0
        compression_speed = (original_size / (1024 * 1024)) / compression_time if compression_time > 0 else 0
        decompression_speed = (original_size / (1024 * 1024)) / decompression_time if decompression_time > 0 else 0
        
        # Calculate quality score (weighted combination of ratio and speed)
        ratio_score = min(100, compression_ratio * 20)  # Max at 5x compression
        speed_score = min(100, compression_speed / 10)  # Max at 1000 MB/s
        quality_score = (ratio_score * 0.6 + speed_score * 0.4)
        
        return CompressionResult(
            algorithm=self.algorithm,
            original_size=original_size,
            compressed_size=compressed_size,
            compression_ratio=compression_ratio,
            compression_time=compression_time,
            decompression_time=decompression_time,
            compression_speed=compression_speed,
            decompression_speed=decompression_speed,
            memory_usage=compressed_size,  # Simplified
            quality_score=quality_score
        )
    
    def _get_default_level(self) -> int:
        """Get default compression level for algorithm"""
        defaults = {
            CompressionAlgorithm.ZSTD: 3,
            CompressionAlgorithm.LZ4: 1,
            CompressionAlgorithm.BROTLI: 6,
            CompressionAlgorithm.GZIP: 6,
            CompressionAlgorithm.LZMA: 6,
            CompressionAlgorithm.SNAPPY: None,
            CompressionAlgorithm.BLOSC2: 1
        }
        return defaults.get(self.algorithm, 3)

class ContentAnalyzer:
    """Analyzes content to determine optimal compression strategy"""
    
    @staticmethod
    def analyze_content(data: bytes, content_type: str = "unknown") -> ContentProfile:
        """Analyze content characteristics"""
        size = len(data)
        
        # Size category
        if size < 1024:  # < 1KB
            size_category = "small"
        elif size < 1024 * 1024:  # < 1MB
            size_category = "medium"
        elif size < 100 * 1024 * 1024:  # < 100MB
            size_category = "large"
        else:
            size_category = "huge"
        
        # Calculate entropy (measure of randomness)
        entropy = ContentAnalyzer._calculate_entropy(data)
        
        # Calculate repetition factor
        repetition_factor = ContentAnalyzer._calculate_repetition(data)
        
        # Estimate text ratio
        text_ratio = ContentAnalyzer._estimate_text_ratio(data)
        
        return ContentProfile(
            content_type=content_type,
            size_category=size_category,
            entropy=entropy,
            repetition_factor=repetition_factor,
            text_ratio=text_ratio
        )
    
    @staticmethod
    def _calculate_entropy(data: bytes) -> float:
        """Calculate Shannon entropy of data"""
        if len(data) == 0:
            return 0.0
        
        # Count byte frequencies
        byte_counts = np.bincount(np.frombuffer(data[:10000], dtype=np.uint8))  # Sample first 10KB
        probabilities = byte_counts / np.sum(byte_counts)
        
        # Calculate entropy
        entropy = -np.sum(probabilities * np.log2(probabilities + 1e-10))
        return entropy / 8.0  # Normalize to 0-1
    
    @staticmethod
    def _calculate_repetition(data: bytes) -> float:
        """Calculate repetition factor (simple sliding window)"""
        if len(data) < 100:
            return 0.0
        
        sample_size = min(10000, len(data))
        sample = data[:sample_size]
        
        # Count 4-byte patterns
        patterns = {}
        for i in range(len(sample) - 4):
            pattern = sample[i:i+4]
            patterns[pattern] = patterns.get(pattern, 0) + 1
        
        # Calculate repetition ratio
        total_patterns = len(sample) - 4
        repeated_patterns = sum(count - 1 for count in patterns.values() if count > 1)
        
        return repeated_patterns / total_patterns if total_patterns > 0 else 0.0
    
    @staticmethod
    def _estimate_text_ratio(data: bytes) -> float:
        """Estimate ratio of text vs binary data"""
        if len(data) == 0:
            return 0.0
        
        sample_size = min(1000, len(data))
        sample = data[:sample_size]
        
        # Count printable ASCII characters
        printable_count = sum(1 for byte in sample if 32 <= byte <= 126 or byte in [9, 10, 13])
        
        return printable_count / len(sample)

class ParallelCompressionOptimizer:
    """Parallel compression testing and optimization system"""
    
    def __init__(self, max_workers: int = None):
        self.max_workers = max_workers or min(8, len(CompressionAlgorithm))
        self.engines = {alg: CompressionEngine(alg) for alg in CompressionAlgorithm}
        self.analyzer = ContentAnalyzer()
        
        # Performance history for adaptive optimization
        self.performance_history: Dict[str, List[CompressionResult]] = {}
    
    async def find_optimal_compression(
        self, 
        data: bytes, 
        content_type: str = "unknown",
        test_all: bool = False
    ) -> Tuple[CompressionResult, ContentProfile]:
        """Find optimal compression algorithm for given data"""
        
        # Analyze content
        profile = self.analyzer.analyze_content(data, content_type)
        
        # Determine algorithms to test
        if test_all:
            algorithms_to_test = list(CompressionAlgorithm)
        else:
            algorithms_to_test = profile.get_recommended_algorithms()
        
        logger.info(f"Testing {len(algorithms_to_test)} compression algorithms for {len(data):,} bytes")
        
        # Run parallel compression tests
        results = await self._run_parallel_compression(data, algorithms_to_test)
        
        # Filter successful results
        successful_results = [r for r in results if r is not None]
        
        if not successful_results:
            logger.error("All compression algorithms failed")
            return None, profile
        
        # Find best result based on quality score
        best_result = max(successful_results, key=lambda r: r.quality_score)
        
        # Store performance history
        profile_key = f"{profile.content_type}_{profile.size_category}"
        if profile_key not in self.performance_history:
            self.performance_history[profile_key] = []
        self.performance_history[profile_key].extend(successful_results)
        
        logger.info(f"Optimal compression: {best_result.algorithm} "
                   f"(ratio: {best_result.compression_ratio:.2f}x, "
                   f"speed: {best_result.compression_speed:.1f} MB/s)")
        
        return best_result, profile
    
    async def _run_parallel_compression(
        self, 
        data: bytes, 
        algorithms: List[CompressionAlgorithm]
    ) -> List[Optional[CompressionResult]]:
        """Run compression tests in parallel"""
        
        loop = asyncio.get_event_loop()
        
        # Create tasks for parallel execution
        tasks = []
        with concurrent.futures.ThreadPoolExecutor(max_workers=self.max_workers) as executor:
            for algorithm in algorithms:
                task = loop.run_in_executor(
                    executor,
                    self.engines[algorithm].compress_with_timing,
                    data
                )
                tasks.append(task)
            
            # Wait for all tasks to complete
            results = await asyncio.gather(*tasks, return_exceptions=True)
        
        # Handle exceptions
        processed_results = []
        for i, result in enumerate(results):
            if isinstance(result, Exception):
                logger.error(f"Compression failed for {algorithms[i]}: {result}")
                processed_results.append(None)
            else:
                processed_results.append(result)
        
        return processed_results
    
    def get_adaptive_recommendations(self, content_type: str, size_category: str) -> List[CompressionAlgorithm]:
        """Get adaptive recommendations based on performance history"""
        profile_key = f"{content_type}_{size_category}"
        
        if profile_key not in self.performance_history:
            # No history, use default recommendations
            profile = ContentProfile(content_type, size_category, 0.5, 0.3, 0.5)
            return profile.get_recommended_algorithms()
        
        # Analyze historical performance
        history = self.performance_history[profile_key]
        
        # Group by algorithm and calculate average quality scores
        algorithm_scores = {}
        for result in history:
            if result.algorithm not in algorithm_scores:
                algorithm_scores[result.algorithm] = []
            algorithm_scores[result.algorithm].append(result.quality_score)
        
        # Calculate average scores
        avg_scores = {
            alg: np.mean(scores) for alg, scores in algorithm_scores.items()
        }
        
        # Sort by performance and return top algorithms
        sorted_algorithms = sorted(avg_scores.items(), key=lambda x: x[1], reverse=True)
        
        return [alg for alg, score in sorted_algorithms[:4]]  # Top 4 algorithms
    
    async def benchmark_all_algorithms(self, test_data_sizes: List[int] = None) -> Dict[str, Any]:
        """Comprehensive benchmark of all compression algorithms"""
        if test_data_sizes is None:
            test_data_sizes = [1024, 10*1024, 100*1024, 1024*1024]  # 1KB, 10KB, 100KB, 1MB
        
        benchmark_results = {}
        
        for size in test_data_sizes:
            logger.info(f"Benchmarking with {size:,} byte test data...")
            
            # Generate test data with different characteristics
            test_datasets = {
                "random": np.random.bytes(size),
                "text": b"Hello World! " * (size // 13 + 1),
                "json": json.dumps({"data": list(range(size // 20))}).encode()[:size],
                "zeros": b"\x00" * size
            }
            
            size_results = {}
            
            for data_type, data in test_datasets.items():
                logger.info(f"  Testing {data_type} data...")
                
                best_result, profile = await self.find_optimal_compression(data, data_type, test_all=True)
                
                if best_result:
                    size_results[data_type] = {
                        "best_algorithm": best_result.algorithm,
                        "compression_ratio": best_result.compression_ratio,
                        "compression_speed": best_result.compression_speed,
                        "quality_score": best_result.quality_score,
                        "profile": asdict(profile)
                    }
            
            benchmark_results[f"{size}_bytes"] = size_results
        
        return benchmark_results
    
    def get_performance_statistics(self) -> Dict[str, Any]:
        """Get comprehensive performance statistics"""
        stats = {
            "total_compressions": sum(len(results) for results in self.performance_history.values()),
            "profile_types": len(self.performance_history),
            "algorithm_performance": {}
        }
        
        # Aggregate algorithm performance
        all_results = []
        for results in self.performance_history.values():
            all_results.extend(results)
        
        for algorithm in CompressionAlgorithm:
            alg_results = [r for r in all_results if r.algorithm == algorithm]
            
            if alg_results:
                stats["algorithm_performance"][algorithm] = {
                    "count": len(alg_results),
                    "avg_compression_ratio": np.mean([r.compression_ratio for r in alg_results]),
                    "avg_compression_speed": np.mean([r.compression_speed for r in alg_results]),
                    "avg_quality_score": np.mean([r.quality_score for r in alg_results]),
                    "success_rate": len(alg_results) / max(1, sum(1 for r in all_results))
                }
        
        return stats

# Example usage
async def demo_parallel_compression_optimizer():
    """Run the optimizer over a few representative payloads and print results."""
    print("Parallel Compression Optimization demo")
    print("=" * 55)
    
    optimizer = ParallelCompressionOptimizer()
    
    # Test with different data types
    test_cases = [
        ("Small text", b"Hello, World! " * 100, "text/plain"),
        ("JSON data", json.dumps({"users": [{"id": i, "name": f"User{i}"} for i in range(1000)]}).encode(), "application/json"),
        ("Random binary", np.random.bytes(50000), "application/octet-stream"),
        ("Repetitive data", b"ABCD" * 10000, "application/octet-stream")
    ]
    
    print("Testing individual compression optimization...")
    for name, data, content_type in test_cases:
        print(f"\n Testing: {name} ({len(data):,} bytes)")
        
        best_result, profile = await optimizer.find_optimal_compression(data, content_type)
        
        if best_result:
            print(f"Best algorithm: {best_result.algorithm}")
            print(f"Compression ratio: {best_result.compression_ratio:.2f}x")
            print(f"Speed: {best_result.compression_speed:.1f} MB/s")
            print(f"Quality score: {best_result.quality_score:.1f}/100")
        else:
            print(f"Compression failed")
    
    # Run comprehensive benchmark
    print(f"\n Running comprehensive benchmark...")
    benchmark_results = await optimizer.benchmark_all_algorithms([10*1024, 100*1024])
    
    print(f"\n Benchmark Results Summary:")
    for size, results in benchmark_results.items():
        print(f"\n {size}:")
        for data_type, result in results.items():
            print(f"{data_type:10} -> {result['best_algorithm']:8} "
                  f"({result['compression_ratio']:.1f}x, {result['quality_score']:.1f} score)")
    
    # Performance statistics
    print(f"\n Performance Statistics:")
    stats = optimizer.get_performance_statistics()
    for key, value in stats.items():
        if key != "algorithm_performance":
            print(f"{key}: {value}")
    
    print(f"\n Algorithm Performance:")
    for algorithm, perf in stats["algorithm_performance"].items():
        print(f"{algorithm:8}: {perf['avg_compression_ratio']:.1f}x ratio, "
              f"{perf['avg_compression_speed']:.1f} MB/s, "
              f"{perf['avg_quality_score']:.1f} score")
    
    return optimizer

if __name__ == "__main__":
    asyncio.run(demo_parallel_compression_optimizer())
