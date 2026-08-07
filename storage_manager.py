"""
Async storage manager.

A higher-level layer over the raw engine that groups objects into logical
categories, tracks per-object metadata and access counts, and exposes async
store/retrieve/search operations. Useful when the caller wants category-aware
retention rules rather than a flat object namespace.
"""

from typing import Dict, List, Optional, Any, Union, Tuple
from pathlib import Path
from dataclasses import dataclass, field
from datetime import datetime, timedelta
import json
import logging
import asyncio
import os
import aiofiles
from enum import Enum
import uuid

logger = logging.getLogger(__name__)

class StorageTier(Enum):
    """Storage tier enumeration"""
    HOT = "hot"      # Fast SSD storage for frequently accessed data
    WARM = "warm"    # Standard HDD for moderately accessed data
    COLD = "cold"    # Slow/external storage for rarely accessed data

class DataCategory(Enum):
    """Data category enumeration for specialized storage"""
    # General data types
    CONFIGURATION = "configuration"
    API_DATA = "api_data"
    CACHE = "cache"
    LOGS = "logs"
    
    # Multimedia categories
    VIDEO = "video"
    AUDIO = "audio"
    IMAGES = "images"
    DOCUMENTS = "documents"
    STREAMING = "streaming"
    THREE_D = "3d_content"
    
    # ML training data categories
    ML_LOGICAL = "ml_logical"          # Financial data, numbers, structured data
    ML_BEHAVIORAL = "ml_behavioral"    # News, videos, audio, social media
    ML_RISK = "ml_risk"                # Risk management data
    ML_CODE = "ml_code"                # Code analysis and management

class FileFormat(Enum):
    """Supported file formats"""
    # Data formats
    JSON = "json"
    CSV = "csv"
    PARQUET = "parquet"
    SQLITE = "sqlite"
    
    # Media formats
    MP4 = "mp4"
    AVI = "avi"
    MOV = "mov"
    MP3 = "mp3"
    WAV = "wav"
    FLAC = "flac"
    JPEG = "jpeg"
    PNG = "png"
    WEBP = "webp"
    PDF = "pdf"
    DOCX = "docx"
    
    # Archive formats
    ZIP = "zip"
    TAR = "tar"
    GZ = "gz"

@dataclass
class FileRecord:
    """Record of a stored file"""
    id: str
    original_path: Path
    stored_path: Path
    category: DataCategory
    format: FileFormat
    tier: StorageTier
    size_bytes: int
    created_at: datetime
    last_accessed: datetime
    access_count: int = 0
    metadata: Dict[str, Any] = field(default_factory=dict)
    checksum: str = ""
    compressed: bool = False
    encrypted: bool = False
    backup_locations: List[str] = field(default_factory=list)

@dataclass
class StorageStats:
    """Storage system statistics"""
    total_files: int
    total_size_bytes: int
    tier_distribution: Dict[StorageTier, int]
    category_distribution: Dict[DataCategory, int]
    compression_ratio: float
    encryption_percentage: float
    last_backup: Optional[datetime]

class DataStorageManager:
    """Main Python management layer for the hybrid storage system"""
    
    def __init__(self, base_path: Union[str, Path], config_path: Optional[Path] = None):
        self.base_path = Path(base_path)
        self.config_path = config_path or self.base_path / "config.json"
        self.files_db: Dict[str, FileRecord] = {}
        self.config = self._load_config()
        
        # Initialize tier paths
        self.tier_paths = {
            StorageTier.HOT: self.base_path / "hot",
            StorageTier.WARM: self.base_path / "warm", 
            StorageTier.COLD: self.base_path / "cold"
        }
        
        # Category-specific subdirectories
        self.category_paths = {
            category: {
                tier: self.tier_paths[tier] / category.value
                for tier in StorageTier
            }
            for category in DataCategory
        }
        
        logger.info(f"Data Storage Manager initialized with base path: {self.base_path}")
    
    def _load_config(self) -> Dict[str, Any]:
        """Load configuration from file or create default"""
        if self.config_path.exists():
            try:
                with open(self.config_path, 'r') as f:
                    return json.load(f)
            except Exception as e:
                logger.warning(f"Failed to load config: {e}, using defaults")
        
        return self._get_default_config()
    
    def _get_default_config(self) -> Dict[str, Any]:
        """Get default configuration"""
        return {
            "storage": {
                "auto_tiering": True,
                "compression_enabled": True,
                "encryption_enabled": False,
                "max_file_size_mb": 1024,
                "backup_enabled": True
            },
            "tiers": {
                "hot": {
                    "max_size_gb": 100,
                    "access_threshold_days": 7
                },
                "warm": {
                    "max_size_gb": 500,
                    "access_threshold_days": 30
                },
                "cold": {
                    "max_size_gb": 2000,
                    "access_threshold_days": 90
                }
            },
            "categories": {
                "api_data": {"default_tier": "hot", "auto_backup": True},
                "configuration": {"default_tier": "hot", "auto_backup": True},
                "ml_logical": {"default_tier": "warm", "auto_backup": True},
                "ml_behavioral": {"default_tier": "cold", "auto_backup": False},
                "video": {"default_tier": "cold", "auto_backup": False},
                "audio": {"default_tier": "warm", "auto_backup": False}
            }
        }
    
    async def initialize(self) -> None:
        """Initialize the storage system"""
        logger.info("Initializing Data Storage System")
        
        # Create directory structure
        await self._create_directory_structure()
        
        # Load existing file records
        await self._load_file_database()
        
        # Verify Rust core availability (if compiled)
        # await self._initialize_rust_core()
        
        logger.info("Data Storage System initialized successfully")
    
    async def _create_directory_structure(self) -> None:
        """Create the complete directory structure"""
        self.base_path.mkdir(parents=True, exist_ok=True)
        
        # Create tier directories
        for tier_path in self.tier_paths.values():
            tier_path.mkdir(parents=True, exist_ok=True)
        
        # Create category subdirectories in each tier
        for category_tiers in self.category_paths.values():
            for category_path in category_tiers.values():
                category_path.mkdir(parents=True, exist_ok=True)
        
        # Create backup directory
        backup_dir = self.base_path / "backups"
        backup_dir.mkdir(exist_ok=True)
        
        logger.info("Directory structure created")
    
    async def _load_file_database(self) -> None:
        """Load file database from storage"""
        db_path = self.base_path / "files.json"
        if db_path.exists():
            try:
                async with aiofiles.open(db_path, 'r') as f:
                    content = await f.read()
                    data = json.loads(content)
                    
                    for file_id, file_data in data.items():
                        # Convert datetime strings back to datetime objects
                        file_data['created_at'] = datetime.fromisoformat(file_data['created_at'])
                        file_data['last_accessed'] = datetime.fromisoformat(file_data['last_accessed'])
                        file_data['original_path'] = Path(file_data['original_path'])
                        file_data['stored_path'] = Path(file_data['stored_path'])
                        file_data['category'] = DataCategory(file_data['category'])
                        file_data['format'] = FileFormat(file_data['format'])
                        file_data['tier'] = StorageTier(file_data['tier'])
                        
                        self.files_db[file_id] = FileRecord(**file_data)
                        
                logger.info(f"Loaded {len(self.files_db)} file records")
            except Exception as e:
                logger.error(f"Failed to load file database: {e}")
    
    async def _save_file_database(self) -> None:
        """Save file database to storage"""
        db_path = self.base_path / "files.json"
        
        # Convert FileRecord objects to serializable format
        data = {}
        for file_id, record in self.files_db.items():
            data[file_id] = {
                'id': record.id,
                'original_path': str(record.original_path),
                'stored_path': str(record.stored_path),
                'category': record.category.value,
                'format': record.format.value,
                'tier': record.tier.value,
                'size_bytes': record.size_bytes,
                'created_at': record.created_at.isoformat(),
                'last_accessed': record.last_accessed.isoformat(),
                'access_count': record.access_count,
                'metadata': record.metadata,
                'checksum': record.checksum,
                'compressed': record.compressed,
                'encrypted': record.encrypted,
                'backup_locations': record.backup_locations
            }
        
        try:
            async with aiofiles.open(db_path, 'w') as f:
                await f.write(json.dumps(data, indent=2))
        except Exception as e:
            logger.error(f"Failed to save file database: {e}")
    
    async def store_file(
        self,
        file_path: Path,
        category: DataCategory,
        tier: Optional[StorageTier] = None,
        metadata: Optional[Dict[str, Any]] = None
    ) -> str:
        """Store a file in the system"""
        if not file_path.exists():
            raise FileNotFoundError(f"File not found: {file_path}")
        
        # Determine file format
        file_format = self._detect_file_format(file_path)
        
        # Determine storage tier
        if tier is None:
            tier = self._determine_optimal_tier(category, file_path.stat().st_size)
        
        # Generate unique ID
        file_id = str(uuid.uuid4())
        
        # Determine storage path
        storage_path = self._get_storage_path(category, tier, file_id, file_format)
        
        # Copy file to storage location
        storage_path.parent.mkdir(parents=True, exist_ok=True)
        
        import shutil
        shutil.copy2(file_path, storage_path)
        
        # Create file record
        record = FileRecord(
            id=file_id,
            original_path=file_path,
            stored_path=storage_path,
            category=category,
            format=file_format,
            tier=tier,
            size_bytes=file_path.stat().st_size,
            created_at=datetime.now(),
            last_accessed=datetime.now(),
            access_count=0,
            metadata=metadata or {},
            checksum=await self._calculate_checksum(storage_path),
            compressed=False,  # TODO: Implement compression
            encrypted=False,   # TODO: Implement encryption
            backup_locations=[]
        )
        
        # Store in database
        self.files_db[file_id] = record
        await self._save_file_database()
        
        logger.info(f"Stored file {file_path.name} with ID {file_id} in {tier.value} tier")
        return file_id
    
    async def retrieve_file(self, file_id: str, target_path: Optional[Path] = None) -> Path:
        """Retrieve a file from storage"""
        if file_id not in self.files_db:
            raise ValueError(f"File not found: {file_id}")
        
        record = self.files_db[file_id]
        
        if not record.stored_path.exists():
            raise FileNotFoundError(f"Stored file not found: {record.stored_path}")
        
        # Update access statistics
        record.last_accessed = datetime.now()
        record.access_count += 1
        
        # Determine target path
        if target_path is None:
            target_path = record.original_path
        
        # Copy file to target location
        target_path.parent.mkdir(parents=True, exist_ok=True)
        
        import shutil
        shutil.copy2(record.stored_path, target_path)
        
        await self._save_file_database()
        
        logger.info(f"Retrieved file {file_id} to {target_path}")
        return target_path
    
    async def delete_file(self, file_id: str) -> None:
        """Delete a file from storage"""
        if file_id not in self.files_db:
            raise ValueError(f"File not found: {file_id}")
        
        record = self.files_db[file_id]
        
        # Delete physical file
        if record.stored_path.exists():
            record.stored_path.unlink()
        
        # Remove from database
        del self.files_db[file_id]
        await self._save_file_database()
        
        logger.info(f"Deleted file {file_id}")
    
    async def move_file_tier(self, file_id: str, target_tier: StorageTier) -> None:
        """Move a file to a different storage tier"""
        if file_id not in self.files_db:
            raise ValueError(f"File not found: {file_id}")
        
        record = self.files_db[file_id]
        
        if record.tier == target_tier:
            return  # Already in target tier
        
        # Calculate new storage path
        new_storage_path = self._get_storage_path(record.category, target_tier, file_id, record.format)
        
        # Create target directory
        new_storage_path.parent.mkdir(parents=True, exist_ok=True)
        
        # Move file
        import shutil
        shutil.move(str(record.stored_path), str(new_storage_path))
        
        # Update record
        record.stored_path = new_storage_path
        record.tier = target_tier
        
        await self._save_file_database()
        
        logger.info(f"Moved file {file_id} to {target_tier.value} tier")
    
    async def search_files(
        self,
        category: Optional[DataCategory] = None,
        tier: Optional[StorageTier] = None,
        format: Optional[FileFormat] = None,
        created_after: Optional[datetime] = None,
        created_before: Optional[datetime] = None,
        min_size: Optional[int] = None,
        max_size: Optional[int] = None
    ) -> List[FileRecord]:
        """Search for files based on criteria"""
        results = []
        
        for record in self.files_db.values():
            # Apply filters
            if category and record.category != category:
                continue
            if tier and record.tier != tier:
                continue
            if format and record.format != format:
                continue
            if created_after and record.created_at < created_after:
                continue
            if created_before and record.created_at > created_before:
                continue
            if min_size and record.size_bytes < min_size:
                continue
            if max_size and record.size_bytes > max_size:
                continue
            
            results.append(record)
        
        return results
    
    async def get_storage_stats(self) -> StorageStats:
        """Get comprehensive storage statistics"""
        total_files = len(self.files_db)
        total_size = sum(record.size_bytes for record in self.files_db.values())
        
        # Calculate tier distribution
        tier_distribution = {tier: 0 for tier in StorageTier}
        for record in self.files_db.values():
            tier_distribution[record.tier] += 1
        
        # Calculate category distribution
        category_distribution = {category: 0 for category in DataCategory}
        for record in self.files_db.values():
            category_distribution[record.category] += 1
        
        # Calculate compression ratio (placeholder)
        compressed_files = sum(1 for record in self.files_db.values() if record.compressed)
        compression_ratio = compressed_files / total_files if total_files > 0 else 0.0
        
        # Calculate encryption percentage
        encrypted_files = sum(1 for record in self.files_db.values() if record.encrypted)
        encryption_percentage = encrypted_files / total_files if total_files > 0 else 0.0
        
        # Find last backup (placeholder)
        last_backup = None  # TODO: Implement backup tracking
        
        return StorageStats(
            total_files=total_files,
            total_size_bytes=total_size,
            tier_distribution=tier_distribution,
            category_distribution=category_distribution,
            compression_ratio=compression_ratio,
            encryption_percentage=encryption_percentage,
            last_backup=last_backup
        )
    
    async def optimize_storage(self) -> None:
        """Optimize storage by moving files to appropriate tiers"""
        if not self.config["storage"]["auto_tiering"]:
            return
        
        logger.info("Starting storage optimization")
        moved_files = 0
        
        for record in self.files_db.values():
            optimal_tier = self._determine_optimal_tier_by_access(record)
            
            if optimal_tier != record.tier:
                try:
                    await self.move_file_tier(record.id, optimal_tier)
                    moved_files += 1
                except Exception as e:
                    logger.error(f"Failed to move file {record.id}: {e}")
        
        logger.info(f"Storage optimization complete: {moved_files} files moved")
    
    def _detect_file_format(self, file_path: Path) -> FileFormat:
        """Detect file format from extension"""
        extension = file_path.suffix.lower().lstrip('.')
        
        format_mapping = {
            'json': FileFormat.JSON,
            'csv': FileFormat.CSV,
            'parquet': FileFormat.PARQUET,
            'sqlite': FileFormat.SQLITE,
            'db': FileFormat.SQLITE,
            'mp4': FileFormat.MP4,
            'avi': FileFormat.AVI,
            'mov': FileFormat.MOV,
            'mp3': FileFormat.MP3,
            'wav': FileFormat.WAV,
            'flac': FileFormat.FLAC,
            'jpg': FileFormat.JPEG,
            'jpeg': FileFormat.JPEG,
            'png': FileFormat.PNG,
            'webp': FileFormat.WEBP,
            'pdf': FileFormat.PDF,
            'docx': FileFormat.DOCX,
            'zip': FileFormat.ZIP,
            'tar': FileFormat.TAR,
            'gz': FileFormat.GZ
        }
        
        return format_mapping.get(extension, FileFormat.JSON)  # Default to JSON
    
    def _determine_optimal_tier(self, category: DataCategory, file_size: int) -> StorageTier:
        """Determine optimal storage tier for a file"""
        category_config = self.config["categories"].get(category.value, {})
        default_tier = category_config.get("default_tier", "warm")
        
        # Large files go to cold storage
        if file_size > 100 * 1024 * 1024:  # 100MB
            return StorageTier.COLD
        
        # Frequently accessed categories go to hot storage
        if category in [DataCategory.CONFIGURATION, DataCategory.API_DATA, DataCategory.CACHE]:
            return StorageTier.HOT
        
        return StorageTier(default_tier)
    
    def _determine_optimal_tier_by_access(self, record: FileRecord) -> StorageTier:
        """Determine optimal tier based on access patterns"""
        days_since_access = (datetime.now() - record.last_accessed).days
        
        tier_config = self.config["tiers"]
        
        if days_since_access <= tier_config["hot"]["access_threshold_days"] and record.access_count > 5:
            return StorageTier.HOT
        elif days_since_access <= tier_config["warm"]["access_threshold_days"]:
            return StorageTier.WARM
        else:
            return StorageTier.COLD
    
    def _get_storage_path(self, category: DataCategory, tier: StorageTier, file_id: str, format: FileFormat) -> Path:
        """Get the storage path for a file"""
        category_path = self.category_paths[category][tier]
        filename = f"{file_id}.{format.value}"
        return category_path / filename
    
    async def _calculate_checksum(self, file_path: Path) -> str:
        """Calculate SHA-256 checksum of a file"""
        import hashlib
        
        sha256_hash = hashlib.sha256()
        async with aiofiles.open(file_path, 'rb') as f:
            async for chunk in self._file_chunks(f):
                sha256_hash.update(chunk)
        
        return sha256_hash.hexdigest()
    
    async def _file_chunks(self, file_obj, chunk_size: int = 8192):
        """Async generator for reading file in chunks"""
        while True:
            chunk = await file_obj.read(chunk_size)
            if not chunk:
                break
            yield chunk

# Example usage functions
async def example_usage():
    """Example of how to use the Data Storage Manager"""
    
    # Initialize storage manager
    storage = DataStorageManager(base_path=os.environ.get("STORAGE_BASE_PATH", "./storage_data"))
    await storage.initialize()

    # Store some example files
    # api_file_id = await storage.store_file(
    #     Path("api_data.json"),
    #     DataCategory.API_DATA,
    #     metadata={"source": "upstream-api", "version": "1.0"}
    # )

    # Get storage statistics
    stats = await storage.get_storage_stats()
    print(f"Total files: {stats.total_files}")
    print(f"Total size: {stats.total_size_bytes} bytes")
    print(f"Tier distribution: {stats.tier_distribution}")
    
    # Search for files
    api_files = await storage.search_files(category=DataCategory.API_DATA)
    print(f"Found {len(api_files)} API files")
    
    # Optimize storage
    await storage.optimize_storage()

if __name__ == "__main__":
    asyncio.run(example_usage())
