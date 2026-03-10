```python
#!/usr/bin/env python3
"""
safetensors文件查看工具
"""

import argparse
import fnmatch
import sys
import os
import re
import time
import gc
import warnings
from pathlib import Path
from typing import List, Optional, Tuple, Union, Dict, Any, Set, Iterator, Pattern
from collections import defaultdict
from functools import lru_cache, wraps
from concurrent.futures import ThreadPoolExecutor, as_completed
import numpy as np
from contextlib import contextmanager

try:
    from safetensors import safe_open, SafetensorError
    import torch
except ImportError:
    print("错误: 需要安装必要的库。请运行: pip install safetensors torch")
    sys.exit(1)

# ============================================================================
# 常量定义
# ============================================================================

SUPPORTED_FRAMEWORKS = ["pt", "flax", "tf"]
DEFAULT_FRAMEWORK = "pt"
DEFAULT_DEVICE = "cpu"
DEFAULT_VALUE_LIMIT = 5
PRINT_BATCH_SIZE = 50
CACHE_SIZE = 256
MAX_WORKERS = 4
SAMPLE_SIZE_LARGE = 10000
CHUNK_SIZE = 1024 * 1024
ZERO_CHECK_CHUNK_SIZE = 100000  # 零值检查的分块大小

# 数据类型到字节大小的映射
DTYPE_BYTES = {
    'bfloat16': 2, 'float16': 2,
    'float32': 4, 'float64': 8,
    'int8': 1, 'uint8': 1, 'int16': 2, 'uint16': 2,
    'int32': 4, 'uint32': 4, 'int64': 8, 'uint64': 8,
    'bool': 1
}

# 默认分组显示设置
MAX_KEYS_PER_GROUP = 20
MAX_GROUPS_TO_SHOW = 10
COMPRESS_LEVEL = -1  # 压缩级别：0-不压缩, 1-低，2-中，3-高

# 禁用Python警告
warnings.filterwarnings('ignore')

# ============================================================================
# 零值检查工具类
# ============================================================================

class ZeroValueChecker:
    """零值检查工具类"""
    
    _zero_cache = CacheSystem(maxsize=512)
    
    @staticmethod
    def is_zero_tensor(tensor, threshold: float = 0.0) -> bool:
        """
        检查张量是否全为零（在阈值内）
        
        参数:
            tensor: 输入张量
            threshold: 容差阈值，如果绝对值的最大值小于等于阈值，则认为是零
            
        返回:
            bool: 是否全为零
        """
        cache_key = (id(tensor), getattr(tensor, 'dtype', None), 
                    getattr(tensor, 'shape', None), threshold)
        
        cached = ZeroValueChecker._zero_cache.get(cache_key)
        if cached is not None:
            return cached
        
        try:
            # 尝试使用内置方法进行尽早退出检查
            if hasattr(tensor, 'numpy'):
                # 对于PyTorch张量，使用其内置方法
                if hasattr(tensor, 'abs'):
                    try:
                        max_val = tensor.abs().max().item()
                        is_zero = max_val <= threshold
                        ZeroValueChecker._zero_cache.set(cache_key, is_zero)
                        return is_zero
                    except Exception:
                        pass
            
            tensor_np = TensorConverter.to_numpy(tensor)
            
            if tensor_np.size == 0:
                ZeroValueChecker._zero_cache.set(cache_key, True)
                return True
            
            # 分块检查大张量
            if tensor_np.size > ZERO_CHECK_CHUNK_SIZE:
                is_zero = ZeroValueChecker._is_zero_tensor_chunked(tensor_np, threshold)
            else:
                # 小张量直接检查
                if threshold == 0.0:
                    is_zero = not np.any(tensor_np != 0)
                else:
                    is_zero = not np.any(np.abs(tensor_np) > threshold)
            
            ZeroValueChecker._zero_cache.set(cache_key, is_zero)
            return is_zero
            
        except Exception as e:
            print(f"警告: 检查零值时出错: {e}")
            ZeroValueChecker._zero_cache.set(cache_key, False)
            return False
    
    @staticmethod
    def _is_zero_tensor_chunked(tensor_np: np.ndarray, threshold: float = 0.0) -> bool:
        """分块检查大张量是否全为零"""
        if threshold == 0.0:
            for i in range(0, tensor_np.size, ZERO_CHECK_CHUNK_SIZE):
                chunk = tensor_np.flat[i:i+ZERO_CHECK_CHUNK_SIZE]
                if np.any(chunk != 0):
                    return False
        else:
            for i in range(0, tensor_np.size, ZERO_CHECK_CHUNK_SIZE):
                chunk = tensor_np.flat[i:i+ZERO_CHECK_CHUNK_SIZE]
                if np.any(np.abs(chunk) > threshold):
                    return False
        return True
    
    @staticmethod
    def get_zero_fraction(tensor, threshold: float = 0.0) -> float:
        """
        获取张量中零值的比例
        
        参数:
            tensor: 输入张量
            threshold: 容差阈值
            
        返回:
            float: 零值比例 (0.0到1.0之间)
        """
        try:
            tensor_np = TensorConverter.to_numpy(tensor)
            
            if tensor_np.size == 0:
                return 1.0
            
            # 计算零值数量
            if threshold == 0.0:
                zero_count = np.count_nonzero(tensor_np == 0)
            else:
                zero_count = np.count_nonzero(np.abs(tensor_np) <= threshold)
            
            return zero_count / tensor_np.size
            
        except Exception as e:
            print(f"警告: 计算零值比例时出错: {e}")
            return 0.0
    
    @staticmethod
    def find_zero_keys(analyzer, keys: List[str], threshold: float = 0.0, 
                       show_stats: bool = False, parallel: bool = False) -> Dict[str, Dict[str, Any]]:
        """
        查找所有全为零的键
        
        返回:
            Dict[str, Dict[str, Any]]: 键名到详细信息的映射
        """
        if parallel and len(keys) > 10:
            return ZeroValueChecker._find_zero_keys_parallel(analyzer, keys, threshold, show_stats)
        
        zero_keys = {}
        
        for i, key in enumerate(keys, 1):
            try:
                tensor = analyzer.file_handle.get_tensor(key)
                
                if ZeroValueChecker.is_zero_tensor(tensor, threshold):
                    shape = tensor.shape
                    dtype_str = str(tensor.dtype)
                    element_size = TensorConverter.get_dtype_size(dtype_str)
                    total_memory_mb = (tensor.numel() * element_size) / (1024 * 1024)
                    
                    info = {
                        'shape': shape,
                        'dtype': dtype_str,
                        'num_elements': tensor.numel(),
                        'memory_mb': total_memory_mb,
                        'zero_fraction': 1.0
                    }
                    
                    if show_stats:
                        stats = TensorStatistics.calculate(tensor)
                        info.update(stats)
                    
                    zero_keys[key] = info
                    
            except Exception as e:
                print(f"警告: 检查键 '{key}' 时出错: {e}")
        
        return zero_keys
    
    @staticmethod
    def _find_zero_keys_parallel(analyzer, keys: List[str], threshold: float = 0.0,
                                show_stats: bool = False) -> Dict[str, Dict[str, Any]]:
        """并行查找零值键"""
        zero_keys = {}
        zero_keys_lock = threading.Lock()
        
        def process_key(key):
            try:
                tensor = analyzer.file_handle.get_tensor(key)
                
                if ZeroValueChecker.is_zero_tensor(tensor, threshold):
                    shape = tensor.shape
                    dtype_str = str(tensor.dtype)
                    element_size = TensorConverter.get_dtype_size(dtype_str)
                    total_memory_mb = (tensor.numel() * element_size) / (1024 * 1024)
                    
                    info = {
                        'shape': shape,
                        'dtype': dtype_str,
                        'num_elements': tensor.numel(),
                        'memory_mb': total_memory_mb,
                        'zero_fraction': 1.0
                    }
                    
                    if show_stats:
                        stats = TensorStatistics.calculate(tensor)
                        info.update(stats)
                    
                    with zero_keys_lock:
                        zero_keys[key] = info
                        
            except Exception as e:
                print(f"警告: 检查键 '{key}' 时出错: {e}")
        
        # 并行处理
        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
            futures = {executor.submit(process_key, key): key for key in keys}
            
            for i, future in enumerate(as_completed(futures), 1):
                if i % 100 == 0:
                    print(f"进度: {i}/{len(keys)} ({i/len(keys)*100:.1f}%)")
        
        return zero_keys

# ============================================================================
# 范围解析器
# ============================================================================

class RangeParser:
    """值范围解析器，支持多维张量"""
    
    @staticmethod
    def parse_range(range_str: str, shape: tuple) -> Dict[str, Any]:
        """
        解析范围字符串，支持多种格式
        
        格式示例:
          - "5"              # 显示前5个值
          - "2:10"           # 显示索引2到9
          - "0:100:10"       # 显示0到99，步长为10
          - "first:5"        # 显示前5个
          - "last:5"         # 显示最后5个
          - "center:5"       # 显示中间5个
          - "sample:10"      # 均匀采样10个
          - "0:5,0:5"        # 二维切片: 行0-4, 列0-4
          - "...,-5:"        # 最后一维的最后5个
          
        返回: {
            'type': 'simple'/'slice'/'sample'/'multi_slice',
            'range': 解析后的范围,
            'description': 描述字符串
        }
        """
        if not range_str:
            return {'type': 'simple', 'range': DEFAULT_VALUE_LIMIT, 'description': f'前{DEFAULT_VALUE_LIMIT}个值'}
        
        # 简单整数格式
        if range_str.isdigit():
            limit = int(range_str)
            return {'type': 'simple', 'range': limit, 'description': f'前{limit}个值'}
        
        # 范围格式: start:end 或 start:end:step
        if ':' in range_str and ',' not in range_str:
            parts = range_str.split(':')
            if len(parts) == 2:
                start_str, end_str = parts
                
                # 处理特殊关键字
                if start_str == 'first':
                    limit = int(end_str) if end_str.isdigit() else DEFAULT_VALUE_LIMIT
                    return {'type': 'simple', 'range': limit, 'description': f'前{limit}个值'}
                elif start_str == 'last':
                    limit = int(end_str) if end_str.isdigit() else DEFAULT_VALUE_LIMIT
                    return {'type': 'last', 'range': limit, 'description': f'最后{limit}个值'}
                elif start_str == 'center':
                    limit = int(end_str) if end_str.isdigit() else DEFAULT_VALUE_LIMIT
                    return {'type': 'center', 'range': limit, 'description': f'中间{limit}个值'}
                elif start_str == 'sample':
                    n_samples = int(end_str) if end_str.isdigit() else 10
                    return {'type': 'sample', 'range': n_samples, 'description': f'采样{n_samples}个值'}
                else:
                    # 数字范围
                    try:
                        start = int(start_str) if start_str else 0
                        end = int(end_str) if end_str else None
                        return {'type': 'slice', 'range': (start, end, 1), 'description': f'范围[{start}:{end}]'}
                    except ValueError:
                        pass
        
        # 多维切片格式: 0:5,0:5
        elif ',' in range_str:
            slices = []
            for slice_str in range_str.split(','):
                if ':' in slice_str:
                    slice_parts = slice_str.split(':')
                    if len(slice_parts) == 2:
                        start = int(slice_parts[0]) if slice_parts[0] else 0
                        end = int(slice_parts[1]) if slice_parts[1] else None
                        slices.append(slice(start, end))
                    elif len(slice_parts) == 3:
                        start = int(slice_parts[0]) if slice_parts[0] else 0
                        end = int(slice_parts[1]) if slice_parts[1] else None
                        step = int(slice_parts[2]) if slice_parts[2] else 1
                        slices.append(slice(start, end, step))
                elif slice_str == '...':
                    slices.append(Ellipsis)
                else:
                    idx = int(slice_str)
                    slices.append(idx)
            
            return {'type': 'multi_slice', 'range': tuple(slices), 'description': f'多维切片{range_str}'}
        
        # 默认返回简单格式
        try:
            limit = int(range_str)
            return {'type': 'simple', 'range': limit, 'description': f'前{limit}个值'}
        except ValueError:
            return {'type': 'simple', 'range': DEFAULT_VALUE_LIMIT, 'description': f'前{DEFAULT_VALUE_LIMIT}个值'}
    
    @staticmethod
    def apply_range_to_tensor(tensor_np: np.ndarray, range_spec: Dict[str, Any]) -> np.ndarray:
        """将范围应用到张量"""
        range_type = range_spec['type']
        
        if range_type == 'simple':
            limit = range_spec['range']
            flat = tensor_np.ravel()
            return flat[:limit]
        
        elif range_type == 'last':
            limit = range_spec['range']
            flat = tensor_np.ravel()
            return flat[-limit:]
        
        elif range_type == 'center':
            limit = range_spec['range']
            flat = tensor_np.ravel()
            mid_start = len(flat) // 2 - limit // 2
            return flat[mid_start:mid_start + limit]
        
        elif range_type == 'sample':
            n_samples = range_spec['range']
            flat = tensor_np.ravel()
            if len(flat) <= n_samples:
                return flat
            indices = np.linspace(0, len(flat) - 1, n_samples, dtype=int)
            return flat[indices]
        
        elif range_type == 'slice':
            start, end, step = range_spec['range']
            flat = tensor_np.ravel()
            return flat[start:end:step]
        
        elif range_type == 'multi_slice':
            slices = range_spec['range']
            try:
                return tensor_np[slices]
            except IndexError:
                # 如果多维切片失败，回退到扁平化
                flat = tensor_np.ravel()
                return flat[:DEFAULT_VALUE_LIMIT]
        
        else:
            flat = tensor_np.ravel()
            return flat[:DEFAULT_VALUE_LIMIT]
    
    @staticmethod
    def format_slice_for_display(tensor_np: np.ndarray, range_spec: Dict[str, Any]) -> str:
        """格式化切片结果用于显示"""
        sliced_data = RangeParser.apply_range_to_tensor(tensor_np, range_spec)
        
        if range_spec['type'] == 'multi_slice':
            # 多维切片保持形状信息
            if sliced_data.ndim <= 2:
                return f"切片({range_spec['description']}):\n{sliced_data}"
            else:
                return f"切片({range_spec['description']}): 形状{sliced_data.shape}，显示扁平化值:\n{sliced_data.ravel()[:DEFAULT_VALUE_LIMIT * 3].tolist()}"
        else:
            # 一维切片
            return f"{range_spec['description']}: {sliced_data.tolist()}"

# ============================================================================
# 高级缓存系统
# ============================================================================

class CacheSystem:
    """高级缓存系统"""
    
    def __init__(self, maxsize=1024, ttl=300):
        self.maxsize = maxsize
        self.ttl = ttl
        self._cache = {}
        self._access_time = {}
        self._hits = 0
        self._misses = 0
    
    def get(self, key, default=None):
        """获取缓存值"""
        if key in self._cache:
            value, timestamp = self._cache[key]
            if time.time() - timestamp <= self.ttl:
                self._access_time[key] = time.time()
                self._hits += 1
                return value
        self._misses += 1
        return default
    
    def set(self, key, value):
        """设置缓存值"""
        if len(self._cache) >= self.maxsize:
            oldest_key = min(self._access_time, key=self._access_time.get)
            del self._cache[oldest_key]
            del self._access_time[oldest_key]
        
        self._cache[key] = (value, time.time())
        self._access_time[key] = time.time()
    
    def clear(self):
        """清空缓存"""
        self._cache.clear()
        self._access_time.clear()
        self._hits = 0
        self._misses = 0
    
    def stats(self):
        """获取缓存统计"""
        total = self._hits + self._misses
        hit_rate = self._hits / total if total > 0 else 0
        return {
            'size': len(self._cache),
            'hits': self._hits,
            'misses': self._misses,
            'hit_rate': hit_rate
        }

# ============================================================================
# 键压缩与分组显示
# ============================================================================

class KeyCompressor:
    """键压缩器，用于智能压缩显示大量键"""
    
    @staticmethod
    def compress_keys(keys: List[str], compress_level: int = COMPRESS_LEVEL) -> List[str]:
        """
        压缩键列表，减少重复前缀
        
        压缩级别:
          1: 低 - 简单前缀分组
          2: 中 - 智能分组，显示有代表性的键
          3: 高 - 高度压缩，只显示模式
        """
        if not keys:
            return []
        
        if compress_level == 0:
            return keys
        elif compress_level == 1:
            return KeyCompressor._compress_level1(keys)
        elif compress_level == 2:
            return KeyCompressor._compress_level2(keys)
        else:
            return KeyCompressor._compress_level3(keys)
    
    @staticmethod
    def _compress_level1(keys: List[str]) -> List[str]:
        """低压缩：简单前缀分组"""
        groups = defaultdict(list)
        
        for key in keys:
            # 提取前两部分作为组
            parts = key.split('.')
            if len(parts) >= 2:
                group_key = f"{parts[0]}.{parts[1]}"
            else:
                group_key = parts[0]
            groups[group_key].append(key)
        
        compressed = []
        for group_prefix, group_keys in sorted(groups.items()):
            if len(group_keys) <= 5:
                compressed.extend(group_keys)
            else:
                compressed.append(f"[{group_prefix}.*] ({len(group_keys)}个键)")
                # 显示前几个和后几个
                compressed.extend(group_keys[:2])
                compressed.append(f"  ... 省略 {len(group_keys) - 4} 个键 ...")
                compressed.extend(group_keys[-2:])
        
        return compressed
    
    @staticmethod
    def _compress_level2(keys: List[str]) -> List[str]:
        """中压缩：智能分组，显示有代表性的键"""
        # 按深度分组
        depth_groups = defaultdict(list)
        for key in keys:
            depth = key.count('.')
            depth_groups[depth].append(key)
        
        compressed = []
        for depth, depth_keys in sorted(depth_groups.items()):
            compressed.append(f"--- 深度 {depth} 的键 ({len(depth_keys)}个) ---")
            
            # 对每个深度的键再进行前缀分组
            prefix_groups = defaultdict(list)
            for key in depth_keys:
                parts = key.split('.')
                prefix = '.'.join(parts[:min(3, len(parts))])
                prefix_groups[prefix].append(key)
            
            for prefix, group_keys in sorted(prefix_groups.items()):
                if len(group_keys) <= 3:
                    compressed.extend(group_keys)
                else:
                    compressed.append(f"  {prefix}.*: {len(group_keys)}个键")
                    # 显示第一个、中间一个、最后一个
                    compressed.append(f"    首: {group_keys[0]}")
                    if len(group_keys) > 2:
                        mid_idx = len(group_keys) // 2
                        compressed.append(f"    中: {group_keys[mid_idx]}")
                    compressed.append(f"    尾: {group_keys[-1]}")
        
        return compressed
    
    @staticmethod
    def _compress_level3(keys: List[str]) -> List[str]:
        """高压缩：只显示模式"""
        # 分析键的模式
        patterns = []
        sorted_keys = sorted(keys)
        
        i = 0
        while i < len(sorted_keys):
            current = sorted_keys[i]
            
            # 寻找相同前缀的连续键
            j = i + 1
            while j < len(sorted_keys) and sorted_keys[j].startswith(current.rsplit('.', 1)[0] + '.'):
                j += 1
            
            if j - i > 3:  # 有连续模式
                # 提取模式
                prefix = current.rsplit('.', 1)[0] + '.'
                suffixes = [k[len(prefix):] for k in sorted_keys[i:j]]
                
                # 检查后缀是否连续数字
                try:
                    nums = [int(s) for s in suffixes]
                    if all(nums[k] + 1 == nums[k+1] for k in range(len(nums)-1)):
                        patterns.append(f"{prefix}[{nums[0]}..{nums[-1]}] ({j-i}个键)")
                    else:
                        patterns.append(f"{prefix}{{{suffixes[0]},...,{suffixes[-1]}}} ({j-i}个键)")
                except ValueError:
                    patterns.append(f"{prefix}* ({j-i}个键)")
                
                i = j
            else:
                patterns.append(current)
                i += 1
        
        return patterns[:100]  # 限制输出数量
    
    @staticmethod
    def format_compress_level(keys: List[str], compress_level: int = COMPRESS_LEVEL) -> int:
        """格式化压缩后的键列表"""
        if compress_level < 0:
            if len(keys) <= 50:
                compress_level = 0
            elif 50 < len(keys) <= 100:
                compress_level = 1
            elif 100 < len(keys) <= 200:
                compress_level = 2
            else:
                compress_level = 3
        return compress_level
    
    @staticmethod
    def format_compressed_keys(keys: List[str], compress_level: int = COMPRESS_LEVEL) -> str:
        """格式化压缩后的键列表"""
        compressed = KeyCompressor.compress_keys(keys, compress_level)
        return '\n'.join(compressed)

# ============================================================================
# 数据结构
# ============================================================================

class KeyCache:
    """键缓存"""
    
    def __init__(self):
        self._keys = []
        self._key_set = set()
        self._prefix_index = defaultdict(list)
        self._key_to_index = {}
        self._initialized = False
    
    def build(self, keys: List[str]):
        """构建缓存索引"""
        if self._initialized and len(self._keys) == len(keys):
            return
        
        self._keys = sorted(keys)
        self._key_set = set(keys)
        self._prefix_index.clear()
        self._key_to_index.clear()
        
        for idx, key in enumerate(self._keys):
            self._key_to_index[key] = idx
            parts = key.split('.')
            if len(parts) >= 2:
                prefix = '.'.join(parts[:2])
                self._prefix_index[prefix].append(idx)
        
        self._initialized = True
    
    def contains(self, key: str) -> bool:
        """快速检查键是否存在"""
        return key in self._key_set
    
    def get_keys_by_prefix(self, prefix: str) -> List[str]:
        """通过前缀快速获取键"""
        if prefix in self._prefix_index:
            return [self._keys[idx] for idx in self._prefix_index[prefix]]
        return []
    
    def get_all_keys(self) -> List[str]:
        """获取所有键"""
        return self._keys.copy()
    
    def binary_search(self, pattern: str) -> List[str]:
        """二分查找匹配前缀的键"""
        if not pattern:
            return []
        
        import bisect
        start = bisect.bisect_left(self._keys, pattern)
        
        result = []
        for i in range(start, min(start + 1000, len(self._keys))):
            if self._keys[i].startswith(pattern):
                result.append(self._keys[i])
            elif not self._keys[i].startswith(pattern[:min(len(pattern), len(self._keys[i]))]):
                break
        return result

# ============================================================================
# 高性能工具类
# ============================================================================

class FileValidator:
    """文件验证工具"""
    
    _file_cache = CacheSystem(maxsize=100)
    
    @staticmethod
    def validate_file_path(file_path: str) -> Path:
        """验证文件路径，使用缓存"""
        path = Path(file_path)
        cache_key = str(path.absolute())
        
        cached_result = FileValidator._file_cache.get(cache_key)
        if cached_result is not None:
            return cached_result
        
        if not path.exists():
            raise FileNotFoundError(f"文件 '{file_path}' 不存在")
        
        if not path.is_file():
            raise ValueError(f"'{file_path}' 不是文件")
        
        if path.suffix != '.safetensors':
            print(f"警告: 文件扩展名不是 '.safetensors'，但将继续尝试读取")
        
        FileValidator._file_cache.set(cache_key, path)
        return path

class TensorConverter:
    """张量转换工具"""
    
    _conversion_cache = CacheSystem(maxsize=2048)
    
    @staticmethod
    def to_numpy(tensor) -> np.ndarray:
        """张量转换"""
        cache_key = (id(tensor), getattr(tensor, 'dtype', None), 
                    getattr(tensor, 'shape', None))
        
        cached = TensorConverter._conversion_cache.get(cache_key)
        if cached is not None:
            return cached
        
        try:
            if hasattr(tensor, 'numpy'):
                if tensor.dtype in [torch.bfloat16, torch.float16]:
                    result = tensor.float().numpy()
                else:
                    result = tensor.numpy()
            elif hasattr(tensor, 'dtype'):
                if tensor.dtype in [np.float16]:
                    result = tensor.astype(np.float32)
                else:
                    result = tensor
            else:
                result = np.array(tensor, dtype=np.float32)
            
            TensorConverter._conversion_cache.set(cache_key, result)
            return result
            
        except Exception as e:
            print(f"警告: 转换张量到numpy时出错: {e}")
            return np.array([])
    
    @staticmethod
    def clear_cache():
        """清空转换缓存"""
        TensorConverter._conversion_cache.clear()
    
    @staticmethod
    def get_dtype_size(dtype_str: str) -> int:
        """获取数据类型的字节大小"""
        dtype_lower = dtype_str.lower()
        
        if 'float16' in dtype_lower or 'bfloat16' in dtype_lower:
            return 2
        elif 'float32' in dtype_lower:
            return 4
        elif 'float64' in dtype_lower or 'double' in dtype_lower:
            return 8
        elif 'int8' in dtype_lower or 'uint8' in dtype_lower or 'bool' in dtype_lower:
            return 1
        elif 'int16' in dtype_lower or 'uint16' in dtype_lower:
            return 2
        elif 'int32' in dtype_lower or 'uint32' in dtype_lower:
            return 4
        elif 'int64' in dtype_lower or 'uint64' in dtype_lower:
            return 8
        
        return 4

class TensorStatistics:
    """张量统计计算"""
    
    _stat_cache = CacheSystem(maxsize=1024)
    
    @staticmethod
    def calculate(tensor) -> Dict[str, Any]:
        """统计计算"""
        cache_key = (id(tensor), getattr(tensor, 'dtype', None), 
                    getattr(tensor, 'shape', None))
        
        cached = TensorStatistics._stat_cache.get(cache_key)
        if cached is not None:
            return cached
        
        tensor_np = TensorConverter.to_numpy(tensor)
        
        if tensor_np.size == 0:
            stats = TensorStatistics._create_empty_stats(tensor)
            TensorStatistics._stat_cache.set(cache_key, stats)
            return stats
        
        try:
            if tensor_np.size < 1000000:
                stats = TensorStatistics._calculate_small(tensor, tensor_np)
            else:
                stats = TensorStatistics._calculate_large(tensor, tensor_np)
            
            TensorStatistics._stat_cache.set(cache_key, stats)
            return stats
            
        except Exception as e:
            print(f"警告: 计算统计信息时出错: {e}")
            stats = TensorStatistics._create_error_stats(tensor)
            TensorStatistics._stat_cache.set(cache_key, stats)
            return stats
    
    @staticmethod
    def _calculate_small(tensor, tensor_np: np.ndarray) -> Dict[str, Any]:
        """计算小张量统计"""
        shape = tensor.shape
        dtype_str = str(tensor.dtype)
        
        min_val = float(np.min(tensor_np))
        max_val = float(np.max(tensor_np))
        mean_val = float(np.mean(tensor_np))
        std_val = float(np.std(tensor_np))
        
        element_size = TensorConverter.get_dtype_size(dtype_str)
        total_memory_mb = (tensor_np.size * element_size) / (1024 * 1024)
        
        return {
            'shape': shape,
            'dtype': dtype_str,
            'size': tensor_np.size,
            'min': min_val,
            'max': max_val,
            'mean': mean_val,
            'std': std_val,
            'total_memory_mb': total_memory_mb
        }
    
    @staticmethod
    def _calculate_large(tensor, tensor_np: np.ndarray) -> Dict[str, Any]:
        """计算大张量统计"""
        shape = tensor.shape
        dtype_str = str(tensor.dtype)
        
        flat = tensor_np.ravel()
        sample_size = min(SAMPLE_SIZE_LARGE, len(flat))
        
        if len(flat) > sample_size:
            sample_idx = np.random.choice(len(flat), sample_size, replace=False)
            sample = flat[sample_idx]
        else:
            sample = flat
        
        min_val = float(np.min(sample))
        max_val = float(np.max(sample))
        mean_val = float(np.mean(sample))
        std_val = float(np.std(sample))
        
        element_size = TensorConverter.get_dtype_size(dtype_str)
        total_memory_mb = (tensor_np.size * element_size) / (1024 * 1024)
        
        return {
            'shape': shape,
            'dtype': dtype_str,
            'size': tensor_np.size,
            'min': min_val,
            'max': max_val,
            'mean': mean_val,
            'std': std_val,
            'total_memory_mb': total_memory_mb,
            '_note': f'基于{sample_size}个样本的抽样统计'
        }
    
    @staticmethod
    def _create_empty_stats(tensor) -> Dict[str, Any]:
        return {
            'shape': tensor.shape if hasattr(tensor, 'shape') else 'unknown',
            'dtype': str(tensor.dtype) if hasattr(tensor, 'dtype') else 'unknown',
            'size': 0,
            'min': 0.0, 'max': 0.0, 'mean': 0.0, 'std': 0.0,
            'total_memory_mb': 0.0
        }
    
    @staticmethod
    def _create_error_stats(tensor) -> Dict[str, Any]:
        return {
            'shape': tensor.shape if hasattr(tensor, 'shape') else 'unknown',
            'dtype': str(tensor.dtype) if hasattr(tensor, 'dtype') else 'unknown',
            'size': 'unknown',
            'min': 'N/A', 'max': 'N/A', 'mean': 'N/A', 'std': 'N/A',
            'total_memory_mb': 'N/A'
        }
    
    @staticmethod
    def format_statistics(stats: Dict[str, Any]) -> str:
        """格式化统计信息为字符串"""
        lines = []
        lines.append(f"数据类型: {stats['dtype']}")
        
        if stats.get('total_memory_mb', 'N/A') != 'N/A':
            lines.append(f"内存占用: {stats['total_memory_mb']:.2f} MB")
        
        if stats['min'] != 'N/A':
            lines.append(
                f"数值范围: [{stats['min']:.6f}, {stats['max']:.6f}], "
                f"平均值: {stats['mean']:.6f}, "
                f"标准差: {stats['std']:.6f}"
            )
        
        if '_note' in stats:
            lines.append(f"注: {stats['_note']}")
        
        return '\n'.join(lines)

class KeyMatcher:
    """键匹配工具"""
    
    _pattern_cache = CacheSystem(maxsize=CACHE_SIZE)
    
    @staticmethod
    def compile_pattern(pattern: str) -> Pattern[str]:
        """编译模式，支持缓存"""
        cached = KeyMatcher._pattern_cache.get(pattern)
        if cached is not None:
            return cached
        
        compiled = re.compile(fnmatch.translate(pattern))
        KeyMatcher._pattern_cache.set(pattern, compiled)
        return compiled
    
    @staticmethod
    def match(pattern: str, all_keys: List[str], exact_match: bool = False) -> List[str]:
        """匹配函数"""
        if not all_keys:
            return []
        
        if exact_match:
            return KeyMatcher._exact_match_(pattern, all_keys)
        
        if not KeyMatcher._has_wildcard(pattern):
            return KeyMatcher._substring_match_(pattern, all_keys)
        
        return KeyMatcher._wildcard_match_(pattern, all_keys)
    
    @staticmethod
    def match_many(patterns: List[str], all_keys: List[str], exact_match: bool = False) -> List[str]:
        """批量匹配多个模式"""
        if not patterns or not all_keys:
            return []
        
        matched = set()
        for pattern in patterns:
            matched.update(KeyMatcher.match(pattern, all_keys, exact_match))
        
        return sorted(matched)
    
    @staticmethod
    def _exact_match_(pattern: str, all_keys: List[str]) -> List[str]:
        """精确匹配"""
        key_set = set(all_keys)
        return [pattern] if pattern in key_set else []
    
    @staticmethod
    def _substring_match_(pattern: str, all_keys: List[str]) -> List[str]:
        """子字符串匹配"""
        return [key for key in all_keys if pattern in key]
    
    @staticmethod
    def _wildcard_match_(pattern: str, all_keys: List[str]) -> List[str]:
        """通配符匹配"""
        try:
            regex = KeyMatcher.compile_pattern(pattern)
            return list(filter(regex.match, all_keys))
        except re.error:
            return [key for key in all_keys if fnmatch.fnmatch(key, pattern)]
    
    @staticmethod
    def _has_wildcard(pattern: str) -> bool:
        """检查是否包含通配符"""
        return '*' in pattern or '?' in pattern or '[' in pattern

# ============================================================================
# 批量处理优化
# ============================================================================

class BatchProcessor:
    """批量处理器"""
    
    @staticmethod
    def process_in_batches(items, batch_size: int = PRINT_BATCH_SIZE):
        """批量处理项目"""
        for i in range(0, len(items), batch_size):
            yield items[i:i + batch_size]
    
    @staticmethod
    def print_batch(lines: List[str]):
        """批量打印"""
        if lines:
            sys.stdout.write('\n'.join(lines) + '\n')
            sys.stdout.flush()

# ============================================================================
# 核心功能模块
# ============================================================================

class SafetensorsAnalyzer:
    """safetensors分析器"""
    
    def __init__(self, file_path: Path):
        self.file_path = file_path
        self._file_handle = None
        self._metadata = None
    
    def __enter__(self):
        self._file_handle = safe_open(
            self.file_path, framework=DEFAULT_FRAMEWORK, device=DEFAULT_DEVICE
        )
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        if self._file_handle:
            self._file_handle.__exit__(exc_type, exc_val, exc_tb)
    
    @property
    def file_handle(self):
        """获取文件句柄属性"""
        if self._file_handle is None:
            raise RuntimeError("文件未打开，请在上下文管理器内使用")
        return self._file_handle
    
    @property
    def metadata(self) -> Dict[str, Any]:
        """获取元数据"""
        if self._metadata is None and self._file_handle:
            self._metadata = self.file_handle.metadata() or {}
        return self._metadata or {}

class KeyLister(SafetensorsAnalyzer):
    """键列表功能"""
    
    def list_all_keys(self, show_metadata: bool = True, compress_level: int = COMPRESS_LEVEL) -> None:
        """
        列出所有键，使用智能压缩
        show_metadata: 是否显示元数据（默认True，符合-m功能）
        compress_level: 压缩级别
        """
        with self as analyzer:
            keys = list(analyzer.file_handle.keys())
            metadata = analyzer.metadata
            
            if not keys:
                print("文件为空，没有任何键")
                return
            
            # 显示文件基本信息
            print(f"文件: {self.file_path.name}")
            print(f"大小: {self.file_path.stat().st_size / 1024 / 1024:.2f} MB")
            print(f"总键数: {len(keys)}")
            
            # 显示元数据（默认行为，原-m功能）
            if show_metadata and metadata:
                print(f"\n元数据 ({len(metadata)} 项):")
                for k, v in metadata.items():
                    if len(str(v)) < 100:
                        print(f"  {k}: {v}")
                    else:
                        print(f"  {k}: {str(v)[:100]}...")
            
            # 智能压缩显示键
            compress_flevel = KeyCompressor.format_compress_level(keys, compress_level)
            compress_info = str(compress_level if compress_level >= 0 else f"智能模式({compress_flevel})")
            print(f"\n键列表 (压缩级别: {compress_info}):")
            compressed_keys = KeyCompressor.format_compressed_keys(keys, compress_flevel)
            print(compressed_keys)
            
            # 添加统计信息
            if len(keys) > 0:
                print(f"\n键统计:")
                print(f"  唯一前缀数: {len(set(k.split('.')[0] for k in keys))}")
                print(f"  最大深度: {max(k.count('.') for k in keys)}")
                
                # 按前缀分组统计
                prefix_counts = defaultdict(int)
                for key in keys:
                    prefix = key.split('.')[0]
                    prefix_counts[prefix] += 1
                
                print(f"  前缀分布:")
                for prefix, count in sorted(prefix_counts.items(), key=lambda x: x[1], reverse=True)[:5]:
                    print(f"    {prefix}: {count} 键 ({count/len(keys)*100:.1f}%)")

class KeyInspector(SafetensorsAnalyzer):
    """键检查功能"""
    
    def show_keys(self, key_patterns: List[str], show_values: bool = False, 
                  value_range: str = "", show_stats: bool = False,
                  exact_match: bool = False, show_metadata: bool = False,
                  zero_check: bool = False, zero_threshold: float = 0.0) -> None:
        """
        显示键的详细信息
        
        参数:
        - show_values: 是否显示值
        - value_range: 值范围字符串
        - show_stats: 是否显示统计信息
        - show_metadata: 是否显示元数据（当不显示值和统计时自动显示）
        - zero_check: 是否检查零值键
        - zero_threshold: 零值容差阈值
        """
        with self as analyzer:
            all_keys = list(analyzer.file_handle.keys())
            matched_keys = KeyMatcher.match_many(key_patterns, all_keys, exact_match)
            
            if not matched_keys:
                print("没有找到任何匹配的键")
                return
            
            # 如果指定了零值检查，优先执行
            if zero_check:
                self.find_zero_keys(key_patterns, zero_threshold, exact_match, show_stats)
                return
            
            # 确定显示模式
            detailed_mode = show_values or show_stats
            if not detailed_mode and not show_metadata:
                # 默认显示元数据
                show_metadata = True
            
            print(f"找到 {len(matched_keys)} 个匹配的键:\n")
            
            if detailed_mode:
                # 详细模式：显示形状、统计、值等
                self._show_keys_detailed(matched_keys, analyzer, show_values, value_range, show_stats)
            elif show_metadata:
                # 元数据模式：显示键、形状和元数据
                self._show_keys_with_metadata(matched_keys, analyzer)
            else:
                # 简要模式：只显示键和形状
                self._show_keys_brief(matched_keys, analyzer)
    
    def _show_keys_brief(self, matched_keys: List[str], analyzer):
        """简要显示键"""
        output_buffer = []
        for i, key in enumerate(matched_keys, 1):
            try:
                shape = analyzer.file_handle.get_slice(key).get_shape()
                output_buffer.append(f"{i:3d}. {key}: {shape}")
            except Exception as e:
                output_buffer.append(f"{i:3d}. {key}: [无法获取形状: {e}]")
            
            if len(output_buffer) >= PRINT_BATCH_SIZE:
                BatchProcessor.print_batch(output_buffer)
                output_buffer.clear()
        
        if output_buffer:
            BatchProcessor.print_batch(output_buffer)
    
    def _show_keys_with_metadata(self, matched_keys: List[str], analyzer):
        """显示键和元数据"""
        output_buffer = []
        
        for i, key in enumerate(matched_keys, 1):
            try:
                shape = analyzer.file_handle.get_slice(key).get_shape()
                output_buffer.append(f"{i:3d}. {key}")
                output_buffer.append(f"    形状: {shape}")
                
                # 尝试获取张量计算元素数量
                try:
                    tensor = analyzer.file_handle.get_tensor(key)
                    output_buffer.append(f"    元素: {tensor.numel():,}")
                except:
                    pass
                
                output_buffer.append("")
                
            except Exception as e:
                output_buffer.append(f"{i:3d}. {key}: [无法获取信息: {e}]")
                output_buffer.append("")
            
            if len(output_buffer) >= PRINT_BATCH_SIZE * 2:
                BatchProcessor.print_batch(output_buffer)
                output_buffer.clear()
        
        if output_buffer:
            BatchProcessor.print_batch(output_buffer)
    
    def _show_keys_detailed(self, matched_keys: List[str], analyzer, 
                           show_values: bool, value_range: str, show_stats: bool):
        """详细显示键"""
        output_buffer = []
        
        for batch in BatchProcessor.process_in_batches(matched_keys, PRINT_BATCH_SIZE):
            for key in batch:
                try:
                    tensor = analyzer.file_handle.get_tensor(key)
                    shape = tensor.shape
                    
                    output_buffer.append(f"\n{'='*60}")
                    output_buffer.append(f"键: {key}")
                    output_buffer.append(f"形状: {shape}")
                    
                    # 计算元素总数
                    try:
                        num_elements = 1
                        for dim in shape:
                            num_elements *= dim
                        output_buffer.append(f"元素个数: {num_elements:,}")
                    except Exception:
                        pass
                    
                    # 显示统计信息
                    if show_stats:
                        stats = TensorStatistics.calculate(tensor)
                        stats_str = TensorStatistics.format_statistics(stats)
                        output_buffer.append(stats_str)
                    
                    # 显示值
                    if show_values:
                        tensor_np = TensorConverter.to_numpy(tensor)
                        if tensor_np.size > 0:
                            if tensor_np.size <= 10:
                                output_buffer.append(f"值: {tensor_np.flatten().tolist()}")
                            else:
                                # 解析范围
                                range_spec = RangeParser.parse_range(value_range, shape)
                                value_str = RangeParser.format_slice_for_display(tensor_np, range_spec)
                                output_buffer.append(value_str)
                    
                    output_buffer.append("")
                    
                except Exception as e:
                    output_buffer.append(f"\n{'='*60}")
                    output_buffer.append(f"键: {key}")
                    output_buffer.append(f"错误: {e}\n")
            
            # 批量打印
            if output_buffer:
                BatchProcessor.print_batch(output_buffer)
                output_buffer.clear()
    
    def find_zero_keys(self, key_patterns: List[str] = None, threshold: float = 0.0,
                      exact_match: bool = False, show_stats: bool = False, 
                      parallel: bool = True) -> None:
        """
        查找并显示全为零的键
        
        参数:
        - key_patterns: 键模式列表，如果为None则检查所有键
        - threshold: 零值容差阈值
        - exact_match: 是否精确匹配
        - show_stats: 是否显示统计信息
        - parallel: 是否使用并行处理
        """
        with self as analyzer:
            all_keys = list(analyzer.file_handle.keys())
            
            if key_patterns:
                # 使用指定的键模式
                keys_to_check = KeyMatcher.match_many(key_patterns, all_keys, exact_match)
                if not keys_to_check:
                    print("没有找到任何匹配的键")
                    return
            else:
                # 检查所有键
                keys_to_check = all_keys
            
            print(f"检查 {len(keys_to_check)} 个键 (零值阈值: {threshold})...")
            print(f"{'='*60}")
            
            # 查找零值键
            zero_keys = ZeroValueChecker.find_zero_keys(
                analyzer, keys_to_check, threshold, show_stats, parallel
            )
            
            if not zero_keys:
                print("\n没有找到全为零的键")
                return
            
            # 显示结果
            print(f"\n找到 {len(zero_keys)} 个全为零的键:\n")
            
            # 按内存占用排序
            sorted_keys = sorted(zero_keys.items(), 
                               key=lambda x: x[1]['memory_mb'], 
                               reverse=True)
            
            total_memory = 0.0
            output_buffer = []
            
            for i, (key, info) in enumerate(sorted_keys, 1):
                output_buffer.append(f"{i:3d}. {key}")
                output_buffer.append(f"    形状: {info['shape']}")
                output_buffer.append(f"    数据类型: {info['dtype']}")
                output_buffer.append(f"    元素个数: {info['num_elements']:,}")
                output_buffer.append(f"    内存占用: {info['memory_mb']:.2f} MB")
                
                if show_stats and 'min' in info and 'max' in info:
                    output_buffer.append(f"    数值范围: [{info['min']:.6f}, {info['max']:.6f}]")
                
                output_buffer.append("")
                
                total_memory += info['memory_mb']
                
                if len(output_buffer) >= PRINT_BATCH_SIZE * 2:
                    BatchProcessor.print_batch(output_buffer)
                    output_buffer.clear()
            
            if output_buffer:
                BatchProcessor.print_batch(output_buffer)
            
            # 显示统计信息
            print(f"\n{'='*60}")
            print(f"总计:")
            print(f"  - 全为零的键数量: {len(zero_keys)}")
            print(f"  - 占检查键的比例: {len(zero_keys)/len(keys_to_check)*100:.1f}%")
            print(f"  - 总内存占用: {total_memory:.2f} MB")
            if len(zero_keys) > 0:
                print(f"  - 平均每个键内存: {total_memory/len(zero_keys):.2f} MB")
            
            # 按形状分组统计
            shape_groups = defaultdict(list)
            for key, info in zero_keys.items():
                shape_str = str(info['shape'])
                shape_groups[shape_str].append(key)
            
            if shape_groups:
                print(f"\n按形状分组:")
                for shape, keys_list in sorted(shape_groups.items(), 
                                              key=lambda x: len(x[1]), 
                                              reverse=True)[:10]:  # 最多显示10个组
                    group_memory = sum(zero_keys[k]['memory_mb'] for k in keys_list)
                    print(f"  {shape}: {len(keys_list)} 个键 ({group_memory:.2f} MB)")
            
            # 按数据类型分组统计
            dtype_groups = defaultdict(list)
            for key, info in zero_keys.items():
                dtype = info['dtype']
                dtype_groups[dtype].append(key)
            
            if dtype_groups:
                print(f"\n按数据类型分组:")
                for dtype, keys_list in sorted(dtype_groups.items(), 
                                              key=lambda x: len(x[1]), 
                                              reverse=True):
                    group_memory = sum(zero_keys[k]['memory_mb'] for k in keys_list)
                    print(f"  {dtype}: {len(keys_list)} 个键 ({group_memory:.2f} MB)")

# ============================================================================
# 命令行接口
# ============================================================================

class ArgumentParserBuilder:
    """增强的参数解析器"""
    
    @staticmethod
    def build() -> argparse.ArgumentParser:
        parser = argparse.ArgumentParser(
            description="safetensors文件查看工具",
            formatter_class=argparse.RawDescriptionHelpFormatter,
            epilog="""
显示模式:
  无参数: 显示所有键（智能压缩）+ 元数据
  -k: 搜索键，显示形状和元数据
  -k -v: 搜索键，显示形状、值和统计
  -k -s: 搜索键，显示形状和统计
  -k -v -s: 搜索键，显示完整信息
  -z: 检查并显示值全为零的键
  -zt: 定义零值的阈值（默认0.0）

值范围格式示例:
  -v 5                # 显示前5个值
  -v 2:10            # 显示索引2到9
  -v 0:100:10        # 显示0到99，步长为10
  -v first:5         # 显示前5个
  -v last:5          # 显示最后5个
  -v center:5        # 显示中间5个
  -v sample:10       # 均匀采样10个
  -v 0:5,0:5         # 二维切片: 行0-4, 列0-4
  -v ...,-5:         # 最后一维的最后5个

使用示例:
  %(prog)s model.safetensors                    # 显示所有键+元数据
  %(prog)s model.safetensors -k "*.weight"      # 搜索键，显示形状+元数据
  %(prog)s model.safetensors -k "*.weight" -v 5 # 搜索键，显示前5个值
  %(prog)s model.safetensors -k "*.weight" -s   # 搜索键，显示统计
  %(prog)s model.safetensors -k "*.weight" -v "first:5,last:5" -s
  %(prog)s model.safetensors -c 2               # 压缩级别2显示键
  %(prog)s model.safetensors -z                 # 检查所有键中全为零的键
  %(prog)s model.safetensors -k "*.bias" -z     # 检查所有bias键是否全为零
  %(prog)s model.safetensors -k "*.weight" -zt 1e-6 -s  # 检查权重，容差1e-6，显示统计
  %(prog)s model.safetensors -z -zt 0.001       # 使用0.001阈值检查零值
        """
        )
        
        # 必需参数
        parser.add_argument("file", help="safetensors文件路径")
        
        # 操作模式
        action_group = parser.add_mutually_exclusive_group()
        action_group.add_argument("-k", "--keys", help="要查看的键模式，用逗号分隔")
        
        # 性能参数
        parser.add_argument("-bsz", "--batch-size", type=int, default=PRINT_BATCH_SIZE, 
                          help="批量处理大小")
        parser.add_argument("-nc", "--no-cache", action="store_true", help="禁用缓存")
        parser.add_argument("-c", "--compress", type=int, choices=[0, 1, 2, 3], default=COMPRESS_LEVEL,
                          help="键显示压缩级别 (0-关, 1-低, 2-中, 3-高)")
        
        # 显示选项
        parser.add_argument("-v", "--values", nargs='?', const=str(DEFAULT_VALUE_LIMIT), default="",
                          help="显示张量的值，可选指定范围")
        parser.add_argument("-s", "--stats", action="store_true", help="显示统计信息")
        parser.add_argument("-e", "--exact", action="store_true", help="使用精确匹配")
        parser.add_argument("-q", "--quiet", action="store_true", help="静默模式")
        
        # 零值检查参数
        parser.add_argument("-z", "--zero-check", action="store_true", 
                          help="检查并显示值全为零的键")
        parser.add_argument("-zt", "--zero-threshold", type=float, default=0.0,
                          help="定义零值的阈值（浮点数的容差）")
        parser.add_argument("-np", "--no-parallel", action="store_true", 
                          help="禁用零值检查的并行处理")
        
        return parser

class CommandExecutor:
    """增强的命令执行器"""
    
    def __init__(self, args: argparse.Namespace):
        self.args = args
        
        # 更新全局配置
        global PRINT_BATCH_SIZE, COMPRESS_LEVEL
        PRINT_BATCH_SIZE = args.batch_size
        COMPRESS_LEVEL = args.compress
        
        # 禁用缓存
        if args.no_cache:
            TensorConverter.clear_cache()
    
    def execute(self) -> None:
        """执行命令"""
        if self.args.quiet:
            self._enable_quiet_mode()
        
        try:
            file_path = FileValidator.validate_file_path(self.args.file)
            self._execute_command(file_path)
                
        except (FileNotFoundError, ValueError) as e:
            print(f"错误: {e}")
            sys.exit(1)
    
    def _enable_quiet_mode(self):
        """启用静默模式"""
        sys.stdout = open(os.devnull, 'w')
    
    def _execute_command(self, file_path: Path):
        """执行具体命令"""
        if self.args.zero_check:
            # 零值检查模式
            self._execute_zero_check(file_path)
        elif self.args.keys:
            # 查看键模式
            self._execute_keys(file_path)
        else:
            # 无参数：显示所有键（智能压缩）+ 元数据
            self._execute_default(file_path)
    
    def _execute_zero_check(self, file_path: Path):
        """执行零值检查"""
        if self.args.keys:
            key_patterns = [p.strip() for p in self.args.keys.split(',') if p.strip()]
        else:
            key_patterns = None
        
        inspector = KeyInspector(file_path)
        inspector.find_zero_keys(
            key_patterns=key_patterns,
            threshold=self.args.zero_threshold,
            exact_match=self.args.exact,
            show_stats=self.args.stats,
            parallel=not self.args.no_parallel
        )
    
    def _execute_keys(self, file_path: Path):
        """查看键"""
        key_patterns = [p.strip() for p in self.args.keys.split(',') if p.strip()]
        if not key_patterns:
            print("错误: 未提供有效的键模式")
            sys.exit(1)
        
        # 确定显示模式
        show_values = bool(self.args.values)  # 有值参数表示显示值
        show_stats = self.args.stats
        value_range = self.args.values if isinstance(self.args.values, str) else ""
        
        # 当显示值或统计时，不显示元数据
        show_metadata = not (show_values or show_stats)
        
        inspector = KeyInspector(file_path)
        inspector.show_keys(
            key_patterns,
            show_values=show_values,
            value_range=value_range,
            show_stats=show_stats,
            exact_match=self.args.exact,
            show_metadata=show_metadata,
            zero_check=False,  # 零值检查已独立处理
            zero_threshold=0.0
        )
    
    def _execute_default(self, file_path: Path):
        """无参数：显示所有键（智能压缩）+ 元数据"""
        lister = KeyLister(file_path)
        lister.list_all_keys(show_metadata=True, compress_level=self.args.compress)

# ============================================================================
# 主程序入口
# ============================================================================

def main():
    """主函数"""
    parser = ArgumentParserBuilder.build()
    args = parser.parse_args()
    
    executor = CommandExecutor(args)
    executor.execute()

if __name__ == "__main__":
    main()
```